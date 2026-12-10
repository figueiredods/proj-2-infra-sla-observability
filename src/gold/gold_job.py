"""Orquestrador da camada Gold: Silver -> dimensões, episódios e factos.

Pré-condição de aceitação: o run mais recente de `data/silver/_dq_runs` tem
exatamente uma linha `success` por tabela. Caso contrário o job aborta antes de
escrever qualquer tabela Gold.

Todos os destinos são escritos em Delta com `mode("overwrite")`, pelo que
repetir o job produz o mesmo estado final (idempotência).
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path
from typing import Any, Final

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from gold.availability import (
    build_device_daily_metrics,
    build_failure_episodes,
    build_maintenance_intervals,
    build_site_monthly_metrics,
)
from gold.dimensions import (
    build_dim_date,
    build_dim_device,
    build_dim_penalty_tier,
    build_dim_site,
    build_dim_sla_contract,
    build_fact_device_daily,
    build_fact_incident,
    build_fact_outage_episode,
    build_fact_site_monthly,
)
from gold.penalties import load_contracts, load_penalty_tiers
from gold.periods import period_from_manifest
from transform.spark_session import get_spark_session

DEFAULT_SILVER_DIR: Final[Path] = Path("data/silver")
DEFAULT_GOLD_DIR: Final[Path] = Path("data/gold")
DEFAULT_BRONZE_DIR: Final[Path] = Path("data/bronze")

SILVER_TABLES: Final[tuple[str, ...]] = (
    "dim_site",
    "dim_device",
    "fact_telemetry_hourly",
    "fact_incident",
)

GOLD_TABLES: Final[tuple[str, ...]] = (
    "dim_date",
    "dim_site",
    "dim_device",
    "dim_sla_contract",
    "dim_penalty_tier",
    "fact_incident",
    "fact_outage_episode",
    "fact_sla_device_daily",
    "fact_sla_site_monthly",
)


def _read_manifest(path: Path) -> dict[str, Any]:
    """Lê o manifesto Bronze (fonte do período do relatório).

    Args:
        path: Caminho do `_manifest.json`.

    Returns:
        Conteúdo do manifesto.

    Raises:
        FileNotFoundError: Se o manifesto não existir.
    """
    if not path.is_file():
        raise FileNotFoundError(f"Manifesto Bronze não encontrado: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def _read_delta(spark: SparkSession, path: Path) -> DataFrame:
    """Lê uma tabela Delta, com erro claro se ainda não existir.

    Args:
        spark: Sessão Spark ativa.
        path: Pasta da tabela.

    Returns:
        DataFrame da tabela.

    Raises:
        FileNotFoundError: Se a pasta não existir.
    """
    if not path.is_dir():
        raise FileNotFoundError(f"Tabela Delta não encontrada: {path}")
    return spark.read.format("delta").load(str(path))


def check_latest_silver_run(spark: SparkSession, silver_dir: Path) -> str:
    """Valida que o último run Silver fechou com as 4 tabelas `success`.

    É o "portão de qualidade" entre camadas: a Gold nunca é construída sobre
    uma Silver parcial ou falhada.

    Args:
        spark: Sessão Spark ativa.
        silver_dir: Raiz da Silver.

    Returns:
        O `run_id` do último run Silver (fica na auditoria da carga).

    Raises:
        ValueError: Se não houver runs, se o último instante tiver mais de um
            `run_id`, se faltarem tabelas ou se alguma tiver falhado.
    """
    runs = _read_delta(spark, silver_dir / "_dq_runs")
    # O log é append-only: o run mais recente é o de `run_ts` máximo.
    latest_ts = runs.agg(F.max("run_ts").alias("run_ts")).collect()[0]["run_ts"]
    if latest_ts is None:
        raise ValueError("Sem execuções Silver registadas.")
    latest = runs.filter(F.col("run_ts") == F.lit(latest_ts))

    statuses = {row["table_name"]: row["status"] for row in latest.collect()}
    run_ids = {row["run_id"] for row in latest.select("run_id").collect()}
    if len(run_ids) != 1:
        raise ValueError(
            f"Run Silver ambíguo no último instante: {sorted(run_ids)}"
        )
    if set(statuses) != set(SILVER_TABLES):
        raise ValueError(
            "O último run Silver não tem as 4 tabelas: "
            f"{sorted(statuses)}"
        )
    failed = sorted(table for table, status in statuses.items() if status != "success")
    if failed:
        raise ValueError(
            f"O último run Silver tem tabelas falhadas: {failed}"
        )
    return next(iter(run_ids))


def _telemetry_daily_counts(
    spark: SparkSession, silver_dir: Path
) -> dict[tuple[str, date], dict[str, int]]:
    """Horas `ok` e `degraded` por equipamento/dia, agregadas em Spark.

    A agregação corre no Spark (150 mil linhas) e só o resultado (~6 mil
    linhas) é trazido para o driver.

    Args:
        spark: Sessão Spark ativa.
        silver_dir: Raiz da Silver.

    Returns:
        Contagens por `(device_id, dia)`.
    """
    telemetry = _read_delta(spark, silver_dir / "fact_telemetry_hourly")
    aggregated = telemetry.groupBy(
        "device_id", F.to_date("event_ts").alias("date_key")
    ).agg(
        F.sum(
            F.when(F.col("measurement_status") == "ok", 1).otherwise(0)
        ).alias("ok_hours"),
        F.sum(
            F.when(F.col("availability_state") == "degraded", 1).otherwise(0)
        ).alias("degraded_hours"),
    )
    return {
        (row["device_id"], row["date_key"]): {
            "ok_hours": int(row["ok_hours"]),
            "degraded_hours": int(row["degraded_hours"]),
        }
        for row in aggregated.collect()
    }


def _write_delta(frame: DataFrame, path: Path) -> None:
    """Escreve uma tabela Gold em Delta (snapshot, idempotente).

    Args:
        frame: Dados a escrever.
        path: Pasta de destino.
    """
    frame.write.format("delta").mode("overwrite").save(str(path))


def run_gold_job(
    silver_dir: str | Path = DEFAULT_SILVER_DIR,
    gold_dir: str | Path = DEFAULT_GOLD_DIR,
    manifest_path: str | Path = DEFAULT_BRONZE_DIR / "_manifest.json",
    spark: SparkSession | None = None,
) -> dict[str, Any]:
    """Executa a Gold de ponta a ponta e devolve as contagens escritas.

    Args:
        silver_dir: Raiz da Silver.
        gold_dir: Raiz da Gold.
        manifest_path: Manifesto Bronze (define o período).
        spark: Sessão a usar; por omissão cria uma.

    Returns:
        `silver_run_id`, limites do período e linhas por tabela.

    Raises:
        ValueError: Se o último run Silver não for válido ou os incidentes
            forem incoerentes.
        FileNotFoundError: Se faltar o manifesto ou uma tabela Silver.
    """
    session = spark or get_spark_session()
    silver_path = Path(silver_dir)
    gold_path = Path(gold_dir)
    manifest = _read_manifest(Path(manifest_path))

    silver_run_id = check_latest_silver_run(session, silver_path)
    period = period_from_manifest(manifest)

    sites = [row.asDict() for row in _read_delta(session, silver_path / "dim_site").collect()]
    devices = [
        row.asDict() for row in _read_delta(session, silver_path / "dim_device").collect()
    ]
    incidents = [
        row.asDict()
        for row in _read_delta(session, silver_path / "fact_incident").collect()
    ]

    # Dimensões e incidentes são pequenos: passam para Python, onde a lógica
    # de intervalos é pura e testável sem Spark.
    episodes = build_failure_episodes(incidents, period)
    maintenance = build_maintenance_intervals(incidents, period)
    telemetry_counts = _telemetry_daily_counts(session, silver_path)

    daily = build_device_daily_metrics(
        devices, period, episodes, maintenance, telemetry_counts
    )
    contracts = load_contracts()
    tiers = load_penalty_tiers()
    monthly = build_site_monthly_metrics(
        sites, devices, daily, episodes, contracts, tiers, period
    )

    frames: dict[str, DataFrame] = {
        "dim_date": build_dim_date(session, period),
        "dim_site": build_dim_site(session, sites),
        "dim_device": build_dim_device(session, devices),
        "dim_sla_contract": build_dim_sla_contract(session, sites, contracts),
        "dim_penalty_tier": build_dim_penalty_tier(session, tiers),
        "fact_incident": build_fact_incident(session, incidents),
        "fact_outage_episode": build_fact_outage_episode(session, episodes),
        "fact_sla_device_daily": build_fact_device_daily(session, daily),
        "fact_sla_site_monthly": build_fact_site_monthly(session, monthly),
    }

    counts: dict[str, int] = {}
    for table in GOLD_TABLES:
        # Cache para contar e escrever sem recalcular; unpersist no finally.
        frame = frames[table].cache()
        try:
            count = frame.count()
            _write_delta(frame, gold_path / table)
            counts[table] = count
        finally:
            frame.unpersist()

    return {
        "silver_run_id": silver_run_id,
        "period_start": period.start.isoformat(),
        "period_end": period.end.isoformat(),
        "tables": counts,
    }


def main() -> None:  # pragma: no cover - ponto de entrada CLI
    """Corre a Gold com os caminhos por omissão e imprime o resumo JSON."""
    summary = run_gold_job()
    print(json.dumps(summary, indent=2, default=str))


if __name__ == "__main__":  # pragma: no cover
    main()
