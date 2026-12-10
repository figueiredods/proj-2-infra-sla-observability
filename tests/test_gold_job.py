"""Testes de integração da camada Gold sobre a Silver real (seed 42)."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from gold.gold_job import run_gold_job
from gold.penalties import load_penalty_tiers, quantize_availability, select_penalty_pct

ROOT = Path(__file__).resolve().parents[1]
SILVER_DIR = ROOT / "data" / "silver"
MANIFEST = ROOT / "data" / "bronze" / "_manifest.json"

EXPECTED_COUNTS = {
    "dim_date": 30,
    "dim_site": 20,
    "dim_device": 200,
    "dim_sla_contract": 20,
    "dim_penalty_tier": 4,
    "fact_incident": 116,
    "fact_sla_device_daily": 6000,
    "fact_sla_site_monthly": 40,
}


@pytest.fixture(scope="module")
def silver_available() -> None:
    """Salta o módulo se a Silver real (`make silver`) ainda não existir."""
    if not (SILVER_DIR / "_dq_runs").is_dir():
        pytest.skip("Silver indisponível; corre `make silver` primeiro.")


@pytest.fixture(scope="module")
def gold_run(
    spark: SparkSession,
    tmp_path_factory: pytest.TempPathFactory,
    silver_available: None,
) -> tuple[Path, dict[str, Any]]:
    """Corre a Gold uma vez por módulo numa pasta temporária.

    Returns:
        `(pasta Gold, resumo devolvido por run_gold_job)`.
    """
    gold_dir = tmp_path_factory.mktemp("gold") / "gold"
    summary = run_gold_job(
        silver_dir=SILVER_DIR,
        gold_dir=gold_dir,
        manifest_path=MANIFEST,
        spark=spark,
    )
    return gold_dir, summary


def _read(spark: SparkSession, gold_dir: Path, table: str) -> DataFrame:
    """Lê uma tabela Gold escrita pela fixture."""
    return spark.read.format("delta").load(str(gold_dir / table))


def test_gold_counts_match_model(gold_run: tuple[Path, dict[str, Any]]) -> None:
    """Contagens por tabela batem com o modelo (20 sites, 200 equip., 30 dias)."""
    _, summary = gold_run
    for table, expected in EXPECTED_COUNTS.items():
        assert summary["tables"][table] == expected, table
    # Episódios são calculados: menos do que incidentes, mais do que zero.
    assert 0 < summary["tables"]["fact_outage_episode"] < 116


def test_dim_date_flags_both_partial_months(
    spark: SparkSession, gold_run: tuple[Path, dict[str, Any]]
) -> None:
    """Novembro e dezembro são marcados como meses parciais."""
    gold_dir, _ = gold_run
    rows = _read(spark, gold_dir, "dim_date").collect()
    assert {row["is_partial_month"] for row in rows} == {1}
    assert {row["month"] for row in rows} == {11, 12}


def test_daily_minutes_are_reconciled(
    spark: SparkSession, gold_run: tuple[Path, dict[str, Any]]
) -> None:
    """Invariantes: 1440 min/dia e downtime diário = soma dos episódios."""
    gold_dir, _ = gold_run
    daily = _read(spark, gold_dir, "fact_sla_device_daily")
    episodes = _read(spark, gold_dir, "fact_outage_episode")

    assert daily.filter("eligible_min + maintenance_min <> 1440").count() == 0
    daily_downtime = daily.agg({"downtime_min": "sum"}).collect()[0][0]
    episode_duration = episodes.agg({"duration_min": "sum"}).collect()[0][0]
    assert daily_downtime == episode_duration

    # Cada equipamento tem exatamente um registo por dia do período.
    per_device = daily.groupBy("device_id").count().collect()
    assert {row["count"] for row in per_device} == {30}


def test_every_offline_hour_belongs_to_an_episode(
    spark: SparkSession, gold_run: tuple[Path, dict[str, Any]]
) -> None:
    """Cada hora `offline` da telemetria cai dentro de um episódio de falha."""
    gold_dir, _ = gold_run
    telemetry = spark.read.format("delta").load(
        str(SILVER_DIR / "fact_telemetry_hourly")
    )
    offline = telemetry.filter("availability_state = 'offline'").select(
        "device_id", "event_ts"
    )
    offline_rows = offline.collect()
    episodes = _read(spark, gold_dir, "fact_outage_episode").collect()

    by_device: dict[str, list] = {}
    for episode in episodes:
        by_device.setdefault(episode["device_id"], []).append(episode)

    assert offline_rows, "Sem horas offline para validar."
    for row in offline_rows:
        assert any(
            episode["start_ts"] <= row["event_ts"] < episode["end_ts"]
            for episode in by_device.get(row["device_id"], [])
        ), f"{row['device_id']} @ {row['event_ts']} fora de qualquer episódio"
    assert len(offline_rows) == sum(
        episode["duration_min"] for episode in episodes
    ) // 60


def test_monthly_facts_and_penalties_are_reconciled(
    spark: SparkSession, gold_run: tuple[Path, dict[str, Any]]
) -> None:
    """Mensal = soma do diário; disponibilidade e penalidade recalculadas batem."""
    gold_dir, _ = gold_run
    daily = _read(spark, gold_dir, "fact_sla_device_daily").collect()
    devices = {
        row["device_id"]: row["site_id"]
        for row in _read(spark, gold_dir, "dim_device").collect()
    }
    contracts = {
        row["site_id"]: row
        for row in _read(spark, gold_dir, "dim_sla_contract").collect()
    }
    tiers = load_penalty_tiers()

    expected: dict[tuple[str, date], list[int]] = {}
    for row in daily:
        key = (devices[row["device_id"]], date(row["date_key"].year, row["date_key"].month, 1))
        bucket = expected.setdefault(key, [0, 0])
        bucket[0] += row["eligible_min"]
        bucket[1] += row["downtime_min"]

    monthly = _read(spark, gold_dir, "fact_sla_site_monthly").collect()
    assert len(monthly) == 40
    for row in monthly:
        key = (row["site_id"], row["month_start"])
        eligible, downtime = expected[key]
        assert row["eligible_min"] == eligible
        assert row["downtime_min"] == downtime
        availability = (
            None
            if eligible == 0
            else quantize_availability(
                Decimal(eligible - downtime) * 100 / Decimal(eligible)
            )
        )
        assert row["availability_pct"] == availability
        contract = contracts[row["site_id"]]
        expected_pct = select_penalty_pct(
            availability, contract["target_pct"], tiers
        )
        assert row["penalty_pct"] == expected_pct
        assert row["penalty_eur"] == (
            contract["monthly_fee_eur"] * expected_pct / Decimal("100")
        ).quantize(Decimal("0.01"))


def test_gold_job_is_idempotent(
    spark: SparkSession, gold_run: tuple[Path, dict[str, Any]]
) -> None:
    """Repetir a Gold dá o mesmo resumo e nenhuma linha duplicada."""
    gold_dir, first = gold_run
    second = run_gold_job(
        silver_dir=SILVER_DIR,
        gold_dir=gold_dir,
        manifest_path=MANIFEST,
        spark=spark,
    )
    assert second == first

    for table in first["tables"]:
        frame = _read(spark, gold_dir, table)
        assert frame.count() == frame.distinct().count(), table


def test_gold_aborts_when_latest_silver_run_failed(
    spark: SparkSession, tmp_path: Path
) -> None:
    """Um último run Silver com uma tabela `failed` impede a Gold de correr."""
    silver_dir = tmp_path / "silver"
    run_ts = datetime(2026, 12, 9, 10, 0, 0)
    rows = [
        ("run-bad", "seed-42-v1.1.0", run_ts, table, 0, 0, 0, 0, status)
        for table, status in (
            ("dim_site", "success"),
            ("dim_device", "success"),
            ("fact_telemetry_hourly", "success"),
            ("fact_incident", "failed"),
        )
    ]
    schema = (
        "run_id string, batch_id string, run_ts timestamp, table_name string, "
        "bronze_rows long, quarantine_rows long, duplicates_removed long, "
        "silver_rows long, status string"
    )
    (
        spark.createDataFrame(rows, schema=schema)
        .write.format("delta")
        .mode("overwrite")
        .save(str(silver_dir / "_dq_runs"))
    )

    with pytest.raises(ValueError, match="falhadas"):
        run_gold_job(
            silver_dir=silver_dir,
            gold_dir=tmp_path / "gold",
            manifest_path=MANIFEST,
            spark=spark,
        )
