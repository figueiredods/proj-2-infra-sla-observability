"""Orquestrador do pipeline Silver (Bronze -> quarentena -> dedup -> Silver)."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Final

from pyspark.sql import DataFrame, SparkSession

from transform.dedup import DedupResult, deduplicate_tables
from transform.reader import read_bronze_table
from transform.rules import QuarantineResult, validate_bronze_tables
from transform.spark_session import get_spark_session
from transform.writer import (
    DEFAULT_SILVER_DIR,
    write_quarantine_table,
    write_run_log,
    write_silver_table,
)

DEFAULT_BRONZE_DIR: Final[Path] = Path("data/bronze")
DEFAULT_MANIFEST: Final[Path] = DEFAULT_BRONZE_DIR / "_manifest.json"

TABLES: Final[tuple[str, ...]] = (
    "dim_site",
    "dim_device",
    "fact_telemetry_hourly",
    "fact_incident",
)

# Já deduplicadas em `rules.validate_bronze_tables`, para servirem de
# referência única aos factos. Não podem ser deduplicadas outra vez no job.
DIMENSION_TABLES: Final[frozenset[str]] = frozenset({"dim_site", "dim_device"})


def _read_manifest(manifest_path: str | Path) -> dict:
    path = Path(manifest_path)
    if not path.is_file():
        raise FileNotFoundError(f"Manifesto Bronze não encontrado: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def _union_quarantine(
    rules_result: QuarantineResult, dedup_result: DedupResult
) -> DataFrame:
    """Junta rejeições das regras e conflitos de deduplicação sem repetir."""
    return rules_result.quarantine.unionByName(dedup_result.quarantine)


def _run_log_row(
    *,
    run_id: str,
    batch_id: str,
    run_ts: str,
    table_name: str,
    bronze_rows: int,
    quarantine_rows: int,
    duplicates_removed: int,
    silver_rows: int,
    status: str,
) -> dict:
    return {
        "run_id": run_id,
        "batch_id": batch_id,
        "run_ts": run_ts,
        "table_name": table_name,
        "bronze_rows": bronze_rows,
        "quarantine_rows": quarantine_rows,
        "duplicates_removed": duplicates_removed,
        "silver_rows": silver_rows,
        "status": status,
    }


def _write_failure_log(
    spark: SparkSession,
    silver_dir: str | Path,
    *,
    run_id: str,
    batch_id: str,
    run_ts: str,
    run_log_rows: list[dict],
    bronze_counts: dict[str, int],
    completed: set[str],
    error: Exception,
) -> None:
    """Regista a falha em `_dq_runs` sem mascarar a exceção original.

    Reutiliza as linhas reais já produzidas para as tabelas concluídas e marca
    como `failed` apenas as que não chegaram a terminar. Uma falha não pode
    reescrever tabelas concluídas como `success` com contagens a zero.
    """
    rows = list(run_log_rows)
    rows.extend(
        _run_log_row(
            run_id=run_id,
            batch_id=batch_id,
            run_ts=run_ts,
            table_name=table,
            bronze_rows=bronze_counts.get(table, 0),
            quarantine_rows=0,
            duplicates_removed=0,
            silver_rows=0,
            status="failed",
        )
        for table in TABLES
        if table not in completed
    )
    try:
        write_run_log(rows, silver_dir, spark=spark)
    except Exception:  # pragma: no cover - nunca esconder o erro original
        print(f"[silver] falha ao escrever o run log: {error}")


def run_silver_job(
    bronze_dir: str | Path = DEFAULT_BRONZE_DIR,
    manifest_path: str | Path = DEFAULT_MANIFEST,
    silver_dir: str | Path = DEFAULT_SILVER_DIR,
    spark: SparkSession | None = None,
) -> dict:
    """Executa a Silver de ponta a ponta e devolve o resumo por tabela."""
    session = spark or get_spark_session()
    manifest = _read_manifest(manifest_path)
    batch_id = manifest["batch_id"]
    run_id = f"{batch_id}-{uuid.uuid4().hex[:12]}"
    run_ts = datetime.now(timezone.utc).isoformat()

    cached: list[DataFrame] = []
    bronze_counts: dict[str, int] = {}
    completed: set[str] = set()
    summary: dict = {"batch_id": batch_id, "run_id": run_id, "tables": {}}
    run_log_rows: list[dict] = []

    def _cache(frame: DataFrame) -> DataFrame:
        cached.append(frame)
        return frame.cache()

    try:
        bronze: dict[str, DataFrame] = {
            table: _cache(read_bronze_table(session, table, bronze_dir, manifest_path))
            for table in TABLES
        }
        bronze_counts = {table: frame.count() for table, frame in bronze.items()}

        rules_results = validate_bronze_tables(bronze)
        valid_frames: dict[str, DataFrame] = {
            table: _cache(result.valid) for table, result in rules_results.items()
        }

        # As dimensões já vêm deduplicadas de `validate_bronze_tables`; só os
        # factos passam pela deduplicação do job.
        dedup_results = deduplicate_tables(
            {
                table: frame
                for table, frame in valid_frames.items()
                if table not in DIMENSION_TABLES
            }
        )

        for table in TABLES:
            rules_result = rules_results[table]

            if table in DIMENSION_TABLES:
                # Deduplicadas uma única vez nas regras; a contagem vem de lá.
                silver_frame = rules_result.valid
                silver_count = silver_frame.count()
                quarantine = _cache(rules_result.quarantine)
                quarantine_count = quarantine.count()
                duplicates_removed = rules_result.duplicates_removed
            else:
                dedup_result = dedup_results[table]
                silver_frame = dedup_result.deduplicated
                valid_count = valid_frames[table].count()
                silver_count = silver_frame.count()

                quarantine = _cache(_union_quarantine(rules_result, dedup_result))
                quarantine_count = quarantine.count()
                # Conflitos de dedup já entram na quarentena: não podem contar
                # novamente como "duplicados removidos".
                conflict_rows = dedup_result.quarantine.count()
                duplicates_removed = valid_count - silver_count - conflict_rows

            if duplicates_removed < 0:
                raise ValueError(
                    f"{table}: duplicates_removed negativo "
                    f"({duplicates_removed}); reconciliação impossível."
                )

            write_silver_table(table, silver_frame, silver_dir)
            write_quarantine_table(table, quarantine, silver_dir)

            summary["tables"][table] = {
                "bronze_rows": bronze_counts[table],
                "quarantine_rows": quarantine_count,
                "duplicates_removed": duplicates_removed,
                "silver_rows": silver_count,
            }
            run_log_rows.append(
                _run_log_row(
                    run_id=run_id,
                    batch_id=batch_id,
                    run_ts=run_ts,
                    table_name=table,
                    bronze_rows=bronze_counts[table],
                    quarantine_rows=quarantine_count,
                    duplicates_removed=duplicates_removed,
                    silver_rows=silver_count,
                    status="success",
                )
            )
            completed.add(table)

        write_run_log(run_log_rows, silver_dir, spark=session)
        return summary
    except Exception as error:
        _write_failure_log(
            session,
            silver_dir,
            run_id=run_id,
            batch_id=batch_id,
            run_ts=run_ts,
            run_log_rows=run_log_rows,
            bronze_counts=bronze_counts,
            completed=completed,
            error=error,
        )
        raise
    finally:
        for frame in cached:
            frame.unpersist()


def main() -> None:  # pragma: no cover - ponto de entrada CLI
    summary = run_silver_job()
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":  # pragma: no cover
    main()
