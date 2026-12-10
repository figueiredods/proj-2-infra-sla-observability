"""Deduplicação da Silver aplicada estritamente sobre registos válidos.

A deduplicação corre depois da quarentena (`rules.py`), pelo que as linhas
recebidas já passaram as 9 regras de qualidade. Cada tabela tem a sua chave e
a sua política:

- `fact_telemetry_hourly`: chave (`device_id`, `event_ts`). Ordena por
  `emitted_ts` descendente e desempata pelo hash determinístico da linha,
  mantendo a mensagem mais recente.
- `fact_incident`: chave `incident_id`. Cópias exatamente idênticas ficam
  reduzidas a uma. Se o mesmo `incident_id` tiver payloads divergentes, todas
  as ocorrências vão para quarentena com `DUPLICATE_CONFLICT`.
- `dim_site` / `dim_device`: chave primária única. Conflitos não idênticos
  vão também para quarentena com `DUPLICATE_CONFLICT`.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from transform.schemas import LINEAGE_COLUMNS

LINEAGE: Final[frozenset[str]] = frozenset(LINEAGE_COLUMNS)

# Chaves de deduplicação por tabela.
DEDUP_KEYS: Final[dict[str, tuple[str, ...]]] = {
    "fact_telemetry_hourly": ("device_id", "event_ts"),
    "fact_incident": ("incident_id",),
    "dim_site": ("site_id",),
    "dim_device": ("device_id",),
}

# Tabelas cujos duplicados divergentes vão para quarentena por conflito.
CONFLICT_TABLES: Final[frozenset[str]] = frozenset(
    {"fact_incident", "dim_site", "dim_device"}
)

CONFLICT_CODE: Final[str] = "DUPLICATE_CONFLICT"


@dataclass(frozen=True)
class DedupResult:
    """Resultado da deduplicação: linhas únicas e conflitos em quarentena."""

    deduplicated: DataFrame
    quarantine: DataFrame


def _business_columns(frame: DataFrame) -> list[str]:
    """Colunas de negócio: exclui linhagem e a coluna auxiliar `reasons`."""
    return [
        column
        for column in frame.columns
        if column not in LINEAGE and column != "reasons"
    ]


def _with_row_hash(frame: DataFrame) -> DataFrame:
    """Hash determinístico da linha para desempate estável."""
    columns = _business_columns(frame)
    payload = F.concat_ws(
        "\u001f",
        *[
            F.coalesce(F.col(column).cast("string"), F.lit("\u0000"))
            for column in columns
        ],
    )
    return frame.withColumn("_row_hash", F.sha2(payload, 256))


def _empty_quarantine(frame: DataFrame) -> DataFrame:
    """Quarentena vazia com o contrato de colunas (`reasons`)."""
    return frame.withColumn("reasons", F.array().cast("array<string>")).limit(0)


def _key_is_present(key: tuple[str, ...]) -> Column:
    """Verdadeiro só quando todas as colunas-chave têm valor utilizável."""
    condition = F.lit(True)
    for column in key:
        as_text = F.col(column).cast("string")
        condition = condition & as_text.isNotNull() & (F.trim(as_text) != "")
    return condition


def _dedup_telemetry(frame: DataFrame) -> DedupResult:
    """Mantém a mensagem com `emitted_ts` mais recente por equipamento/hora.

    Linhas com chave incompleta (`device_id` ou `event_ts` nulos/vazios) não são
    agrupadas nem eliminadas em silêncio: passam intactas para a frente. As
    regras de quarentena já as apanham com `NULL_REQUIRED`; esta guarda é a
    segunda linha de defesa da deduplicação.
    """
    key = DEDUP_KEYS["fact_telemetry_hourly"]
    hashed = _with_row_hash(frame)
    key_present = _key_is_present(key)
    dedupable = hashed.filter(key_present)
    passthrough = hashed.filter(~key_present).drop("_row_hash")

    window = Window.partitionBy(*key).orderBy(
        F.col("emitted_ts").cast("timestamp").desc_nulls_last(),
        F.col("_row_hash").desc(),
    )
    deduplicated = (
        dedupable.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_row_hash")
        .unionByName(passthrough)
    )
    return DedupResult(
        deduplicated=deduplicated, quarantine=_empty_quarantine(frame)
    )


def _dedup_with_conflict(
    frame: DataFrame, table_name: str
) -> DedupResult:
    """Remove cópias idênticas e isola conflitos divergentes na quarentena."""
    key = DEDUP_KEYS[table_name]
    hashed = _with_row_hash(frame)

    hashes_per_key = hashed.groupBy(*key).agg(
        F.countDistinct("_row_hash").alias("_hash_count")
    )
    conflict_keys = hashes_per_key.filter(F.col("_hash_count") > 1).select(*key)

    conflicting = hashed.join(conflict_keys, on=list(key), how="inner").drop(
        "_row_hash"
    )
    quarantine = conflicting.withColumn(
        "reasons", F.array(F.lit(CONFLICT_CODE))
    )

    clean = hashed.join(conflict_keys, on=list(key), how="left_anti")
    # Cópias idênticas partilham o hash; mantém-se uma ocorrência estável.
    window = Window.partitionBy(*key).orderBy(F.col("_row_hash").asc())
    deduplicated = (
        clean.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "_row_hash")
    )
    return DedupResult(deduplicated=deduplicated, quarantine=quarantine)


def deduplicate_table(frame: DataFrame, table_name: str) -> DedupResult:
    """Aplica a política de deduplicação adequada à tabela."""
    if table_name not in DEDUP_KEYS:
        raise ValueError(f"Tabela sem regra de deduplicação: {table_name}")
    if table_name == "fact_telemetry_hourly":
        return _dedup_telemetry(frame)
    if table_name in CONFLICT_TABLES:
        return _dedup_with_conflict(frame, table_name)
    raise ValueError(f"Tabela sem regra de deduplicação: {table_name}")


def deduplicate_tables(
    valid_frames: dict[str, DataFrame]
) -> dict[str, DedupResult]:
    """Deduplica um conjunto de tabelas válidas, devolvendo um resultado por tabela."""
    results: dict[str, DedupResult] = {}
    for table_name, frame in valid_frames.items():
        if table_name in DEDUP_KEYS:
            results[table_name] = deduplicate_table(frame, table_name)
    return results
