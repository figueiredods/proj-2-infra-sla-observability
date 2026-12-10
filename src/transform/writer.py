"""Escrita em Delta Lake da camada Silver, quarentena e logs de execução.

Todos os destinos usam `mode("overwrite")` para produzir um snapshot completo
e idempotente. Não se ativa `mergeSchema` nem `overwriteSchema`: uma mudança
de contrato deve falhar em vez de alterar silenciosamente a tabela.

Layout de saída:

- `data/silver/<tabela>/`                 dados válidos deduplicados
- `data/silver/quarantine/<tabela>/`      registos rejeitados com `reasons`
- `data/silver/_dq_runs/`                 métricas de cada execução
"""

from __future__ import annotations

from pathlib import Path
from typing import Final

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from transform.schemas import LINEAGE_COLUMNS, SILVER_SCHEMAS

DEFAULT_SILVER_DIR: Final[Path] = Path("data/silver")
QUARANTINE_SUBDIR: Final[str] = "quarantine"
RUNS_SUBDIR: Final[str] = "_dq_runs"

# Tabelas particionadas e a coluna derivada usada no particionamento.
PARTITION_COLUMNS: Final[dict[str, tuple[str, ...]]] = {
    "fact_telemetry_hourly": ("event_date",),
}

RUN_LOG_COLUMNS: Final[tuple[str, ...]] = (
    "run_id",
    "batch_id",
    "run_ts",
    "table_name",
    "bronze_rows",
    "quarantine_rows",
    "duplicates_removed",
    "silver_rows",
    "status",
)


def _write_delta(
    frame: DataFrame,
    path: Path,
    partition_by: tuple[str, ...] | None = None,
    mode: str = "overwrite",
) -> None:
    writer = frame.write.format("delta").mode(mode)
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(str(path))


def apply_silver_schema(table_name: str, frame: DataFrame) -> DataFrame:
    """Converte e projeta o frame no schema de destino da Silver.

    Cada coluna de negócio é convertida com `try_cast` para o tipo definido em
    `SILVER_SCHEMAS` e o `select` segue a ordem do schema: nada é gravado com
    o tipo cru da Bronze (texto). As colunas de linhagem são preservadas no fim
    para auditoria, com `ingest_ts` como timestamp.
    """
    try:
        schema = SILVER_SCHEMAS[table_name]
    except KeyError as exc:
        raise ValueError(f"Tabela Silver sem schema definido: {table_name}") from exc

    projected = [
        F.expr(f"try_cast(`{field.name}` as {field.dataType.simpleString()})").alias(
            field.name
        )
        for field in schema.fields
    ]
    for name in LINEAGE_COLUMNS:
        if name not in frame.columns:
            continue
        if name == "ingest_ts":
            projected.append(F.expr("try_cast(`ingest_ts` as timestamp)").alias(name))
        else:
            projected.append(F.col(name).alias(name))
    return frame.select(*projected)


def prepare_frame(table_name: str, frame: DataFrame) -> DataFrame:
    """Deriva as colunas de particionamento antes da escrita."""
    partition_columns = PARTITION_COLUMNS.get(table_name, ())
    if "event_date" in partition_columns and "event_date" not in frame.columns:
        frame = frame.withColumn(
            "event_date", F.to_date(F.col("event_ts").cast("timestamp"))
        )
    return frame


def write_silver_table(
    table_name: str,
    frame: DataFrame,
    silver_dir: str | Path = DEFAULT_SILVER_DIR,
) -> Path:
    """Escreve os dados válidos de uma tabela na Silver (snapshot completo)."""
    target = Path(silver_dir) / table_name
    typed = apply_silver_schema(table_name, frame)
    prepared = prepare_frame(table_name, typed)
    _write_delta(
        prepared, target, partition_by=PARTITION_COLUMNS.get(table_name)
    )
    return target


def write_quarantine_table(
    table_name: str,
    frame: DataFrame,
    silver_dir: str | Path = DEFAULT_SILVER_DIR,
) -> Path:
    """Escreve a quarentena agregada de uma tabela (snapshot completo)."""
    target = Path(silver_dir) / QUARANTINE_SUBDIR / table_name
    _write_delta(frame, target)
    return target


def write_run_log(
    rows: list[dict],
    silver_dir: str | Path = DEFAULT_SILVER_DIR,
    spark: SparkSession | None = None,
    mode: str = "append",
) -> Path:
    """Acrescenta as métricas da execução em `_dq_runs` (histórico completo)."""
    target = Path(silver_dir) / RUNS_SUBDIR
    if not rows:
        raise ValueError("Run log sem linhas; nada para escrever.")
    # DataFrame explícito a partir dos dicionários, com as colunas do contrato.
    session = spark or SparkSession.getActiveSession()
    if session is None:
        raise RuntimeError("Sem SparkSession ativa para escrever o run log.")
    spark = session
    frame = spark.createDataFrame(
        [tuple(row.get(column) for column in RUN_LOG_COLUMNS) for row in rows],
        schema=", ".join(f"`{column}` string" for column in RUN_LOG_COLUMNS),
    )
    frame = (
        frame.withColumn("bronze_rows", F.col("bronze_rows").cast("long"))
        .withColumn("quarantine_rows", F.col("quarantine_rows").cast("long"))
        .withColumn("duplicates_removed", F.col("duplicates_removed").cast("long"))
        .withColumn("silver_rows", F.col("silver_rows").cast("long"))
        .withColumn("run_ts", F.col("run_ts").cast("timestamp"))
    )
    _write_delta(frame, target, mode=mode)
    return target
