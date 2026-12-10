"""Paridade entre a camada Gold em Delta e o modelo Gold em SQL Server.

Compara contagens e somas de minutos/euros, que são as invariantes usadas na
aceitação do M3. Não compara linha a linha (ordem e tipos físicos diferem),
mas qualquer diferença de cardinalidade ou de total falha o carregamento.
"""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path
from typing import Any, Final, Mapping

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from load.config import SqlServerConfig
from load.sqlserver import connect

SUM_COLUMNS: Final[dict[str, tuple[str, ...]]] = {
    "fact_outage_episode": ("duration_min",),
    "fact_sla_device_daily": (
        "eligible_min",
        "downtime_min",
        "maintenance_min",
        "degraded_hours",
        "ok_hours",
    ),
    "fact_sla_site_monthly": ("eligible_min", "downtime_min", "penalty_eur"),
}


class ParityError(RuntimeError):
    """Delta e SQL Server não têm as mesmas contagens ou somas."""


def _normalise(value: Any) -> Any:
    if isinstance(value, Decimal):
        return value.normalize()
    if isinstance(value, float):
        return Decimal(str(value)).normalize()
    return value


def delta_metrics(spark: SparkSession, gold_dir: str | Path, tables: Mapping[str, Any]) -> dict:
    metrics: dict[tuple[str, str], Any] = {}
    for table in tables:
        frame: DataFrame = spark.read.format("delta").load(str(Path(gold_dir) / table))
        metrics[(table, "rows")] = int(frame.count())
        for column in SUM_COLUMNS.get(table, ()):
            value = frame.agg(F.sum(F.col(column)).alias("total")).collect()[0]["total"]
            metrics[(table, f"sum_{column}")] = _normalise(value or Decimal("0"))
    return metrics


def sql_metrics(connection: Any, tables: Mapping[str, Any]) -> dict:
    cursor = connection.cursor()
    metrics: dict[tuple[str, str], Any] = {}
    for table in tables:
        cursor.execute(f"SELECT COUNT_BIG(*) FROM gold.{table}")
        metrics[(table, "rows")] = int(cursor.fetchone()[0])
        for column in SUM_COLUMNS.get(table, ()):
            cursor.execute(f"SELECT SUM({column}) FROM gold.{table}")
            value = cursor.fetchone()[0]
            metrics[(table, f"sum_{column}")] = _normalise(value or Decimal("0"))
    return metrics


def compare_metrics(delta: Mapping, sql: Mapping) -> list[str]:
    differences: list[str] = []
    for key in sorted(set(delta) | set(sql)):
        left = _normalise(delta.get(key))
        right = _normalise(sql.get(key))
        if left != right:
            table, metric = key
            differences.append(f"{table}.{metric}: delta={left!r} sql={right!r}")
    return differences


def verify_parity(
    spark: SparkSession,
    gold_dir: str | Path,
    config: SqlServerConfig,
    tables: Mapping[str, Any],
) -> dict:
    """Compara Delta e SQL Server; devolve as métricas ou levanta ParityError."""
    delta = delta_metrics(spark, gold_dir, tables)
    connection = connect(config)
    try:
        sql = sql_metrics(connection, tables)
    finally:
        connection.close()
    differences = compare_metrics(delta, sql)
    if differences:
        raise ParityError(
            "Divergências Delta/SQL Server:\n" + "\n".join(differences)
        )
    return {"tables": len(tables), "metrics": len(delta), "differences": 0}
