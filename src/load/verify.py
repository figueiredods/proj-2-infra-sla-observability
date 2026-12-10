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

# Colunas somadas por tabela. São os minutos e euros que alimentam o SLA: se
# coincidirem nos dois lados, a carga não perdeu nem duplicou linhas.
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
    """Uniformiza números para comparação exata entre Spark e SQL Server.

    O Spark devolve `Decimal('700.00')` e o SQL Server pode devolver
    `Decimal('700.0000')` ou `float`. `normalize()` remove zeros à direita e o
    `float` passa por `str` para evitar erros binários (`0.1` != `0.1000...01`).

    Args:
        value: Valor devolvido por um dos lados.

    Returns:
        `Decimal` normalizado para números; o próprio valor nos restantes casos.
    """
    if isinstance(value, Decimal):
        return value.normalize()
    if isinstance(value, float):
        return Decimal(str(value)).normalize()
    return value


def delta_metrics(spark: SparkSession, gold_dir: str | Path, tables: Mapping[str, Any]) -> dict:
    """Contagens e somas das tabelas Gold em Delta.

    Args:
        spark: Sessão Spark ativa.
        gold_dir: Pasta `data/gold`.
        tables: Nomes das tabelas a medir (só as chaves são usadas).

    Returns:
        Dicionário `(tabela, métrica) -> valor`, com `rows` e `sum_<coluna>`.
    """
    metrics: dict[tuple[str, str], Any] = {}
    for table in tables:
        frame: DataFrame = spark.read.format("delta").load(str(Path(gold_dir) / table))
        metrics[(table, "rows")] = int(frame.count())
        for column in SUM_COLUMNS.get(table, ()):
            value = frame.agg(F.sum(F.col(column)).alias("total")).collect()[0]["total"]
            metrics[(table, f"sum_{column}")] = _normalise(value or Decimal("0"))
    return metrics


def sql_metrics(connection: Any, tables: Mapping[str, Any]) -> dict:
    """Contagens e somas das mesmas tabelas no schema `gold` do SQL Server.

    Os nomes de tabela e coluna vêm de constantes do código (`GOLD_TABLES`,
    `SUM_COLUMNS`), nunca de dados externos, pelo que a f-string é segura.

    Args:
        connection: Ligação pymssql aberta.
        tables: Nomes das tabelas a medir.

    Returns:
        Dicionário `(tabela, métrica) -> valor`, com as mesmas chaves de
        `delta_metrics`.
    """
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
    """Lista as métricas que diferem entre os dois lados.

    Usa a união das chaves: uma métrica que só existe num dos lados também
    conta como divergência (`None` != valor).

    Args:
        delta: Métricas de `delta_metrics`.
        sql: Métricas de `sql_metrics`.

    Returns:
        Uma linha descritiva por divergência; vazia se tudo coincidir.
    """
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
    """Compara Delta e SQL Server; devolve as métricas ou levanta ParityError.

    Args:
        spark: Sessão Spark ativa.
        gold_dir: Pasta `data/gold`.
        config: Ligação ao SQL Server (login de aplicação).
        tables: Tabelas a comparar.

    Returns:
        Resumo com o número de tabelas, de métricas e de divergências (0).

    Raises:
        ParityError: Se alguma contagem ou soma divergir.
        SqlServerError: Se a ligação falhar.
    """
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
