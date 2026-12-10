"""Testes de integração com um SQL Server real (CI ou `make test-sql`).

Só correm com `MSSQL_TEST=1` e um servidor acessível. Usam as tabelas Gold já
geradas em `data/gold` (CI corre `make generate`, `make silver`, `make gold`
antes) e verificam:
- carga completa e paridade Delta/SQL Server;
- idempotência de duas cargas;
- rollback quando a promoção falha;
- views consultáveis e penalidades coerentes.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from gold.gold_job import GOLD_TABLES
from load.config import SqlServerConfig
from load.sqlserver import SqlServerError, connect, fetch_scalar
from load.sqlserver_load import (
    DEFAULT_GOLD_DIR,
    apply_ddl,
    get_load_session,
    load_gold_to_sqlserver,
)
from load.verify import sql_metrics, verify_parity

pytestmark = pytest.mark.skipif(
    os.getenv("MSSQL_TEST") != "1",
    reason="Integração SQL Server desativada (defina MSSQL_TEST=1).",
)


@pytest.fixture(scope="module")
def config() -> SqlServerConfig:
    return SqlServerConfig.from_env()


@pytest.fixture(scope="module")
def load_spark(config: SqlServerConfig):
    active = SparkSession.getActiveSession()
    if active is not None:
        active.stop()
    return get_load_session(config)


@pytest.fixture(scope="module")
def prepared(config: SqlServerConfig, load_spark) -> None:
    if not (Path(DEFAULT_GOLD_DIR) / "fact_sla_device_daily").is_dir():
        pytest.skip("Sem dados Gold; corre `make gold` primeiro.")
    apply_ddl(config)


@pytest.fixture()
def connection(config: SqlServerConfig, prepared):
    conn = connect(config)
    try:
        yield conn
    finally:
        conn.close()


def test_load_and_parity(config, load_spark, prepared) -> None:
    summary = load_gold_to_sqlserver(config=config, spark=load_spark)
    assert summary["tables"]["fact_sla_device_daily"] == 6000
    assert summary["tables"]["fact_sla_site_monthly"] == 40
    assert summary["tables"]["dim_device"] == 200

    parity = verify_parity(load_spark, DEFAULT_GOLD_DIR, config, GOLD_TABLES)
    assert parity["differences"] == 0
    assert parity["tables"] == len(GOLD_TABLES)


def test_second_load_is_idempotent(config, load_spark, prepared, connection) -> None:
    before = sql_metrics(connection, GOLD_TABLES)
    load_gold_to_sqlserver(config=config, spark=load_spark)
    after = sql_metrics(connection, GOLD_TABLES)
    assert before == after


def test_forced_failure_rolls_back(config, load_spark, prepared, connection) -> None:
    before = sql_metrics(connection, GOLD_TABLES)
    with pytest.raises(SqlServerError, match="Falha forçada|rollback|Erro"):
        load_gold_to_sqlserver(
            config=config,
            spark=load_spark,
            force_failure_table="fact_sla_site_monthly",
        )
    after = sql_metrics(connection, GOLD_TABLES)
    assert after == before

    failed = fetch_scalar(
        connection,
        "SELECT COUNT(*) FROM gold.load_audit WHERE status = 'failed' "
        "AND error_message LIKE N'%Falha forçada%'",
    )
    assert int(failed) >= 1


def test_views_are_queryable_and_coherent(connection) -> None:
    for view in (
        "vw_sla_site_daily",
        "vw_sla_site_monthly",
        "vw_sla_device_monthly",
        "vw_sla_breaches",
        "vw_penalties",
        "vw_data_coverage",
    ):
        count = fetch_scalar(connection, f"SELECT COUNT(*) FROM gold.{view}")
        if view != "vw_sla_breaches":
            assert int(count) > 0, view

    mismatched = fetch_scalar(
        connection,
        "SELECT COUNT(*) FROM gold.vw_penalties "
        "WHERE penalty_eur <> penalty_eur_calc",
    )
    assert int(mismatched) == 0

    bad_daily = fetch_scalar(
        connection,
        "SELECT COUNT(*) FROM gold.vw_sla_site_daily "
        "WHERE availability_pct IS NOT NULL AND ABS(availability_pct - "
        "(100.0 * (eligible_min - downtime_min) / NULLIF(eligible_min, 0))) > 0.000001",
    )
    assert int(bad_daily) == 0

    reconciled = fetch_scalar(
        connection,
        "SELECT COUNT(*) FROM gold.fact_sla_device_daily "
        "WHERE downtime_min > eligible_min OR eligible_min + maintenance_min <> 1440",
    )
    assert int(reconciled) == 0
