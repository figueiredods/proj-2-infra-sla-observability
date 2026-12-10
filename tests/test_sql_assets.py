"""Validação estática dos artefactos SQL (DDL, views e promoção).

Estes testes não precisam de SQL Server: leem os scripts e verificam o
contrato do modelo, a reexecutabilidade e a ordem segura da promoção.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
DDL_DIR = ROOT / "sql" / "ddl"
VIEWS_DIR = ROOT / "sql" / "views"
PROMOTE = ROOT / "sql" / "load" / "promote.sql"

GOLD_TABLES = {
    "dim_date",
    "dim_site",
    "dim_device",
    "dim_sla_contract",
    "dim_penalty_tier",
    "fact_incident",
    "fact_outage_episode",
    "fact_sla_device_daily",
    "fact_sla_site_monthly",
}

VIEWS = {
    "vw_sla_site_daily",
    "vw_sla_site_monthly",
    "vw_sla_device_monthly",
    "vw_sla_breaches",
    "vw_penalties",
    "vw_data_coverage",
}


def _ddl_text() -> str:
    """Concatena todos os scripts DDL, por ordem de nome."""
    return "\n".join(
        path.read_text(encoding="utf-8") for path in sorted(DDL_DIR.glob("*.sql"))
    )


def _view_text() -> str:
    """Concatena todos os scripts de views, por ordem de nome."""
    return "\n".join(
        path.read_text(encoding="utf-8") for path in sorted(VIEWS_DIR.glob("*.sql"))
    )


def test_every_ddl_file_is_executable_and_reexecutable() -> None:
    """Os DDL são idempotentes (guards IF ... IS NULL) e nunca fazem DROP TABLE."""
    files = sorted(DDL_DIR.glob("*.sql"))
    assert [path.name for path in files][:2] == ["00_database.sql", "01_login.sql"]
    for path in files:
        text = path.read_text(encoding="utf-8")
        assert text.strip(), path.name
        assert "$(" not in text or path.name == "01_login.sql", path.name
    assert "IF DB_ID(N'infra_sla') IS NULL" in _ddl_text()
    assert "CREATE SCHEMA stg" in _ddl_text()
    assert "CREATE SCHEMA gold" in _ddl_text()
    assert "DROP TABLE" not in _ddl_text().upper()


def test_login_has_no_sa_privileges() -> None:
    """O login da aplicação tem privilégio mínimo: sem sysadmin."""
    login = (DDL_DIR / "01_login.sql").read_text(encoding="utf-8")
    assert "CREATE LOGIN" in login
    assert "db_datareader" in login and "db_datawriter" in login
    assert "sysadmin" not in login
    assert "GRANT ALTER ON SCHEMA::stg" in login
    assert "$(AppLogin)" in login and "$(AppPassword)" in login


def test_gold_tables_and_staging_mirror_are_declared() -> None:
    """Cada uma das 9 tabelas Gold tem espelho em `stg`."""
    text = _ddl_text()
    for table in GOLD_TABLES:
        assert re.search(rf"CREATE TABLE gold\.{table}\b", text), table
        assert re.search(rf"CREATE TABLE stg\.{table}\b", text), table
    assert len(GOLD_TABLES) == 9


def test_gold_constraints_and_utc_datetime2() -> None:
    """Chaves, FK, CHECK das invariantes (1440 min) e datetime2 em UTC."""
    text = _ddl_text()
    assert "datetime2(0)" in text
    assert "PRIMARY KEY" in text
    assert "REFERENCES gold.dim_site" in text
    assert "CHECK (downtime_min <= eligible_min)" in text
    assert "CHECK (eligible_min + maintenance_min = 1440)" in text
    assert "end_ts > start_ts" in text
    assert "availability_pct BETWEEN 0 AND 100" in text
    assert "load_audit" in text


def test_all_views_exist_with_decimal_division() -> None:
    """As 6 views existem e evitam divisão inteira (NULLIF + CAST decimal)."""
    text = _view_text()
    for view in VIEWS:
        assert f"gold.{view}" in text, view
    assert text.count("CREATE OR ALTER VIEW") == len(VIEWS)
    # Evitar divisão inteira: NULLIF e CAST decimal em todas as views.
    assert "NULLIF" in text
    assert re.search(r"CAST\(", text)
    assert "decimal(" in text


def test_penalties_view_recalculates_tier_and_value() -> None:
    """vw_penalties recalcula a faixa (OUTER APPLY) e o valor em euros."""
    text = (VIEWS_DIR / "50_vw_penalties.sql").read_text(encoding="utf-8")
    assert "dim_penalty_tier" in text
    assert "OUTER APPLY" in text
    assert "penalty_eur_calc" in text
    assert "monthly_fee_eur * m.penalty_pct / 100.0" in text


def test_promotion_order_is_safe_and_atomic() -> None:
    """Promoção atómica: apaga factos antes das dimensões e insere ao contrário."""
    sql = PROMOTE.read_text(encoding="utf-8")
    assert "SET XACT_ABORT ON" in sql
    assert "BEGIN TRANSACTION" in sql and "COMMIT TRANSACTION" in sql
    assert "ROLLBACK TRANSACTION" in sql
    assert "$(ForceFailure)" in sql

    deletes = [m.group(1) for m in re.finditer(r"DELETE FROM gold\.(\w+);", sql)]
    assert deletes[:4] == [
        "fact_sla_site_monthly",
        "fact_sla_device_daily",
        "fact_outage_episode",
        "fact_incident",
    ]
    assert deletes[4:] == [
        "dim_penalty_tier",
        "dim_sla_contract",
        "dim_device",
        "dim_site",
        "dim_date",
    ]

    inserts = [m.group(1) for m in re.finditer(r"INSERT INTO gold\.(\w+)", sql)]
    assert inserts[:5] == [
        "dim_date",
        "dim_site",
        "dim_device",
        "dim_sla_contract",
        "dim_penalty_tier",
    ]
    assert inserts[5:] == [
        "fact_incident",
        "fact_outage_episode",
        "fact_sla_device_daily",
        "fact_sla_site_monthly",
    ]


def test_promotion_reconciles_counts_and_guards_empty_staging() -> None:
    """A promoção compara contagens stg/gold e recusa staging vazio."""
    sql = PROMOTE.read_text(encoding="utf-8")
    assert "Contagem divergente" in sql
    for table in GOLD_TABLES:
        assert f"'{table}'" in sql, table
    assert sql.count("stg_rows <> gold_rows") == 2
    assert sql.count("Staging vazio") == 5
    assert "THROW 50003" in sql


@pytest.mark.parametrize("view", sorted(VIEWS))
def test_view_file_declares_expected_view(view: str) -> None:
    """Cada view é declarada exatamente num ficheiro."""
    matches = [
        path
        for path in VIEWS_DIR.glob("*.sql")
        if f"CREATE OR ALTER VIEW gold.{view}" in path.read_text(encoding="utf-8")
    ]
    assert len(matches) == 1, view


def test_mtbf_counts_consolidated_episodes_not_raw_incidents() -> None:
    """MTBF conta episódios consolidados, não incidentes brutos (evita dupla contagem)."""
    for name in ("20_vw_sla_site_monthly.sql", "30_vw_sla_device_monthly.sql"):
        text = (VIEWS_DIR / name).read_text(encoding="utf-8")
        failures = text.split("failures AS (", 1)[1].split(")\nSELECT", 1)[0]
        assert "gold.fact_outage_episode" in failures, name
        assert "gold.fact_incident" not in failures, name


def test_penalties_view_maps_target_met_to_zero_tier() -> None:
    """Meta cumprida mapeia para a faixa 0 % e há flag de consistência."""
    text = (VIEWS_DIR / "50_vw_penalties.sql").read_text(encoding="utf-8")
    assert "m.availability_pct >= c.target_pct" in text
    assert "COALESCE(t.min_pct, c.target_pct)" in text
    assert "COALESCE(t.max_pct, c.target_pct)" in text
    assert "is_penalty_consistent" in text


def test_views_do_not_aggregate_bit_columns_with_max_min() -> None:
    """SQL Server rejeita MAX/MIN sobre bit (erro 8117): converter antes."""
    bit_cols = set(re.findall(r"(\w+)\s+bit\b", _ddl_text(), flags=re.IGNORECASE))
    assert bit_cols, "DDL deve declarar colunas bit"
    for col in bit_cols:
        pattern = rf"\b(MAX|MIN)\(\s*(\w+\.)?{col}\s*\)"
        assert not re.search(pattern, _view_text(), flags=re.IGNORECASE), col
