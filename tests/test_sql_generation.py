"""Testes da configuração e do gerador de SQL (sem servidor)."""

from __future__ import annotations

from decimal import Decimal

import pytest

from load.config import ConfigError, SqlServerConfig, load_env_file, parse_bool
from load.sqlserver import (
    SqlServerError,
    describe_error,
    execute_script,
    render_sql,
    split_batches,
    sql_literal,
)
from load.verify import compare_metrics

BASE_ENV = {
    "MSSQL_ADMIN_PASSWORD": "admin-secret",
    "MSSQL_APP_PASSWORD": "app-secret",
}


def test_defaults_for_local_environment() -> None:
    config = SqlServerConfig.from_env(env=BASE_ENV, env_file=None)
    assert config.host == "127.0.0.1"
    assert config.port == 1433
    assert config.database == "infra_sla"
    assert config.app_user == "infra_sla_app"
    assert config.trust_server_certificate is True
    assert config.is_local is True
    assert "trustServerCertificate=true" in config.jdbc_url
    assert "loginTimeout=10" in config.jdbc_url


def test_remote_host_never_trusts_certificate() -> None:
    env = dict(BASE_ENV, MSSQL_HOST="sql.example.com", MSSQL_TRUST_SERVER_CERTIFICATE="true")
    config = SqlServerConfig.from_env(env=env, env_file=None)
    assert config.trust_server_certificate is False
    assert "trustServerCertificate=false" in config.jdbc_url


def test_jdbc_package_is_pinned() -> None:
    config = SqlServerConfig.from_env(env=BASE_ENV, env_file=None)
    assert config.jdbc_package == "com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11"
    env = dict(BASE_ENV, MSSQL_JDBC_VERSION="12.6.4")
    assert (
        SqlServerConfig.from_env(env=env, env_file=None).jdbc_package
        == "com.microsoft.sqlserver:mssql-jdbc:12.6.4.jre11"
    )


def test_missing_passwords_are_rejected() -> None:
    with pytest.raises(ConfigError, match="MSSQL_ADMIN_PASSWORD"):
        SqlServerConfig.from_env(env={}, env_file=None)
    with pytest.raises(ConfigError, match="MSSQL_APP_PASSWORD"):
        SqlServerConfig.from_env(
            env={"MSSQL_ADMIN_PASSWORD": "x"}, env_file=None
        )


def test_invalid_port_is_rejected() -> None:
    env = dict(BASE_ENV, MSSQL_PORT="abc")
    with pytest.raises(ConfigError, match="MSSQL_PORT"):
        SqlServerConfig.from_env(env=env, env_file=None)


def test_invalid_identifier_is_rejected() -> None:
    env = dict(BASE_ENV, MSSQL_APP_USER="app]; DROP LOGIN sa;--")
    with pytest.raises(ConfigError, match="MSSQL_APP_USER"):
        SqlServerConfig.from_env(env=env, env_file=None)


def test_parse_bool() -> None:
    assert parse_bool("true") and parse_bool("1") and parse_bool("yes")
    assert not parse_bool("false") and not parse_bool("0")
    assert parse_bool(None, default=True)


def test_env_file_is_loaded_without_overriding(tmp_path, monkeypatch) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "# comentário\nexport MSSQL_HOST=db.local\nMSSQL_PORT='1444'\n",
        encoding="utf-8",
    )
    monkeypatch.delenv("MSSQL_HOST", raising=False)
    monkeypatch.delenv("MSSQL_PORT", raising=False)
    load_env_file(env_file)
    import os

    assert os.environ["MSSQL_HOST"] == "db.local"
    assert os.environ["MSSQL_PORT"] == "1444"


def test_split_batches_ignores_go_inside_statements() -> None:
    script = """
    SELECT 1;
    GO
    -- comentário com GO no meio não conta
    SELECT 'GO' AS texto;
    go
    SELECT 2;
    """
    batches = split_batches(script)
    assert len(batches) == 3
    assert batches[0].strip().startswith("SELECT 1")
    assert "SELECT 'GO' AS texto" in batches[1]
    assert batches[2].strip() == "SELECT 2;"


def test_render_sql_replaces_variables_and_fails_when_missing() -> None:
    assert (
        render_sql("SELECT '$(Value)'", {"Value": "a'b"})
        == "SELECT 'a'b'"
    )
    assert render_sql("SELECT '$(Value)'", {"Value": sql_literal("a'b")}) == (
        "SELECT 'a''b'"
    )
    with pytest.raises(KeyError, match="Missing"):
        render_sql("SELECT $(Missing)", {})


def test_compare_metrics_normalises_decimals() -> None:
    delta = {
        ("fact_sla_site_monthly", "rows"): 40,
        ("fact_sla_site_monthly", "sum_penalty_eur"): Decimal("700.00"),
    }
    sql = {
        ("fact_sla_site_monthly", "rows"): 40,
        ("fact_sla_site_monthly", "sum_penalty_eur"): Decimal("700.000"),
    }
    assert compare_metrics(delta, sql) == []
    sql[("fact_sla_site_monthly", "sum_penalty_eur")] = Decimal("699.99")
    differences = compare_metrics(delta, sql)
    assert len(differences) == 1
    assert "sum_penalty_eur" in differences[0]


def test_pymssql_byte_messages_are_decoded_for_audit() -> None:
    """pymssql devolve (código, bytes UTF-8); o texto auditado tem de ser legível."""
    raw = "Falha forçada: rollback da promoção.".encode("utf-8")

    class _Cursor:
        def execute(self, _batch: str) -> None:
            raise RuntimeError(50003, raw)

    class _Connection:
        def cursor(self) -> _Cursor:
            return _Cursor()

    assert describe_error(RuntimeError(50003, raw)) == (
        "50003 Falha forçada: rollback da promoção."
    )
    with pytest.raises(SqlServerError, match="Falha forçada"):
        execute_script(_Connection(), "SELECT 1;")
