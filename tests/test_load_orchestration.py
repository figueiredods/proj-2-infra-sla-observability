"""Orquestração da carga sem servidor: ordem, auditoria e propagação de erro."""

from __future__ import annotations

import pytest

from load.config import SqlServerConfig
from load.sqlserver import SqlServerError
from load import sqlserver_load

CONFIG = SqlServerConfig(
    host="127.0.0.1",
    port=1433,
    database="infra_sla",
    admin_user="sa",
    admin_password="admin",
    app_user="app",
    app_password="secret",
    trust_server_certificate=True,
)

COUNTS = {"dim_date": 30, "dim_site": 20, "fact_sla_device_daily": 6000}


def test_success_path_stages_promotes_and_audits(monkeypatch: pytest.MonkeyPatch) -> None:
    """Caminho feliz: staging -> promoção -> auditoria de sucesso, por esta ordem."""
    calls: list[str] = []
    monkeypatch.setattr(sqlserver_load, "check_latest_silver_run", lambda *a: "run-1")
    monkeypatch.setattr(
        sqlserver_load,
        "stage_all",
        lambda *a: (calls.append("stage"), COUNTS)[1],
    )
    monkeypatch.setattr(
        sqlserver_load,
        "run_promotion",
        lambda config, force: calls.append(f"promote:{force}"),
    )
    monkeypatch.setattr(
        sqlserver_load,
        "audit_success",
        lambda config, run_id, counts: calls.append(f"audit:{run_id}"),
    )
    monkeypatch.setattr(
        sqlserver_load,
        "audit_failure",
        lambda *a: calls.append("audit-failure"),
    )
    monkeypatch.setattr(sqlserver_load, "apply_ddl", lambda config: calls.append("ddl"))

    summary = sqlserver_load.load_gold_to_sqlserver(
        config=CONFIG, spark=object(), apply_ddl_scripts=False
    )

    assert calls == ["stage", "promote:None", "audit:run-1"]
    assert summary["run_id"] == "run-1"
    assert summary["total_rows"] == sum(COUNTS.values())


def test_failure_path_audits_and_reraises(monkeypatch: pytest.MonkeyPatch) -> None:
    """Promoção falhada: audita `failed` e relança o erro original."""
    calls: list[str] = []
    monkeypatch.setattr(sqlserver_load, "check_latest_silver_run", lambda *a: "run-2")
    monkeypatch.setattr(
        sqlserver_load, "stage_all", lambda *a: COUNTS
    )

    def boom(config: SqlServerConfig, force: str | None) -> None:
        """Substituto de `run_promotion` que falha sempre."""
        raise SqlServerError("promoção falhou")

    monkeypatch.setattr(sqlserver_load, "run_promotion", boom)
    monkeypatch.setattr(
        sqlserver_load, "audit_success", lambda *a: calls.append("success")
    )
    monkeypatch.setattr(
        sqlserver_load,
        "audit_failure",
        lambda config, run_id, error: calls.append(f"failed:{run_id}"),
    )

    with pytest.raises(SqlServerError, match="promoção falhou"):
        sqlserver_load.load_gold_to_sqlserver(
            config=CONFIG, spark=object(), apply_ddl_scripts=False
        )
    assert calls == ["failed:run-2"]


def test_forced_failure_table_is_forwarded(monkeypatch: pytest.MonkeyPatch) -> None:
    """`force_failure_table` chega intacto a `run_promotion`."""
    seen: list[str | None] = []
    monkeypatch.setattr(sqlserver_load, "check_latest_silver_run", lambda *a: "run-3")
    monkeypatch.setattr(sqlserver_load, "stage_all", lambda *a: COUNTS)
    monkeypatch.setattr(
        sqlserver_load, "run_promotion", lambda config, force: seen.append(force)
    )
    monkeypatch.setattr(sqlserver_load, "audit_success", lambda *a: None)

    sqlserver_load.load_gold_to_sqlserver(
        config=CONFIG,
        spark=object(),
        apply_ddl_scripts=False,
        force_failure_table="fact_sla_site_monthly",
    )
    assert seen == ["fact_sla_site_monthly"]
