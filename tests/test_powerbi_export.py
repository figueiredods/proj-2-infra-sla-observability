"""Testes dos datasets Power BI (funções puras sobre pandas, sem Spark)."""

from __future__ import annotations

import json
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest

from export.powerbi_export import (
    InvariantError,
    build_datasets,
    check_invariants,
    write_datasets,
)


def _tables() -> dict[str, pd.DataFrame]:
    """Dois equipamentos num site, 3 dias a cavalo entre novembro e dezembro."""
    days = [date(2026, 11, 29), date(2026, 11, 30), date(2026, 12, 1)]
    daily_rows = []
    for device in ("DEV-1", "DEV-2"):
        for day in days:
            downtime = 0
            maintenance = 0
            if device == "DEV-1" and day == date(2026, 11, 29):
                downtime = 60  # episódio 1: 10:00-11:00
            if device == "DEV-1" and day == date(2026, 11, 30):
                downtime = 30  # episódio 2: 23:30-24:00 (+ 30 min no dia 1)
            if device == "DEV-1" and day == date(2026, 12, 1):
                downtime = 30
            if device == "DEV-2" and day == date(2026, 11, 30):
                maintenance = 120
            daily_rows.append(
                {
                    "device_id": device,
                    "date_key": day,
                    "eligible_min": 1440 - maintenance,
                    "downtime_min": downtime,
                    "maintenance_min": maintenance,
                    "degraded_hours": 0,
                    "ok_hours": 24 if device == "DEV-1" else 12,
                }
            )
    return {
        "dim_date": pd.DataFrame(
            {
                "date_key": days,
                "year": [2026] * 3,
                "month": [11, 11, 12],
                "is_partial_month": [1, 1, 1],
            }
        ),
        "dim_site": pd.DataFrame(
            [{"site_id": "S1", "site_name": "Site 1", "city": "Porto",
              "region": "Norte", "criticality": "tier1"}]
        ),
        "dim_device": pd.DataFrame(
            [
                {"device_id": "DEV-1", "site_id": "S1"},
                {"device_id": "DEV-2", "site_id": "S1"},
            ]
        ),
        "dim_sla_contract": pd.DataFrame(
            [{"site_id": "S1", "target_pct": Decimal("99.95"),
              "monthly_fee_eur": Decimal("5000.00")}]
        ),
        "dim_penalty_tier": pd.DataFrame(
            [
                {"tier_id": 1, "min_pct": Decimal("0"), "max_pct": Decimal("98"), "penalty_pct": Decimal("25")},
                {"tier_id": 2, "min_pct": Decimal("98"), "max_pct": Decimal("99"), "penalty_pct": Decimal("10")},
                {"tier_id": 3, "min_pct": Decimal("99"), "max_pct": None, "penalty_pct": Decimal("5")},
                {"tier_id": 4, "min_pct": None, "max_pct": None, "penalty_pct": Decimal("0")},
            ]
        ),
        "fact_outage_episode": pd.DataFrame(
            [
                {"device_id": "DEV-1", "start_ts": datetime(2026, 11, 29, 10),
                 "end_ts": datetime(2026, 11, 29, 11), "duration_min": 60,
                 "is_censored": False},
                {"device_id": "DEV-1", "start_ts": datetime(2026, 11, 30, 23, 30),
                 "end_ts": datetime(2026, 12, 1, 0, 30), "duration_min": 60,
                 "is_censored": False},
            ]
        ),
        "fact_sla_device_daily": pd.DataFrame(daily_rows),
        "fact_sla_site_monthly": pd.DataFrame(
            [
                # Novembro: elegível 2*2*1440 - 120 = 5640; downtime 90.
                {"site_id": "S1", "month_start": date(2026, 11, 1),
                 "eligible_min": 5640, "downtime_min": 90,
                 "availability_pct": Decimal("98.404255"),
                 "penalty_pct": Decimal("10.00"), "penalty_eur": Decimal("500.00")},
                # Dezembro: elegível 2880; downtime 30 -> 98.958333 < 99.
                {"site_id": "S1", "month_start": date(2026, 12, 1),
                 "eligible_min": 2880, "downtime_min": 30,
                 "availability_pct": Decimal("98.958333"),
                 "penalty_pct": Decimal("10.00"), "penalty_eur": Decimal("500.00")},
            ]
        ),
    }


def test_invariants_hold_and_reconcile_daily_monthly_episodes() -> None:
    """Dados coerentes passam as 4 invariantes e os totais coincidem (120 min)."""
    summary = check_invariants(_tables())
    assert summary["eligible_plus_maintenance_1440"] is True
    assert summary["total_downtime_min"] == 120
    assert summary["total_episode_min"] == 120
    assert summary["total_monthly_downtime_min"] == 120


def test_invariant_1440_violation_aborts() -> None:
    """eligible + maintenance != 1440 aborta o export."""
    tables = _tables()
    tables["fact_sla_device_daily"].loc[0, "maintenance_min"] = 10
    with pytest.raises(InvariantError, match="1440"):
        check_invariants(tables)


def test_daily_vs_monthly_divergence_aborts() -> None:
    """Downtime mensal diferente da soma diária aborta o export."""
    tables = _tables()
    tables["fact_sla_site_monthly"].loc[0, "downtime_min"] = 91
    with pytest.raises(InvariantError, match="mensais"):
        check_invariants(tables)


def test_daily_vs_episode_divergence_aborts() -> None:
    """Soma dos episódios diferente do downtime diário aborta o export."""
    tables = _tables()
    tables["fact_outage_episode"].loc[0, "duration_min"] = 61
    with pytest.raises(InvariantError, match="episódios"):
        check_invariants(tables)


def test_site_daily_coverage_sums_minutes_and_hours() -> None:
    """Agregação site/dia soma minutos e calcula a cobertura (36/48 h = 75 %)."""
    daily = build_datasets(_tables())["site_daily_coverage"]
    assert len(daily) == 3
    nov30 = daily[daily["date_key"] == date(2026, 11, 30)].iloc[0]
    assert nov30["eligible_min"] + nov30["maintenance_min"] == 2 * 1440
    assert nov30["downtime_min"] == 30
    assert nov30["coverage_pct"] == Decimal("75.000000")  # 36 de 48 horas
    assert daily["downtime_min"].sum() == 120


def test_mttr_mtbf_follow_end_and_start_month_rules() -> None:
    """MTTR conta no mês de fim; MTBF conta falhas pelo mês de início."""
    rel = build_datasets(_tables())["site_monthly_reliability"]
    nov = rel[rel["month_start"] == date(2026, 11, 1)].iloc[0]
    dec = rel[rel["month_start"] == date(2026, 12, 1)].iloc[0]
    # Ambos os episódios começam em novembro.
    assert nov["failure_count"] == 2 and dec["failure_count"] == 0
    # O episódio 2 termina a 1/12 00:30 -> MTTR de dezembro.
    assert nov["repaired_count"] == 1 and nov["mttr_min"] == Decimal("60.00")
    assert dec["mttr_min"] == Decimal("60.00")
    assert nov["mtbf_min"] == Decimal("2775.00")  # (5640 - 90) / 2
    assert dec["mtbf_min"] is None
    assert nov["is_breach"] == 1


def test_contract_penalties_recalculate_tier() -> None:
    """A faixa é recalculada a partir de dim_penalty_tier e bate com a Gold."""
    pen = build_datasets(_tables())["contract_penalties"]
    assert list(pen["tier_id"]) == [2, 2]
    assert all(pen["is_penalty_consistent"] == 1)
    assert list(pen["penalty_eur_calc"]) == [Decimal("500.00")] * 2


def test_penalty_inconsistency_aborts() -> None:
    """Uma penalidade da Gold diferente do recálculo aborta o export."""
    tables = _tables()
    tables["fact_sla_site_monthly"].loc[1, "penalty_pct"] = Decimal("5.00")
    with pytest.raises(InvariantError, match="penalidade"):
        build_datasets(tables)


def test_meeting_target_maps_to_zero_tier() -> None:
    """Disponibilidade acima da meta mapeia para a faixa 4 (0 %) sem breach."""
    tables = _tables()
    monthly = tables["fact_sla_site_monthly"]
    monthly.loc[1, ["availability_pct", "penalty_pct", "penalty_eur"]] = [
        Decimal("99.990000"), Decimal("0.00"), Decimal("0.00"),
    ]
    pen = build_datasets(tables)["contract_penalties"]
    assert pen.iloc[1]["tier_id"] == 4
    assert pen.iloc[1]["is_breach"] == 0


def test_write_datasets_creates_csv_and_manifest(tmp_path: Path) -> None:
    """Grava os 5 CSV e um manifesto com contagens e invariantes."""
    tables = _tables()
    manifest = write_datasets(
        build_datasets(tables), tmp_path, check_invariants(tables)
    )
    for name in ("site_daily_coverage", "site_monthly_reliability",
                 "contract_penalties", "dim_site", "dim_date"):
        assert (tmp_path / f"{name}.csv").is_file(), name
    saved = json.loads((tmp_path / "_export_manifest.json").read_text())
    assert saved["datasets"] == manifest["datasets"]
    assert saved["invariants"]["downtime_daily_eq_episodes"] is True
    header = (tmp_path / "contract_penalties.csv").read_text().splitlines()[0]
    assert "penalty_eur_calc" in header and "tier_id" in header
