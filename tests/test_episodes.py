"""Testes da janela do relatório e das regras de episódios de falha."""

from __future__ import annotations

from datetime import date, datetime

import pytest

from gold.availability import (
    Interval,
    build_device_daily_metrics,
    build_failure_episodes,
    build_maintenance_intervals,
    merge_intervals,
    site_month_key,
    subtract_intervals,
)
from gold.periods import Period, period_from_manifest


def _dt(text: str) -> datetime:
    """Atalho para `datetime.fromisoformat` (legibilidade dos casos)."""
    return datetime.fromisoformat(text)


@pytest.fixture()
def period() -> Period:
    """Período curto de 2 dias: 2026-11-09 00:00 a 2026-11-11 00:00."""
    return Period(_dt("2026-11-09 00:00:00"), _dt("2026-11-11 00:00:00"))


def test_period_from_manifest_and_partial_months() -> None:
    """30 dias a partir de 9/11 tocam 2 meses, ambos parciais; `clip` corta."""
    period = period_from_manifest(
        {"start_ts": "2026-11-09T00:00:00", "days": 30}
    )
    assert period.start == _dt("2026-11-09 00:00:00")
    assert period.end == _dt("2026-12-09 00:00:00")
    assert len(period.days) == 30
    assert day_count(period.days) == 30
    assert period.months == [date(2026, 11, 1), date(2026, 12, 1)]
    assert period.is_partial_month(date(2026, 11, 1)) is True
    assert period.is_partial_month(date(2026, 12, 1)) is True
    assert period.clip(_dt("2026-11-08 23:00:00"), _dt("2026-11-09 01:00:00")) == (
        _dt("2026-11-09 00:00:00"),
        _dt("2026-11-09 01:00:00"),
    )


def day_count(days: list[date]) -> int:
    """Dias de calendário entre o primeiro e o último dia, inclusive.

    Args:
        days: Lista ordenada de dias.

    Returns:
        Número de dias do intervalo (deteta buracos na lista).
    """
    return (days[-1] - days[0]).days + 1


def test_merge_overlapping_and_contiguous() -> None:
    """Sobrepostos e contíguos unem-se; separados por 1 h ficam distintos."""
    intervals = [
        Interval(_dt("2026-11-09 00:00:00"), _dt("2026-11-09 02:00:00")),
        Interval(_dt("2026-11-09 01:00:00"), _dt("2026-11-09 03:00:00")),
        Interval(_dt("2026-11-09 03:00:00"), _dt("2026-11-09 04:00:00")),
        Interval(_dt("2026-11-09 05:00:00"), _dt("2026-11-09 06:00:00")),
    ]
    merged = merge_intervals(intervals)
    assert [(item.start.hour, item.end.hour) for item in merged] == [(0, 4), (5, 6)]


def test_subtract_failure_from_maintenance() -> None:
    """Uma falha no meio da manutenção parte-a em dois fragmentos."""
    maintenance = [Interval(_dt("2026-11-09 00:00:00"), _dt("2026-11-09 04:00:00"))]
    failure = [Interval(_dt("2026-11-09 01:00:00"), _dt("2026-11-09 02:00:00"))]

    remaining = subtract_intervals(maintenance, failure)
    assert [(item.start.hour, item.end.hour) for item in remaining] == [(0, 1), (2, 4)]


def test_episodes_merge_only_failures_and_clip_to_period(period: Period) -> None:
    """Só `unplanned_outage` forma episódios; o que passa do fim é censurado."""
    incidents = [
        {
            "device_id": "DEV-0001",
            "availability_class": "unplanned_outage",
            "start_ts": _dt("2026-11-09 01:00:00"),
            "end_ts": _dt("2026-11-09 02:00:00"),
        },
        {
            "device_id": "DEV-0001",
            "availability_class": "unplanned_outage",
            "start_ts": _dt("2026-11-09 02:00:00"),
            "end_ts": _dt("2026-11-09 03:00:00"),
        },
        {
            "device_id": "DEV-0001",
            "availability_class": "degraded",
            "start_ts": _dt("2026-11-10 00:00:00"),
            "end_ts": _dt("2026-11-10 02:00:00"),
        },
        {
            "device_id": "DEV-0001",
            "availability_class": "unplanned_outage",
            "start_ts": _dt("2026-11-10 23:00:00"),
            "end_ts": _dt("2026-11-11 01:00:00"),
        },
    ]

    episodes = build_failure_episodes(incidents, period)
    assert len(episodes) == 2
    first, second = episodes
    assert first.start == _dt("2026-11-09 01:00:00")
    assert first.end == _dt("2026-11-09 03:00:00")
    assert first.duration_min == 120
    assert first.is_censored is False
    # Cortada pelo fim do período e censurada: não entra no MTTR.
    assert second.end == period.end
    assert second.duration_min == 60
    assert second.is_censored is True


def test_maintenance_is_union_and_removes_failure(period: Period) -> None:
    """Manutenções sobrepostas são unidas numa só janela de 300 min."""
    incidents = [
        {
            "device_id": "DEV-0001",
            "availability_class": "planned_maintenance",
            "start_ts": _dt("2026-11-09 00:00:00"),
            "end_ts": _dt("2026-11-09 04:00:00"),
        },
        {
            "device_id": "DEV-0001",
            "availability_class": "planned_maintenance",
            "start_ts": _dt("2026-11-09 03:00:00"),
            "end_ts": _dt("2026-11-09 05:00:00"),
        },
        {
            "device_id": "DEV-0001",
            "availability_class": "unplanned_outage",
            "start_ts": _dt("2026-11-09 01:00:00"),
            "end_ts": _dt("2026-11-09 02:00:00"),
        },
    ]
    maintenance = build_maintenance_intervals(incidents, period)
    assert len(maintenance["DEV-0001"]) == 1
    assert maintenance["DEV-0001"][0].minutes == 300


def test_episode_end_month_counts_midnight_first_in_previous_month(period: Period) -> None:
    """Fim a 1/12 00:00 pertence a novembro (intervalo semiaberto)."""
    incidents = [
        {
            "device_id": "DEV-0001",
            "availability_class": "unplanned_outage",
            "start_ts": _dt("2026-11-09 01:00:00"),
            "end_ts": _dt("2026-12-01 00:00:00"),
        }
    ]
    episode = build_failure_episodes(incidents, period)[0]
    assert site_month_key(episode, period) == date(2026, 11, 1)


def test_daily_metrics_split_across_midnight_and_keep_eligible(period: Period) -> None:
    """Falha 23:00-01:00 dá 60 min a cada dia e mantém elegível + manutenção = 1440."""
    incidents = [
        {
            "device_id": "DEV-0001",
            "availability_class": "unplanned_outage",
            "start_ts": _dt("2026-11-09 23:00:00"),
            "end_ts": _dt("2026-11-10 01:00:00"),
        }
    ]
    episodes = build_failure_episodes(incidents, period)
    maintenance = build_maintenance_intervals(incidents, period)
    rows = build_device_daily_metrics(
        [{"device_id": "DEV-0001", "site_id": "SITE-001"}],
        period,
        episodes,
        maintenance,
        {},
    )

    by_day = {row.date_key: row for row in rows}
    assert by_day[date(2026, 11, 9)].downtime_min == 60
    assert by_day[date(2026, 11, 10)].downtime_min == 60
    for row in rows:
        assert row.eligible_min + row.maintenance_min == 1440
        assert row.eligible_min == 1440
