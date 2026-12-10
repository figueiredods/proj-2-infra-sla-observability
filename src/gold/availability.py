"""Intervalos semiabertos, episódios de falha e métricas de disponibilidade.

As regras de negócio são intencionalmente explícitas:

- Só `unplanned_outage` é indisponibilidade; `degraded` é reportado à parte.
- Janelas sobrepostas **ou contíguas** do mesmo equipamento são unidas num
  único episódio.
- A manutenção é a união de `planned_maintenance` menos os minutos em falha.
- `eligible_min = 1440 - maintenance_min` por equipamento/dia.
- Um episódio que termina no fim do período é `is_censored` e fica fora do
  MTTR.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from typing import Any, Iterable, Mapping, Sequence

from gold.periods import MINUTES_PER_DAY, Period, day_bounds
from gold.penalties import (
    ContractTerms,
    PenaltyTier,
    HUNDRED,
    quantize_availability,
    quantize_pct,
    select_penalty_pct,
)

FAILURE_CLASS = "unplanned_outage"
MAINTENANCE_CLASS = "planned_maintenance"
DEGRADED_CLASS = "degraded"


@dataclass(frozen=True, order=True)
class Interval:
    """Intervalo semiaberto `[start, end)`."""

    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        if self.end <= self.start:
            raise ValueError(f"Intervalo inválido: {self.start} -> {self.end}")

    @property
    def minutes(self) -> int:
        return int(round((self.end - self.start).total_seconds() / 60))


@dataclass(frozen=True)
class OutageEpisode:
    """Falha não planeada consolidada de um equipamento."""

    device_id: str
    start: datetime
    end: datetime
    duration_min: int
    is_censored: bool


@dataclass(frozen=True)
class DeviceDayMetrics:
    device_id: str
    date_key: date
    eligible_min: int
    downtime_min: int
    maintenance_min: int
    degraded_hours: int
    ok_hours: int

    @property
    def availability_pct(self) -> Decimal | None:
        if self.eligible_min <= 0:
            return None
        return quantize_availability(
            Decimal(self.eligible_min - self.downtime_min)
            * HUNDRED
            / Decimal(self.eligible_min)
        )


@dataclass(frozen=True)
class SiteMonthMetrics:
    site_id: str
    month_start: date
    eligible_min: int
    downtime_min: int
    availability_pct: Decimal | None
    penalty_pct: Decimal
    penalty_eur: Decimal


def merge_intervals(intervals: Iterable[Interval]) -> list[Interval]:
    """Une intervalos sobrepostos ou contíguos, por ordem cronológica."""
    ordered = sorted(intervals)
    merged: list[Interval] = []
    for interval in ordered:
        if not merged or interval.start > merged[-1].end:
            merged.append(interval)
        else:
            previous = merged[-1]
            merged[-1] = Interval(previous.start, max(previous.end, interval.end))
    return merged


def subtract_intervals(
    base: Iterable[Interval], cuts: Iterable[Interval]
) -> list[Interval]:
    """Remove de `base` os minutos cobertos por `cuts`."""
    cut_list = merge_intervals(cuts)
    result: list[Interval] = []
    for interval in merge_intervals(base):
        segments = [interval]
        for cut in cut_list:
            next_segments: list[Interval] = []
            for segment in segments:
                if cut.end <= segment.start or cut.start >= segment.end:
                    next_segments.append(segment)
                    continue
                if cut.start > segment.start:
                    next_segments.append(Interval(segment.start, cut.start))
                if cut.end < segment.end:
                    next_segments.append(Interval(cut.end, segment.end))
            segments = next_segments
        result.extend(segments)
    return sorted(result)


def overlap_minutes(interval: Interval, start: datetime, end: datetime) -> int:
    """Minutos de um intervalo dentro de `[start, end)`."""
    left = max(interval.start, start)
    right = min(interval.end, end)
    if right <= left:
        return 0
    return int(round((right - left).total_seconds() / 60))


def clip_intervals(intervals: Iterable[Interval], period: Period) -> list[Interval]:
    """Corta intervalos ao período, descartando os que ficam vazios."""
    result: list[Interval] = []
    for interval in intervals:
        clipped = period.clip(interval.start, interval.end)
        if clipped is not None:
            result.append(Interval(*clipped))
    return result


def _incident_intervals(
    incidents: Iterable[Mapping[str, Any]], availability_class: str
) -> dict[str, list[Interval]]:
    grouped: dict[str, list[Interval]] = {}
    for incident in incidents:
        if incident["availability_class"] != availability_class:
            continue
        grouped.setdefault(str(incident["device_id"]), []).append(
            Interval(incident["start_ts"], incident["end_ts"])
        )
    return grouped


def build_failure_episodes(
    incidents: Iterable[Mapping[str, Any]], period: Period
) -> list[OutageEpisode]:
    """Consolida as falhas por equipamento em episódios semiabertos."""
    grouped = _incident_intervals(incidents, FAILURE_CLASS)
    episodes: list[OutageEpisode] = []
    for device_id, intervals in grouped.items():
        for interval in merge_intervals(clip_intervals(intervals, period)):
            episodes.append(
                OutageEpisode(
                    device_id=device_id,
                    start=interval.start,
                    end=interval.end,
                    duration_min=interval.minutes,
                    is_censored=interval.end >= period.end,
                )
            )
    return sorted(episodes, key=lambda episode: (episode.device_id, episode.start))


def build_maintenance_intervals(
    incidents: Iterable[Mapping[str, Any]], period: Period
) -> dict[str, list[Interval]]:
    """União de manutenções planeadas por equipamento, cortada ao período."""
    grouped = _incident_intervals(incidents, MAINTENANCE_CLASS)
    return {
        device_id: merge_intervals(clip_intervals(intervals, period))
        for device_id, intervals in grouped.items()
    }


def _group_by_device(episodes: Sequence[OutageEpisode]) -> dict[str, list[Interval]]:
    grouped: dict[str, list[Interval]] = {}
    for episode in episodes:
        grouped.setdefault(episode.device_id, []).append(
            Interval(episode.start, episode.end)
        )
    return {device: merge_intervals(intervals) for device, intervals in grouped.items()}


def build_device_daily_metrics(
    devices: Iterable[Mapping[str, Any]],
    period: Period,
    episodes: Sequence[OutageEpisode],
    maintenance: Mapping[str, Sequence[Interval]],
    telemetry_counts: Mapping[tuple[str, date], Mapping[str, int]],
) -> list[DeviceDayMetrics]:
    """Uma linha por equipamento/dia, com minutos elegíveis e indisponíveis."""
    failures = _group_by_device(episodes)
    rows: list[DeviceDayMetrics] = []
    for device in devices:
        device_id = str(device["device_id"])
        device_failures = failures.get(device_id, [])
        device_maintenance = list(maintenance.get(device_id, []))
        effective_maintenance = subtract_intervals(
            device_maintenance, device_failures
        )
        for day in period.days:
            start, end = day_bounds(day)
            downtime = sum(
                overlap_minutes(interval, start, end) for interval in device_failures
            )
            maintenance_min = sum(
                overlap_minutes(interval, start, end)
                for interval in effective_maintenance
            )
            eligible = MINUTES_PER_DAY - maintenance_min
            if downtime > eligible:
                raise ValueError(
                    f"{device_id} em {day}: downtime {downtime} > elegível "
                    f"{eligible}; incidentes incoerentes."
                )
            counts = telemetry_counts.get((device_id, day), {})
            rows.append(
                DeviceDayMetrics(
                    device_id=device_id,
                    date_key=day,
                    eligible_min=eligible,
                    downtime_min=downtime,
                    maintenance_min=maintenance_min,
                    degraded_hours=int(counts.get("degraded_hours", 0)),
                    ok_hours=int(counts.get("ok_hours", 0)),
                )
            )
    return rows


def _episode_end_month(episode: OutageEpisode, period: Period) -> date | None:
    """Mês do fim; um fim exatamente à meia-noite do dia 1 conta no mês anterior."""
    end = episode.end
    if end == period.end:
        end = end - timedelta(microseconds=1)
    elif end.time() == datetime.min.time() and end.day == 1:
        end = end - timedelta(microseconds=1)
    if not (period.start < episode.end <= period.end):
        return None
    return date(end.year, end.month, 1)


def site_month_key(episode: OutageEpisode, period: Period) -> date | None:
    return _episode_end_month(episode, period)


def build_site_monthly_metrics(
    sites: Iterable[Mapping[str, Any]],
    devices: Iterable[Mapping[str, Any]],
    daily: Sequence[DeviceDayMetrics],
    episodes: Sequence[OutageEpisode],
    contracts: Mapping[str, ContractTerms],
    tiers: Iterable[PenaltyTier],
    period: Period,
) -> list[SiteMonthMetrics]:
    """Soma minutos por site/mês e aplica a penalidade contratual."""
    site_rows = list(sites)
    device_rows = list(devices)
    site_of_device = {
        str(device["device_id"]): str(device["site_id"]) for device in device_rows
    }
    totals: dict[tuple[str, date], dict[str, int]] = {}
    for row in daily:
        site_id = site_of_device.get(row.device_id)
        if site_id is None:
            continue
        month_start = date(row.date_key.year, row.date_key.month, 1)
        bucket = totals.setdefault(
            (site_id, month_start), {"eligible": 0, "downtime": 0}
        )
        bucket["eligible"] += row.eligible_min
        bucket["downtime"] += row.downtime_min

    targets = {
        str(site["site_id"]): Decimal(str(site["sla_target_availability_pct"]))
        for site in site_rows
    }
    criticality = {
        str(site["site_id"]): str(site["criticality"]) for site in site_rows
    }
    tier_list = tuple(tiers)

    rows: list[SiteMonthMetrics] = []
    for site in site_rows:
        site_id = str(site["site_id"])
        for month_start in period.months:
            bucket = totals.get((site_id, month_start), {"eligible": 0, "downtime": 0})
            eligible = bucket["eligible"]
            downtime = bucket["downtime"]
            if eligible <= 0:
                availability = None
            else:
                availability = quantize_availability(
                    Decimal(eligible - downtime) * HUNDRED / Decimal(eligible)
                )
            target = targets[site_id]
            penalty_pct = quantize_pct(
                select_penalty_pct(availability, target, tier_list)
            )
            fee = contracts[criticality[site_id]].monthly_fee_eur
            penalty = quantize_pct(fee * penalty_pct / HUNDRED)
            rows.append(
                SiteMonthMetrics(
                    site_id=site_id,
                    month_start=month_start,
                    eligible_min=eligible,
                    downtime_min=downtime,
                    availability_pct=availability,
                    penalty_pct=penalty_pct,
                    penalty_eur=penalty,
                )
            )
    return rows
