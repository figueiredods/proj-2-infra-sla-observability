"""Intervalos semiabertos, episódios de falha e métricas de disponibilidade.

As regras de negócio são intencionalmente explícitas:

- Só `unplanned_outage` é indisponibilidade; `degraded` é reportado à parte.
- Janelas sobrepostas **ou contíguas** do mesmo equipamento são unidas num
  único episódio.
- A manutenção é a união de `planned_maintenance` menos os minutos em falha.
- `eligible_min = 1440 - maintenance_min` por equipamento/dia.
- Um episódio que termina no fim do período é `is_censored` e fica fora do
  MTTR.

Porquê intervalos semiabertos `[start, end)`: dois incidentes 10:00-11:00 e
11:00-12:00 tocam-se sem se sobrepor, e cada minuto pertence a exatamente um
dia. Com intervalos fechados o minuto 11:00 seria contado duas vezes e a
soma diária deixaria de bater com a soma dos episódios.

Porquê Python puro (e não Spark) nesta parte: o volume Gold é pequeno
(~140 incidentes, 200 equipamentos x 30 dias) e a lógica de intervalos é
muito mais legível e testável como funções puras.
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
    """Intervalo semiaberto `[start, end)`.

    `order=True` permite ordenar por (`start`, `end`), base do algoritmo de
    fusão em `merge_intervals`.

    Attributes:
        start: Início (incluído).
        end: Fim (excluído).
    """

    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        """Rejeita intervalos vazios ou invertidos.

        Raises:
            ValueError: Se `end <= start`.
        """
        if self.end <= self.start:
            raise ValueError(f"Intervalo inválido: {self.start} -> {self.end}")

    @property
    def minutes(self) -> int:
        """Duração em minutos inteiros (arredondada ao minuto mais próximo)."""
        return int(round((self.end - self.start).total_seconds() / 60))


@dataclass(frozen=True)
class OutageEpisode:
    """Falha não planeada consolidada de um equipamento.

    Um episódio pode agregar vários incidentes sobrepostos ou contíguos: para
    o cliente é uma única interrupção, e é isso que conta para MTTR/MTBF.

    Attributes:
        device_id: Equipamento afetado.
        start: Início do episódio (já cortado ao período).
        end: Fim do episódio (já cortado ao período).
        duration_min: Minutos de indisponibilidade.
        is_censored: Verdadeiro se o fim real é desconhecido (termina no fim
            do período); excluído do MTTR para não o subestimar.
    """

    device_id: str
    start: datetime
    end: datetime
    duration_min: int
    is_censored: bool


@dataclass(frozen=True)
class DeviceDayMetrics:
    """Métricas de um equipamento num dia (grão de `fact_sla_device_daily`).

    Invariante: `eligible_min + maintenance_min = 1440`.

    Attributes:
        device_id: Equipamento.
        date_key: Dia UTC.
        eligible_min: Minutos sujeitos a SLA (1440 - manutenção).
        downtime_min: Minutos em falha não planeada.
        maintenance_min: Minutos em manutenção planeada (sem falha).
        degraded_hours: Horas de telemetria em estado `degraded`.
        ok_hours: Horas com medição válida (`measurement_status = ok`).
    """

    device_id: str
    date_key: date
    eligible_min: int
    downtime_min: int
    maintenance_min: int
    degraded_hours: int
    ok_hours: int

    @property
    def availability_pct(self) -> Decimal | None:
        """Disponibilidade diária `(elegível - downtime) / elegível * 100`.

        Returns:
            Percentagem com 6 casas, ou `None` se o dia foi todo manutenção
            (divisão por zero não tem significado de negócio).
        """
        if self.eligible_min <= 0:
            return None
        return quantize_availability(
            Decimal(self.eligible_min - self.downtime_min)
            * HUNDRED
            / Decimal(self.eligible_min)
        )


@dataclass(frozen=True)
class SiteMonthMetrics:
    """SLA mensal de um site (grão de `fact_sla_site_monthly`).

    Attributes:
        site_id: Site.
        month_start: Primeiro dia do mês.
        eligible_min: Soma dos minutos elegíveis dos equipamentos do site.
        downtime_min: Soma dos minutos em falha.
        availability_pct: Disponibilidade com 6 casas, ou `None`.
        penalty_pct: Percentagem da mensalidade a devolver.
        penalty_eur: Penalidade em euros (2 casas, HALF_UP).
    """

    site_id: str
    month_start: date
    eligible_min: int
    downtime_min: int
    availability_pct: Decimal | None
    penalty_pct: Decimal
    penalty_eur: Decimal


def merge_intervals(intervals: Iterable[Interval]) -> list[Interval]:
    """Une intervalos sobrepostos ou contíguos, por ordem cronológica.

    Algoritmo clássico de *interval merging* em O(n log n): ordena por início
    e percorre uma vez, estendendo o último intervalo enquanto houver toque.

    Exemplo: [10:00-11:00), [10:30-12:00), [12:00-13:00) -> [10:00-13:00).

    Args:
        intervals: Intervalos em qualquer ordem.

    Returns:
        Intervalos disjuntos e não contíguos, ordenados.
    """
    ordered = sorted(intervals)
    merged: list[Interval] = []
    for interval in ordered:
        # `>` (e não `>=`): se o novo começa exatamente onde o anterior acaba
        # (contíguo), une-se. Duas falhas encostadas são um só episódio.
        if not merged or interval.start > merged[-1].end:
            merged.append(interval)
        else:
            # `max` cobre o caso de um intervalo totalmente contido noutro.
            previous = merged[-1]
            merged[-1] = Interval(previous.start, max(previous.end, interval.end))
    return merged


def subtract_intervals(
    base: Iterable[Interval], cuts: Iterable[Interval]
) -> list[Interval]:
    """Remove de `base` os minutos cobertos por `cuts`.

    Usado para calcular a manutenção efetiva: minutos de manutenção em que o
    equipamento também estava em falha contam como downtime, não como
    manutenção (senão seriam descontados duas vezes do elegível).

    Args:
        base: Intervalos de partida (ex.: manutenções).
        cuts: Intervalos a retirar (ex.: falhas).

    Returns:
        Fragmentos de `base` fora de `cuts`, ordenados.
    """
    cut_list = merge_intervals(cuts)
    result: list[Interval] = []
    for interval in merge_intervals(base):
        segments = [interval]
        for cut in cut_list:
            next_segments: list[Interval] = []
            for segment in segments:
                # Sem sobreposição: o segmento passa intacto.
                if cut.end <= segment.start or cut.start >= segment.end:
                    next_segments.append(segment)
                    continue
                # Sobra à esquerda do corte.
                if cut.start > segment.start:
                    next_segments.append(Interval(segment.start, cut.start))
                # Sobra à direita do corte. Um corte no meio gera as duas.
                if cut.end < segment.end:
                    next_segments.append(Interval(cut.end, segment.end))
            segments = next_segments
        result.extend(segments)
    return sorted(result)


def overlap_minutes(interval: Interval, start: datetime, end: datetime) -> int:
    """Minutos de um intervalo dentro de `[start, end)`.

    É a "janela deslizante de 1440 minutos": para cada dia calcula-se a
    interseção de cada intervalo com `[00:00, 24:00)`. Um episódio de 22:00 a
    02:00 dá 120 min a cada dia, e a soma dos dias iguala a duração total.

    Args:
        interval: Intervalo a medir.
        start: Início da janela.
        end: Fim da janela (excluído).

    Returns:
        Minutos da interseção; 0 se não houver.
    """
    left = max(interval.start, start)
    right = min(interval.end, end)
    if right <= left:
        return 0
    return int(round((right - left).total_seconds() / 60))


def clip_intervals(intervals: Iterable[Interval], period: Period) -> list[Interval]:
    """Corta intervalos ao período, descartando os que ficam vazios.

    Args:
        intervals: Intervalos originais.
        period: Janela do relatório.

    Returns:
        Intervalos dentro do período.
    """
    result: list[Interval] = []
    for interval in intervals:
        clipped = period.clip(interval.start, interval.end)
        if clipped is not None:
            result.append(Interval(*clipped))
    return result


def _incident_intervals(
    incidents: Iterable[Mapping[str, Any]], availability_class: str
) -> dict[str, list[Interval]]:
    """Agrupa por equipamento as janelas dos incidentes de uma classe.

    Args:
        incidents: Linhas de `fact_incident` (Silver).
        availability_class: Classe a filtrar (falha ou manutenção).

    Returns:
        Intervalos por `device_id`, ainda por unir.
    """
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
    """Consolida as falhas por equipamento em episódios semiabertos.

    Args:
        incidents: Linhas de `fact_incident` (Silver).
        period: Janela do relatório.

    Returns:
        Episódios ordenados por (`device_id`, `start`).
    """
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
                    # Termina no limite do período: o fim real é desconhecido.
                    is_censored=interval.end >= period.end,
                )
            )
    return sorted(episodes, key=lambda episode: (episode.device_id, episode.start))


def build_maintenance_intervals(
    incidents: Iterable[Mapping[str, Any]], period: Period
) -> dict[str, list[Interval]]:
    """União de manutenções planeadas por equipamento, cortada ao período.

    Args:
        incidents: Linhas de `fact_incident` (Silver).
        period: Janela do relatório.

    Returns:
        Intervalos de manutenção unidos por `device_id`.
    """
    grouped = _incident_intervals(incidents, MAINTENANCE_CLASS)
    return {
        device_id: merge_intervals(clip_intervals(intervals, period))
        for device_id, intervals in grouped.items()
    }


def _group_by_device(episodes: Sequence[OutageEpisode]) -> dict[str, list[Interval]]:
    """Converte episódios em intervalos unidos por equipamento.

    Args:
        episodes: Episódios de falha.

    Returns:
        Intervalos de falha por `device_id`.
    """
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
    """Uma linha por equipamento/dia, com minutos elegíveis e indisponíveis.

    Gera linhas para todos os dias de todos os equipamentos, mesmo sem
    incidentes (grão denso): um dia sem falhas é 100 % disponível e tem de
    entrar no denominador do SLA.

    Args:
        devices: Linhas de `dim_device` (Silver).
        period: Janela do relatório.
        episodes: Episódios de falha.
        maintenance: Manutenções unidas por equipamento.
        telemetry_counts: Horas `ok`/`degraded` por (equipamento, dia).

    Returns:
        Métricas diárias por equipamento.

    Raises:
        ValueError: Se o downtime de um dia exceder os minutos elegíveis.
    """
    failures = _group_by_device(episodes)
    rows: list[DeviceDayMetrics] = []
    for device in devices:
        device_id = str(device["device_id"])
        device_failures = failures.get(device_id, [])
        device_maintenance = list(maintenance.get(device_id, []))
        # Falha tem prioridade sobre manutenção: retira-se a sobreposição da
        # manutenção, para que nenhum minuto conte nas duas colunas.
        effective_maintenance = subtract_intervals(
            device_maintenance, device_failures
        )
        for day in period.days:
            # Janela [00:00, 24:00) do dia: 1440 minutos.
            start, end = day_bounds(day)
            downtime = sum(
                overlap_minutes(interval, start, end) for interval in device_failures
            )
            maintenance_min = sum(
                overlap_minutes(interval, start, end)
                for interval in effective_maintenance
            )
            # Invariante por construção: eligible + maintenance = 1440.
            eligible = MINUTES_PER_DAY - maintenance_min
            # Possível só se falha e manutenção não fossem disjuntas: falha
            # alto em vez de gravar disponibilidade negativa.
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
    """Mês do fim; um fim exatamente à meia-noite do dia 1 conta no mês anterior.

    Num intervalo semiaberto, um fim a 2026-12-01 00:00 significa que o último
    minuto em falha foi 30/11 23:59. Recuar 1 microssegundo leva o instante
    para dentro do mês certo.

    Args:
        episode: Episódio de falha.
        period: Janela do relatório.

    Returns:
        Primeiro dia do mês de fim, ou `None` se o fim cair fora do período.
    """
    end = episode.end
    if end == period.end:
        end = end - timedelta(microseconds=1)
    elif end.time() == datetime.min.time() and end.day == 1:
        end = end - timedelta(microseconds=1)
    if not (period.start < episode.end <= period.end):
        return None
    return date(end.year, end.month, 1)


def site_month_key(episode: OutageEpisode, period: Period) -> date | None:
    """Mês a que um episódio reparado pertence para o MTTR.

    Args:
        episode: Episódio de falha.
        period: Janela do relatório.

    Returns:
        Primeiro dia do mês de fim, ou `None`.
    """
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
    """Soma minutos por site/mês e aplica a penalidade contratual.

    Os totais mensais são somas das linhas diárias (e não recalculados a
    partir dos incidentes): garante por construção que downtime diário =
    mensal. A disponibilidade é calculada sobre minutos agregados, não como
    média das percentagens diárias (que daria peso igual a dias diferentes).

    Args:
        sites: Linhas de `dim_site` (com meta e criticidade).
        devices: Linhas de `dim_device` (para mapear equipamento -> site).
        daily: Métricas diárias por equipamento.
        episodes: Episódios (mantido na assinatura para evoluções; não usado).
        contracts: Mensalidade por criticidade.
        tiers: Faixas de penalidade.
        period: Janela do relatório.

    Returns:
        Uma linha por site e mês do período (grão denso).

    Raises:
        KeyError: Se a criticidade de um site não tiver contrato.
        ValueError: Se nenhuma faixa cobrir a disponibilidade.
    """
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
            # A faixa é escolhida com a disponibilidade a 6 casas; só o
            # resultado em % e € é arredondado a 2 casas (Decimal, HALF_UP).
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
