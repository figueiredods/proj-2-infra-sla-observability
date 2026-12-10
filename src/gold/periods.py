"""Janela temporal do relatório, derivada do manifesto Bronze.

O período é semiaberto `[start, end)`, em UTC ingénuo (os timestamps do
gerador não transportam timezone). Os dias e os meses são sempre cortados por
essa janela, para que meses parciais não contem minutos fora do período.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Final

MINUTES_PER_DAY: Final[int] = 24 * 60


@dataclass(frozen=True)
class Period:
    """Intervalo semiaberto `[start, end)`.

    Attributes:
        start: Primeiro instante do relatório.
        end: Primeiro instante fora do relatório.
    """

    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        """Rejeita períodos vazios.

        Raises:
            ValueError: Se `end <= start`.
        """
        if self.end <= self.start:
            raise ValueError("Período inválido: fim tem de ser posterior ao início.")

    @property
    def days(self) -> list[date]:
        """Dias de calendário tocados pelo período, por ordem."""
        current = self.start.date()
        # `end` é exclusivo: 2026-12-09 00:00 não inclui o dia 9.
        last = (self.end - timedelta(microseconds=1)).date()
        result: list[date] = []
        while current <= last:
            result.append(current)
            current += timedelta(days=1)
        return result

    @property
    def months(self) -> list[date]:
        """Primeiro dia de cada mês tocado pelo período."""
        months: list[date] = []
        current = date(self.start.year, self.start.month, 1)
        last = date(self.end.year, self.end.month, 1)
        while current <= last:
            months.append(current)
            if current.month == 12:
                current = date(current.year + 1, 1, 1)
            else:
                current = date(current.year, current.month + 1, 1)
        return months

    def clip(self, start: datetime, end: datetime) -> tuple[datetime, datetime] | None:
        """Corta um intervalo ao período; devolve None se ficar vazio.

        Args:
            start: Início do intervalo.
            end: Fim do intervalo.

        Returns:
            `(início, fim)` dentro do período, ou `None` se não houver interseção.
        """
        clipped_start = max(start, self.start)
        clipped_end = min(end, self.end)
        if clipped_end <= clipped_start:
            return None
        return clipped_start, clipped_end

    def is_partial_month(self, month_start: date) -> bool:
        """Verdadeiro se o mês não está inteiro dentro do período.

        Os relatórios marcam meses parciais para que um SLA de 22 dias não seja
        comparado lado a lado com um mês completo sem aviso.

        Args:
            month_start: Primeiro dia do mês.

        Returns:
            `True` se o mês começa antes ou acaba depois do período.
        """
        month_end = _next_month(month_start)
        month_begin = datetime.combine(month_start, datetime.min.time())
        month_end_ts = datetime.combine(month_end, datetime.min.time())
        return month_begin < self.start or month_end_ts > self.end


def period_from_manifest(manifest: dict[str, Any]) -> Period:
    """Deriva o período de `start_ts` e `days` do manifesto.

    Args:
        manifest: Conteúdo do `_manifest.json` da Bronze.

    Returns:
        Período `[start_ts, start_ts + days)`.

    Raises:
        KeyError: Se faltar `start_ts` ou `days`.
        ValueError: Se `days <= 0` ou a data for inválida.
    """
    start = datetime.fromisoformat(str(manifest["start_ts"]))
    days = int(manifest["days"])
    if days <= 0:
        raise ValueError("Manifesto sem dias válidos.")
    return Period(start=start, end=start + timedelta(days=days))


def day_bounds(day: date) -> tuple[datetime, datetime]:
    """Limites semiabertos de um dia.

    Args:
        day: Dia de calendário.

    Returns:
        `(00:00 do dia, 00:00 do dia seguinte)`.
    """
    start = datetime.combine(day, datetime.min.time())
    return start, start + timedelta(days=1)


def _next_month(month_start: date) -> date:
    """Primeiro dia do mês seguinte (trata a passagem de dezembro para janeiro).

    Args:
        month_start: Primeiro dia de um mês.

    Returns:
        Primeiro dia do mês seguinte.
    """
    if month_start.month == 12:
        return date(month_start.year + 1, 1, 1)
    return date(month_start.year, month_start.month + 1, 1)


def month_bounds(month_start: date) -> tuple[datetime, datetime]:
    """Limites semiabertos do mês de calendário.

    Args:
        month_start: Primeiro dia do mês.

    Returns:
        `(00:00 do dia 1, 00:00 do dia 1 do mês seguinte)`.
    """
    return (
        datetime.combine(month_start, datetime.min.time()),
        datetime.combine(_next_month(month_start), datetime.min.time()),
    )
