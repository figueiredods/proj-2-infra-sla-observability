"""Contratos e penalidades de SLA calculados com `Decimal` (sem float).

Regras (sintéticas, documentadas no README):

- Meta por site: `sla_target_availability_pct` da dimensão.
- A comparação usa o valor não arredondado; a gravação arredonda a 6 casas
  (disponibilidade) e a 2 casas (percentagem e euros) com `ROUND_HALF_UP`.
- Faixas de penalidade vêm de `config/penalty_tiers.csv`; nos limites,
  `min_pct` nulo significa a meta do site e `max_pct` nulo também.
- Sem minutos elegíveis a disponibilidade é nula e não há penalidade.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Final, Iterable

ROOT: Final[Path] = Path(__file__).resolve().parents[2]
DEFAULT_CONTRACTS: Final[Path] = ROOT / "config" / "contracts.csv"
DEFAULT_PENALTY_TIERS: Final[Path] = ROOT / "config" / "penalty_tiers.csv"

PCT_QUANTUM: Final[Decimal] = Decimal("0.01")
AVAILABILITY_QUANTUM: Final[Decimal] = Decimal("0.000001")
ZERO: Final[Decimal] = Decimal("0")
HUNDRED: Final[Decimal] = Decimal("100")


@dataclass(frozen=True)
class PenaltyTier:
    """Faixa de disponibilidade com a penalidade associada."""

    tier_id: int
    min_pct: Decimal | None
    max_pct: Decimal | None
    penalty_pct: Decimal

    def lower_bound(self, target_pct: Decimal) -> Decimal:
        return target_pct if self.min_pct is None else self.min_pct

    def upper_bound(self, target_pct: Decimal) -> Decimal:
        return target_pct if self.max_pct is None else self.max_pct


@dataclass(frozen=True)
class ContractTerms:
    """Mensalidade fictícia associada à criticidade do site."""

    criticality: str
    monthly_fee_eur: Decimal


def _decimal(value: str | None) -> Decimal | None:
    if value is None:
        return None
    text = value.strip()
    if text == "":
        return None
    return Decimal(text)


def load_contracts(path: str | Path = DEFAULT_CONTRACTS) -> dict[str, ContractTerms]:
    """Lê a mensalidade por criticidade, validando duplicados."""
    contracts: dict[str, ContractTerms] = {}
    with Path(path).open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            criticality = (row["criticality"] or "").strip()
            if criticality in contracts:
                raise ValueError(f"Contrato duplicado para {criticality}")
            contracts[criticality] = ContractTerms(
                criticality=criticality,
                monthly_fee_eur=_decimal(row["monthly_fee_eur"]),
            )
    if not contracts:
        raise ValueError("Configuração de contratos vazia.")
    return contracts


def load_penalty_tiers(
    path: str | Path = DEFAULT_PENALTY_TIERS,
) -> tuple[PenaltyTier, ...]:
    """Lê as faixas de penalidade (4 faixas no contrato sintético)."""
    tiers: list[PenaltyTier] = []
    with Path(path).open(encoding="utf-8", newline="") as handle:
        for row in csv.DictReader(handle):
            tiers.append(
                PenaltyTier(
                    tier_id=int(row["tier_id"]),
                    min_pct=_decimal(row["min_pct"]),
                    max_pct=_decimal(row["max_pct"]),
                    penalty_pct=_decimal(row["penalty_pct"]),
                )
            )
    if not tiers:
        raise ValueError("Configuração de faixas de penalidade vazia.")
    if any(tier.penalty_pct is None for tier in tiers):
        raise ValueError("Faixa de penalidade sem percentagem.")
    return tuple(tiers)


def quantize_pct(value: Decimal) -> Decimal:
    """Arredonda percentagens a 2 casas, HALF_UP."""
    return value.quantize(PCT_QUANTUM, rounding=ROUND_HALF_UP)


def quantize_availability(value: Decimal) -> Decimal:
    """Arredonda a disponibilidade a 6 casas, HALF_UP."""
    return value.quantize(AVAILABILITY_QUANTUM, rounding=ROUND_HALF_UP)


def select_penalty_pct(
    availability_pct: Decimal | None,
    target_pct: Decimal,
    tiers: Iterable[PenaltyTier],
) -> Decimal:
    """Devolve a percentagem de penalidade aplicável, com limites semiabertos."""
    if availability_pct is None:
        return ZERO
    if availability_pct >= target_pct:
        return ZERO

    ordered = sorted(
        tiers,
        key=lambda tier: (
            tier.min_pct is None,
            tier.min_pct if tier.min_pct is not None else Decimal("-1"),
        ),
        reverse=True,
    )
    for tier in ordered:
        if tier.min_pct is None and tier.max_pct is None:
            # Faixa `>= meta`: já resolvida pelo retorno antecipado acima.
            continue
        lower = tier.lower_bound(target_pct)
        upper = tier.upper_bound(target_pct)
        if lower <= availability_pct < upper:
            return tier.penalty_pct
    raise ValueError(
        f"Sem faixa de penalidade para disponibilidade {availability_pct} "
        f"e meta {target_pct}."
    )


def penalty_eur(
    availability_pct: Decimal | None,
    target_pct: Decimal,
    monthly_fee_eur: Decimal,
    tiers: Iterable[PenaltyTier],
) -> Decimal:
    """Valor da penalidade em euros, HALF_UP a 2 casas."""
    pct = select_penalty_pct(availability_pct, target_pct, tiers)
    return quantize_pct(monthly_fee_eur * pct / HUNDRED)
