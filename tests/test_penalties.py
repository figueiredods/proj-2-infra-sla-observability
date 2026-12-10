"""Testes das regras de penalidade e dos contratos (`Decimal`, HALF_UP)."""

from __future__ import annotations

from decimal import Decimal

import pytest

from gold.penalties import (
    load_contracts,
    load_penalty_tiers,
    penalty_eur,
    quantize_pct,
    select_penalty_pct,
)

TARGET = Decimal("99.5")


@pytest.fixture(scope="module")
def tiers():
    return load_penalty_tiers()


@pytest.fixture(scope="module")
def contracts():
    return load_contracts()


def test_penalty_boundaries(tiers) -> None:
    # Limites semiabertos: >= meta 0; [99, meta) 5; [98, 99) 10; < 98 25.
    assert select_penalty_pct(Decimal("99.5"), TARGET, tiers) == Decimal("0")
    assert select_penalty_pct(Decimal("99.500001"), TARGET, tiers) == Decimal("0")
    assert select_penalty_pct(Decimal("99.499999"), TARGET, tiers) == Decimal("5")
    assert select_penalty_pct(Decimal("99.0"), TARGET, tiers) == Decimal("5")
    assert select_penalty_pct(Decimal("98.999999"), TARGET, tiers) == Decimal("10")
    assert select_penalty_pct(Decimal("98.0"), TARGET, tiers) == Decimal("10")
    assert select_penalty_pct(Decimal("97.999999"), TARGET, tiers) == Decimal("25")


def test_no_eligible_minutes_means_no_penalty(tiers) -> None:
    assert select_penalty_pct(None, TARGET, tiers) == Decimal("0")


def test_contracts_map_criticality_to_feasible_fees(contracts) -> None:
    assert contracts["tier1"].monthly_fee_eur == Decimal("5000.00")
    assert contracts["tier2"].monthly_fee_eur == Decimal("3000.00")
    assert contracts["tier3"].monthly_fee_eur == Decimal("1500.00")
    assert set(contracts) == {"tier1", "tier2", "tier3"}


def test_penalty_eur_uses_half_up(tiers) -> None:
    fee = Decimal("5000.00")
    # 5% de 5000 = 250.00
    assert penalty_eur(Decimal("99.2"), TARGET, fee, tiers) == Decimal("250.00")
    # 10% de 3000 = 300.00
    assert penalty_eur(
        Decimal("98.5"), TARGET, Decimal("3000.00"), tiers
    ) == Decimal("300.00")
    # 25% de 1500 = 375.00
    assert penalty_eur(
        Decimal("97.0"), TARGET, Decimal("1500.00"), tiers
    ) == Decimal("375.00")


def test_quantize_pct_is_half_up() -> None:
    assert quantize_pct(Decimal("1.005")) == Decimal("1.01")
    assert quantize_pct(Decimal("1.004")) == Decimal("1.00")
