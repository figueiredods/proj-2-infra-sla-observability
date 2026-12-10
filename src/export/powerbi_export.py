"""Datasets CSV para o Power BI Web, calculados a partir da Gold em Delta.

O Power BI Web (serviço) não alcança um SQL Server local sem gateway; estes
ficheiros são a alternativa por upload/OneDrive. As regras espelham as views
T-SQL (`sql/views/`) e não recalculam SLA: minutos, disponibilidade e
penalidades vêm da Gold; aqui só se agregam e se juntam dimensões.

Datasets:
    site_daily_coverage.csv       -> vw_sla_site_daily (indisponibilidade e cobertura)
    site_monthly_reliability.csv  -> vw_sla_site_monthly (MTTR/MTBF por site)
    contract_penalties.csv        -> vw_penalties (penalidade por contrato/mês)
    dim_site.csv, dim_date.csv    -> segmentações

Antes de escrever, valida as invariantes de negócio e aborta se falharem:
    - eligible_min + maintenance_min = 1440 por equipamento/dia;
    - downtime diário somado = downtime mensal (site/mês);
    - downtime diário somado = soma dos episódios de falha (por equipamento);
    - penalidade da Gold = faixa recalculada a partir de dim_penalty_tier.
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path
from typing import Any, Final, Mapping, Sequence

import pandas as pd

from gold.penalties import PenaltyTier, select_penalty_pct
from gold.periods import MINUTES_PER_DAY

ROOT: Final[Path] = Path(__file__).resolve().parents[2]
DEFAULT_GOLD_DIR: Final[Path] = ROOT / "data" / "gold"
DEFAULT_OUTPUT_DIR: Final[Path] = ROOT / "dashboard" / "powerbi"

REQUIRED_TABLES: Final[tuple[str, ...]] = (
    "dim_date",
    "dim_site",
    "dim_device",
    "dim_sla_contract",
    "dim_penalty_tier",
    "fact_outage_episode",
    "fact_sla_device_daily",
    "fact_sla_site_monthly",
)

TWO_PLACES: Final[Decimal] = Decimal("0.01")
SIX_PLACES: Final[Decimal] = Decimal("0.000001")


class InvariantError(ValueError):
    """Uma regra de negócio da Gold não se verifica; nada é exportado."""


def _dec(value: Any, quantum: Decimal) -> Decimal | None:
    """Converte para `Decimal` arredondado (HALF_UP), tratando `NaN` como nulo.

    O pandas representa nulos numéricos como `float('nan')`; sem este teste
    `Decimal('nan')` passaria a comparação e escreveria "NaN" no CSV.

    Args:
        value: Valor vindo do pandas.
        quantum: Casas decimais (`TWO_PLACES` ou `SIX_PLACES`).

    Returns:
        Valor arredondado, ou `None` se for nulo/NaN.
    """
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return None
    return Decimal(str(value)).quantize(quantum, rounding=ROUND_HALF_UP)


def _month_start(values: pd.Series) -> pd.Series:
    """Primeiro dia do mês de cada valor (datas ou timestamps).

    Args:
        values: Série de datas/timestamps.

    Returns:
        Série de `datetime.date` no dia 1 do mês.
    """
    stamps = pd.to_datetime(values)
    return stamps.dt.to_period("M").dt.to_timestamp().dt.date


def _device_site(tables: Mapping[str, pd.DataFrame]) -> pd.DataFrame:
    """Ponte equipamento -> site (para subir factos diários ao site).

    Args:
        tables: Tabelas Gold.

    Returns:
        DataFrame `device_id, site_id`.
    """
    return tables["dim_device"][["device_id", "site_id"]]


def _penalty_tiers(frame: pd.DataFrame) -> tuple[PenaltyTier, ...]:
    """Reconstrói as faixas a partir de `dim_penalty_tier` (Gold).

    Recalcular com as faixas *gravadas* (e não com o CSV de configuração)
    prova que a Gold é autoconsistente.

    Args:
        frame: Tabela `dim_penalty_tier` em pandas.

    Returns:
        Faixas como `PenaltyTier`.
    """

    def opt(value: Any) -> Decimal | None:
        """`Decimal` opcional: nulo/NaN -> `None` (= meta do site)."""
        if value is None or (isinstance(value, float) and pd.isna(value)):
            return None
        return Decimal(str(value))

    return tuple(
        PenaltyTier(
            tier_id=int(row.tier_id),
            min_pct=opt(row.min_pct),
            max_pct=opt(row.max_pct),
            penalty_pct=Decimal(str(row.penalty_pct)),
        )
        for row in frame.itertuples(index=False)
    )


def check_invariants(tables: Mapping[str, pd.DataFrame]) -> dict[str, Any]:
    """Valida as invariantes; devolve o resumo ou lança `InvariantError`.

    Args:
        tables: Tabelas Gold em pandas.

    Returns:
        Resumo das invariantes verificadas e totais de minutos (vai para o
        manifesto do export).

    Raises:
        InvariantError: Na primeira invariante que falhar.
    """
    daily = tables["fact_sla_device_daily"]
    episodes = tables["fact_outage_episode"]
    monthly = tables["fact_sla_site_monthly"]

    # 1) eligible + maintenance = 1440 em todas as linhas equipamento/dia.
    bad_days = daily[daily["eligible_min"] + daily["maintenance_min"] != MINUTES_PER_DAY]
    if not bad_days.empty:
        raise InvariantError(
            f"{len(bad_days)} equipamento/dia com eligible + maintenance != 1440."
        )

    # 2) Não pode haver mais minutos em falha do que minutos elegíveis.
    over = daily[daily["downtime_min"] > daily["eligible_min"]]
    if not over.empty:
        raise InvariantError(f"{len(over)} equipamento/dia com downtime > elegível.")

    # 3) Diário somado por site/mês = mensal. `outer` + `fillna(0)` apanha
    #    também meses que existem só de um dos lados.
    with_site = daily.merge(_device_site(tables), on="device_id", how="left")
    if with_site["site_id"].isna().any():
        raise InvariantError("Factos diários com equipamento sem site.")
    with_site["month_start"] = _month_start(with_site["date_key"])
    from_daily = (
        with_site.groupby(["site_id", "month_start"])[["eligible_min", "downtime_min"]]
        .sum()
        .reset_index()
    )
    monthly_keys = monthly.assign(month_start=_month_start(monthly["month_start"]))
    compared = from_daily.merge(
        monthly_keys[["site_id", "month_start", "eligible_min", "downtime_min"]],
        on=["site_id", "month_start"],
        how="outer",
        suffixes=("_daily", "_monthly"),
    ).fillna(0)
    diverging = compared[
        (compared["downtime_min_daily"] != compared["downtime_min_monthly"])
        | (compared["eligible_min_daily"] != compared["eligible_min_monthly"])
    ]
    if not diverging.empty:
        raise InvariantError(
            f"{len(diverging)} site/mês com minutos diários != mensais."
        )

    # 4) Downtime diário somado por equipamento = soma dos episódios.
    per_device_daily = daily.groupby("device_id")["downtime_min"].sum()
    per_device_episodes = episodes.groupby("device_id")["duration_min"].sum()
    joined = pd.concat(
        [per_device_daily.rename("daily"), per_device_episodes.rename("episodes")],
        axis=1,
    ).fillna(0)
    mismatch = joined[joined["daily"] != joined["episodes"]]
    if not mismatch.empty:
        raise InvariantError(
            f"{len(mismatch)} equipamentos com downtime diário != soma dos episódios."
        )

    return {
        "device_days": int(len(daily)),
        "eligible_plus_maintenance_1440": True,
        "downtime_daily_eq_monthly": True,
        "downtime_daily_eq_episodes": True,
        "total_downtime_min": int(daily["downtime_min"].sum()),
        "total_episode_min": int(episodes["duration_min"].sum()),
        "total_monthly_downtime_min": int(monthly["downtime_min"].sum()),
    }


def build_site_daily_coverage(tables: Mapping[str, pd.DataFrame]) -> pd.DataFrame:
    """Indisponibilidade e cobertura de medição por site/dia.

    Args:
        tables: Tabelas Gold em pandas.

    Returns:
        Dataset `site_daily_coverage` (espelho de `vw_sla_site_daily`).
    """
    daily = tables["fact_sla_device_daily"].merge(
        _device_site(tables), on="device_id", how="inner"
    )
    grouped = (
        daily.groupby(["site_id", "date_key"])
        .agg(
            device_days=("device_id", "count"),
            eligible_min=("eligible_min", "sum"),
            maintenance_min=("maintenance_min", "sum"),
            downtime_min=("downtime_min", "sum"),
            degraded_hours=("degraded_hours", "sum"),
            ok_hours=("ok_hours", "sum"),
        )
        .reset_index()
    )
    grouped["availability_pct"] = [
        None
        if eligible == 0
        else _dec(Decimal(eligible - downtime) * 100 / Decimal(eligible), SIX_PLACES)
        for eligible, downtime in zip(grouped["eligible_min"], grouped["downtime_min"])
    ]
    # Cobertura = horas com medição válida / horas possíveis (24 por equipamento).
    grouped["coverage_pct"] = [
        _dec(Decimal(ok) * 100 / Decimal(days * 24), SIX_PLACES)
        for ok, days in zip(grouped["ok_hours"], grouped["device_days"])
    ]
    sites = tables["dim_site"][["site_id", "site_name", "region", "criticality"]]
    result = grouped.merge(sites, on="site_id", how="inner")
    return result[
        [
            "site_id", "site_name", "region", "criticality", "date_key",
            "device_days", "eligible_min", "maintenance_min", "downtime_min",
            "availability_pct", "degraded_hours", "ok_hours", "coverage_pct",
        ]
    ].sort_values(["site_id", "date_key"], ignore_index=True)


def build_site_monthly_reliability(tables: Mapping[str, pd.DataFrame]) -> pd.DataFrame:
    """SLA mensal por site com MTTR e MTBF (mesmas regras de vw_sla_site_monthly).

    - MTTR = minutos de reparação / episódios reparados (sem censurados),
      atribuídos ao mês de fim.
    - MTBF = minutos disponíveis (elegível - downtime) / episódios iniciados
      no mês.

    Args:
        tables: Tabelas Gold em pandas.

    Returns:
        Dataset `site_monthly_reliability`.
    """
    episodes = tables["fact_outage_episode"].merge(
        _device_site(tables), on="device_id", how="inner"
    )
    repaired = episodes[~episodes["is_censored"].astype(bool)].copy()
    # Um fim exatamente à meia-noite do dia 1 pertence ao mês anterior.
    repaired["month_start"] = _month_start(
        pd.to_datetime(repaired["end_ts"]) - pd.Timedelta(seconds=1)
    )
    mttr = (
        repaired.groupby(["site_id", "month_start"])
        .agg(repaired_count=("duration_min", "count"), repair_min=("duration_min", "sum"))
        .reset_index()
    )
    started = episodes.assign(month_start=_month_start(episodes["start_ts"]))
    failures = (
        started.groupby(["site_id", "month_start"])
        .size()
        .rename("failure_count")
        .reset_index()
    )

    monthly = tables["fact_sla_site_monthly"].copy()
    monthly["month_start"] = _month_start(monthly["month_start"])
    dim_date = tables["dim_date"].copy()
    dim_date["month_start"] = _month_start(dim_date["date_key"])
    # Um mês é parcial se algum dos seus dias estiver marcado como parcial.
    partial = dim_date.groupby("month_start")["is_partial_month"].max().reset_index()

    result = (
        monthly.merge(tables["dim_site"][["site_id", "site_name", "criticality"]], on="site_id")
        .merge(tables["dim_sla_contract"][["site_id", "target_pct"]], on="site_id")
        .merge(partial, on="month_start", how="left")
        .merge(mttr, on=["site_id", "month_start"], how="left")
        .merge(failures, on=["site_id", "month_start"], how="left")
    )
    result["is_partial_month"] = result["is_partial_month"].fillna(1).astype(int)
    result["failure_count"] = result["failure_count"].fillna(0).astype(int)
    result["repaired_count"] = result["repaired_count"].fillna(0).astype(int)
    result["is_breach"] = [
        0 if avail is None or pd.isna(avail) else int(Decimal(str(avail)) < Decimal(str(target)))
        for avail, target in zip(result["availability_pct"], result["target_pct"])
    ]
    result["mttr_min"] = [
        None if count == 0 else _dec(Decimal(int(total)) / Decimal(int(count)), TWO_PLACES)
        for total, count in zip(result["repair_min"].fillna(0), result["repaired_count"])
    ]
    result["mtbf_min"] = [
        None
        if failures_n == 0
        else _dec(Decimal(int(eligible - downtime)) / Decimal(int(failures_n)), TWO_PLACES)
        for eligible, downtime, failures_n in zip(
            result["eligible_min"], result["downtime_min"], result["failure_count"]
        )
    ]
    return result[
        [
            "site_id", "site_name", "criticality", "month_start", "is_partial_month",
            "eligible_min", "downtime_min", "availability_pct", "target_pct",
            "is_breach", "failure_count", "repaired_count", "mttr_min", "mtbf_min",
        ]
    ].sort_values(["site_id", "month_start"], ignore_index=True)


def build_contract_penalties(
    tables: Mapping[str, pd.DataFrame], reliability: pd.DataFrame
) -> pd.DataFrame:
    """Penalidade por contrato/mês com a faixa recalculada e controlo de consistência.

    Args:
        tables: Tabelas Gold em pandas.
        reliability: Resultado de `build_site_monthly_reliability`.

    Returns:
        Dataset `contract_penalties`, com `is_penalty_consistent = 1` em
        todas as linhas.

    Raises:
        InvariantError: Se alguma penalidade da Gold divergir do recálculo.
    """
    tiers = _penalty_tiers(tables["dim_penalty_tier"])
    # Índice inverso % -> faixas, para obter o `tier_id` a partir da % escolhida.
    tier_by_pct = {}
    for tier in tiers:
        tier_by_pct.setdefault(tier.penalty_pct, []).append(tier.tier_id)

    monthly = tables["fact_sla_site_monthly"].copy()
    monthly["month_start"] = _month_start(monthly["month_start"])
    base = reliability[
        ["site_id", "site_name", "criticality", "month_start", "is_partial_month",
         "availability_pct", "target_pct", "is_breach"]
    ].merge(
        monthly[["site_id", "month_start", "penalty_pct", "penalty_eur"]],
        on=["site_id", "month_start"],
    ).merge(
        tables["dim_sla_contract"][["site_id", "monthly_fee_eur"]], on="site_id"
    )

    tier_ids: list[int | None] = []
    tier_pcts: list[Decimal] = []
    calc_eur: list[Decimal] = []
    consistent: list[int] = []
    for row in base.itertuples(index=False):
        availability = (
            None
            if row.availability_pct is None or pd.isna(row.availability_pct)
            else Decimal(str(row.availability_pct))
        )
        target = Decimal(str(row.target_pct))
        pct = select_penalty_pct(availability, target, tiers)
        candidates = tier_by_pct.get(pct, [])
        # Sem disponibilidade, ou % partilhada por várias faixas: não há faixa
        # única a mostrar, e o `tier_id` fica nulo em vez de adivinhado.
        tier_ids.append(
            None if availability is None or len(candidates) != 1 else candidates[0]
        )
        tier_pcts.append(_dec(pct, TWO_PLACES))
        fee = Decimal(str(row.monthly_fee_eur))
        calc_eur.append(_dec(fee * pct / 100, TWO_PLACES))
        consistent.append(
            int(
                _dec(row.penalty_pct, TWO_PLACES) == _dec(pct, TWO_PLACES)
                and _dec(row.penalty_eur, TWO_PLACES) == _dec(fee * pct / 100, TWO_PLACES)
            )
        )
    base["tier_id"] = pd.array(tier_ids, dtype="Int64")
    base["tier_penalty_pct"] = tier_pcts
    base["penalty_eur_calc"] = calc_eur
    base["is_penalty_consistent"] = consistent

    if not all(consistent):
        raise InvariantError(
            f"{consistent.count(0)} site/mês com penalidade da Gold != faixa recalculada."
        )
    return base[
        [
            "site_id", "site_name", "criticality", "month_start", "is_partial_month",
            "target_pct", "availability_pct", "is_breach", "monthly_fee_eur",
            "tier_id", "penalty_pct", "tier_penalty_pct", "penalty_eur",
            "penalty_eur_calc", "is_penalty_consistent",
        ]
    ].sort_values(["site_id", "month_start"], ignore_index=True)


def build_datasets(tables: Mapping[str, pd.DataFrame]) -> dict[str, pd.DataFrame]:
    """Constrói todos os datasets (funções puras sobre pandas).

    Args:
        tables: Tabelas Gold em pandas.

    Returns:
        Dataset por nome de ficheiro (sem extensão).

    Raises:
        KeyError: Se faltar alguma tabela de `REQUIRED_TABLES`.
        InvariantError: Se as penalidades forem inconsistentes.
    """
    missing = [table for table in REQUIRED_TABLES if table not in tables]
    if missing:
        raise KeyError(f"Tabelas Gold em falta: {missing}")
    reliability = build_site_monthly_reliability(tables)
    return {
        "site_daily_coverage": build_site_daily_coverage(tables),
        "site_monthly_reliability": reliability,
        "contract_penalties": build_contract_penalties(tables, reliability),
        "dim_site": tables["dim_site"].sort_values("site_id", ignore_index=True),
        "dim_date": tables["dim_date"].sort_values("date_key", ignore_index=True),
    }


def write_datasets(
    datasets: Mapping[str, pd.DataFrame],
    output_dir: str | Path,
    invariants: Mapping[str, Any],
) -> dict[str, Any]:
    """Grava CSV UTF-8 (separador vírgula, decimal ponto) e um manifesto.

    Args:
        datasets: Datasets por nome.
        output_dir: Pasta de destino (criada se não existir).
        invariants: Resumo de `check_invariants`.

    Returns:
        O manifesto gravado em `_export_manifest.json`.
    """
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)
    counts: dict[str, int] = {}
    for name, frame in datasets.items():
        frame.to_csv(out / f"{name}.csv", index=False, encoding="utf-8")
        counts[name] = int(len(frame))
    manifest = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "format": {"encoding": "utf-8", "separator": ",", "decimal": "."},
        "datasets": counts,
        "invariants": dict(invariants),
    }
    (out / "_export_manifest.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    return manifest


def read_gold_tables(spark: Any, gold_dir: str | Path) -> dict[str, pd.DataFrame]:
    """Lê as tabelas Gold (Delta) para pandas; volumes pequenos (<= 10^4 linhas).

    Args:
        spark: Sessão Spark ativa.
        gold_dir: Raiz da Gold.

    Returns:
        Tabelas em pandas por nome.

    Raises:
        FileNotFoundError: Se faltar alguma tabela.
    """
    base = Path(gold_dir)
    tables: dict[str, pd.DataFrame] = {}
    for table in REQUIRED_TABLES:
        path = base / table
        if not path.is_dir():
            raise FileNotFoundError(f"Tabela Gold não encontrada: {path}")
        tables[table] = spark.read.format("delta").load(str(path)).toPandas()
    return tables


def export_powerbi(
    gold_dir: str | Path = DEFAULT_GOLD_DIR,
    output_dir: str | Path = DEFAULT_OUTPUT_DIR,
    spark: Any | None = None,
) -> dict[str, Any]:
    """Lê a Gold, valida invariantes, constrói e grava os datasets.

    Args:
        gold_dir: Raiz da Gold.
        output_dir: Pasta dos CSV.
        spark: Sessão a usar; por omissão cria uma.

    Returns:
        Manifesto do export.

    Raises:
        InvariantError: Se alguma invariante falhar (nada é escrito).
    """
    if spark is None:
        from transform.spark_session import get_spark_session

        spark = get_spark_session(app_name="infra-sla-powerbi-export")
    tables = read_gold_tables(spark, gold_dir)
    invariants = check_invariants(tables)
    datasets = build_datasets(tables)
    return write_datasets(datasets, output_dir, invariants)


def main(argv: Sequence[str] | None = None) -> None:  # pragma: no cover - CLI
    """Ponto de entrada CLI (`make export-pbi`).

    Args:
        argv: Argumentos da linha de comandos; `None` usa `sys.argv`.
    """
    parser = argparse.ArgumentParser(description="Gold (Delta) -> CSV Power BI")
    parser.add_argument("--gold-dir", default=str(DEFAULT_GOLD_DIR))
    parser.add_argument("--output-dir", default=str(DEFAULT_OUTPUT_DIR))
    args = parser.parse_args(argv)
    print(json.dumps(export_powerbi(args.gold_dir, args.output_dir), indent=2))


if __name__ == "__main__":  # pragma: no cover
    main()
