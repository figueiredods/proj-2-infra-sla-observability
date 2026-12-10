"""Dimensões da camada Gold, com schemas explícitos e chaves únicas.

Star Schema: as tabelas `dim_*` descrevem o contexto (onde, o quê, quando,
que contrato) e as `fact_*` guardam as medidas (minutos, euros) com chaves
para as dimensões. As views analíticas juntam factos e dimensões.

Os schemas são strings DDL explícitas: o Spark não infere tipos a partir de
objetos Python (que poderia transformar `Decimal` em `double`), e a tabela
Delta fica com os mesmos tipos que o DDL do SQL Server.
"""

from __future__ import annotations

from decimal import Decimal
from datetime import date
from typing import Iterable, Mapping

from pyspark.sql import DataFrame, SparkSession

from gold.availability import SiteMonthMetrics
from gold.penalties import ContractTerms, PenaltyTier
from gold.periods import Period

DIM_DATE_SCHEMA = "date_key date, year int, month int, is_partial_month int"
DIM_SITE_SCHEMA = (
    "site_id string, site_name string, city string, region string, "
    "criticality string"
)
DIM_DEVICE_SCHEMA = (
    "device_id string, site_id string, device_type string, vendor string, "
    "is_critical boolean"
)
DIM_CONTRACT_SCHEMA = (
    "site_id string, target_pct decimal(5,2), monthly_fee_eur decimal(12,2)"
)
DIM_PENALTY_TIER_SCHEMA = (
    "tier_id int, min_pct decimal(5,2), max_pct decimal(5,2), "
    "penalty_pct decimal(5,2)"
)

FACT_INCIDENT_SCHEMA = (
    "incident_id string, device_id string, site_id string, start_ts timestamp, "
    "end_ts timestamp, duration_min int, availability_class string, severity string"
)
FACT_EPISODE_SCHEMA = (
    "device_id string, start_ts timestamp, end_ts timestamp, "
    "duration_min int, is_censored boolean"
)
FACT_DEVICE_DAILY_SCHEMA = (
    "device_id string, date_key date, eligible_min int, downtime_min int, "
    "maintenance_min int, degraded_hours int, ok_hours int"
)
FACT_SITE_MONTHLY_SCHEMA = (
    "site_id string, month_start date, eligible_min int, downtime_min int, "
    "availability_pct decimal(9,6), penalty_pct decimal(5,2), "
    "penalty_eur decimal(12,2)"
)


def build_dim_date(spark: SparkSession, period: Period) -> DataFrame:
    """Dimensão calendário: um dia por linha, com a marca de mês parcial.

    Args:
        spark: Sessão Spark ativa.
        period: Janela do relatório.

    Returns:
        DataFrame com `DIM_DATE_SCHEMA`.
    """
    rows = [
        (
            day,
            day.year,
            day.month,
            int(period.is_partial_month(date(day.year, day.month, 1))),
        )
        for day in period.days
    ]
    return spark.createDataFrame(rows, schema=DIM_DATE_SCHEMA)


def build_dim_site(spark: SparkSession, sites: Iterable[Mapping]) -> DataFrame:
    """Dimensão de sites (atributos descritivos para filtros e segmentações).

    Args:
        spark: Sessão Spark ativa.
        sites: Linhas de `dim_site` (Silver).

    Returns:
        DataFrame com `DIM_SITE_SCHEMA`.
    """
    rows = [
        (
            str(site["site_id"]),
            site["site_name"],
            site["city"],
            site["region"],
            site["criticality"],
        )
        for site in sites
    ]
    return spark.createDataFrame(rows, schema=DIM_SITE_SCHEMA)


def build_dim_device(spark: SparkSession, devices: Iterable[Mapping]) -> DataFrame:
    """Dimensão de equipamentos, com a chave para o site.

    Args:
        spark: Sessão Spark ativa.
        devices: Linhas de `dim_device` (Silver).

    Returns:
        DataFrame com `DIM_DEVICE_SCHEMA`.
    """
    rows = [
        (
            str(device["device_id"]),
            str(device["site_id"]),
            device["device_type"],
            device["vendor"],
            bool(device["is_critical"]),
        )
        for device in devices
    ]
    return spark.createDataFrame(rows, schema=DIM_DEVICE_SCHEMA)


def build_dim_sla_contract(
    spark: SparkSession,
    sites: Iterable[Mapping],
    contracts: Mapping[str, ContractTerms],
) -> DataFrame:
    """Contrato SLA por site: meta de disponibilidade e mensalidade.

    Args:
        spark: Sessão Spark ativa.
        sites: Linhas de `dim_site` (Silver).
        contracts: Mensalidade por criticidade.

    Returns:
        DataFrame com `DIM_CONTRACT_SCHEMA`.

    Raises:
        KeyError: Se a criticidade de um site não tiver contrato.
    """
    rows = [
        (
            str(site["site_id"]),
            Decimal(str(site["sla_target_availability_pct"])),
            contracts[str(site["criticality"])].monthly_fee_eur,
        )
        for site in sites
    ]
    return spark.createDataFrame(rows, schema=DIM_CONTRACT_SCHEMA)


def build_dim_penalty_tier(
    spark: SparkSession, tiers: Iterable[PenaltyTier]
) -> DataFrame:
    """Faixas de penalidade, para as views T-SQL recalcularem a faixa.

    Args:
        spark: Sessão Spark ativa.
        tiers: Faixas configuradas.

    Returns:
        DataFrame com `DIM_PENALTY_TIER_SCHEMA`.
    """
    rows = [
        (tier.tier_id, tier.min_pct, tier.max_pct, tier.penalty_pct)
        for tier in tiers
    ]
    return spark.createDataFrame(rows, schema=DIM_PENALTY_TIER_SCHEMA)


def build_fact_incident(spark: SparkSession, incidents: Iterable[Mapping]) -> DataFrame:
    """Facto de incidentes brutos (antes da fusão em episódios).

    Args:
        spark: Sessão Spark ativa.
        incidents: Linhas de `fact_incident` (Silver).

    Returns:
        DataFrame com `FACT_INCIDENT_SCHEMA`.
    """
    rows = [
        (
            str(incident["incident_id"]),
            str(incident["device_id"]),
            str(incident["site_id"]),
            incident["start_ts"],
            incident["end_ts"],
            int(incident["duration_minutes"]),
            incident["availability_class"],
            incident["severity"],
        )
        for incident in incidents
    ]
    return spark.createDataFrame(rows, schema=FACT_INCIDENT_SCHEMA)


def build_fact_outage_episode(spark: SparkSession, episodes: Iterable) -> DataFrame:
    """Facto de episódios de falha consolidados (base de MTTR e MTBF).

    Args:
        spark: Sessão Spark ativa.
        episodes: `OutageEpisode` calculados.

    Returns:
        DataFrame com `FACT_EPISODE_SCHEMA`.
    """
    rows = [
        (
            episode.device_id,
            episode.start,
            episode.end,
            episode.duration_min,
            bool(episode.is_censored),
        )
        for episode in episodes
    ]
    return spark.createDataFrame(rows, schema=FACT_EPISODE_SCHEMA)


def build_fact_device_daily(spark: SparkSession, daily: Iterable) -> DataFrame:
    """Facto diário por equipamento (grão mais fino do SLA).

    Args:
        spark: Sessão Spark ativa.
        daily: `DeviceDayMetrics` calculadas.

    Returns:
        DataFrame com `FACT_DEVICE_DAILY_SCHEMA`.
    """
    rows = [
        (
            row.device_id,
            row.date_key,
            row.eligible_min,
            row.downtime_min,
            row.maintenance_min,
            row.degraded_hours,
            row.ok_hours,
        )
        for row in daily
    ]
    return spark.createDataFrame(rows, schema=FACT_DEVICE_DAILY_SCHEMA)


def build_fact_site_monthly(
    spark: SparkSession, monthly: Iterable[SiteMonthMetrics]
) -> DataFrame:
    """Facto mensal por site, com disponibilidade e penalidade.

    Args:
        spark: Sessão Spark ativa.
        monthly: `SiteMonthMetrics` calculadas.

    Returns:
        DataFrame com `FACT_SITE_MONTHLY_SCHEMA`.
    """
    rows = [
        (
            row.site_id,
            row.month_start,
            row.eligible_min,
            row.downtime_min,
            row.availability_pct,
            row.penalty_pct,
            row.penalty_eur,
        )
        for row in monthly
    ]
    return spark.createDataFrame(rows, schema=FACT_SITE_MONTHLY_SCHEMA)
