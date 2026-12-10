"""Motor de regras de qualidade: separa Bronze em válidos e quarentena.

Cada linha é avaliada uma única vez por todas as regras aplicáveis à sua
tabela. As linhas rejeitadas vão para quarentena com a coluna `reasons`, um
array com todos os códigos de erro detetados. As colunas originais mantêm-se
como texto.

As dimensões devem ser validadas primeiro: apenas as linhas válidas de
`dim_site` e `dim_device` servem de referência para `ORPHAN_KEY` e
`SITE_MISMATCH` nos factos.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Final

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from transform.dedup import deduplicate_table

FACT_TABLES: Final[tuple[str, ...]] = (
    "fact_telemetry_hourly",
    "fact_incident",
)

REQUIRED_COLUMNS: Final[dict[str, tuple[str, ...]]] = {
    "dim_site": (
        "site_id",
        "sla_target_availability_pct",
    ),
    "dim_device": ("device_id", "site_id", "is_critical"),
    "fact_telemetry_hourly": (
        "telemetry_id",
        "device_id",
        "site_id",
        "event_ts",
        "emitted_ts",
        "availability_state",
        "measurement_status",
        "is_sla_breach",
    ),
    "fact_incident": (
        "incident_id",
        "device_id",
        "site_id",
        "start_ts",
        "end_ts",
        "duration_minutes",
        "severity",
        "category",
        "availability_class",
        "sla_breached",
    ),
}

# Coluna -> tipo de destino usado em `try_cast`.
CAST_COLUMNS: Final[dict[str, dict[str, str]]] = {
    "dim_site": {
        "latitude": "decimal(9,6)",
        "longitude": "decimal(9,6)",
        "sla_target_availability_pct": "decimal(5,2)",
    },
    "dim_device": {
        "install_date": "date",
        "is_critical": "boolean",
    },
    "fact_telemetry_hourly": {
        "event_ts": "timestamp",
        "emitted_ts": "timestamp",
        "cpu_pct": "decimal(6,3)",
        "mem_pct": "decimal(6,3)",
        "packet_loss_pct": "decimal(6,3)",
        "latency_ms": "decimal(10,3)",
        "is_sla_breach": "boolean",
    },
    "fact_incident": {
        "start_ts": "timestamp",
        "end_ts": "timestamp",
        "duration_minutes": "int",
        "sla_breached": "boolean",
    },
}

ENUM_DOMAINS: Final[dict[str, dict[str, tuple[str, ...]]]] = {
    "dim_site": {
        "site_type": ("core_datacenter", "regional_hub", "edge_pop", "customer_site"),
        "criticality": ("tier1", "tier2", "tier3"),
    },
    "dim_device": {
        "device_type": (
            "router",
            "switch",
            "firewall",
            "base_station",
            "olt",
            "server",
        ),
    },
    "fact_telemetry_hourly": {
        "availability_state": (
            "online",
            "degraded",
            "offline",
            "maintenance",
            "unknown",
        ),
        "measurement_status": ("ok", "missing"),
    },
    "fact_incident": {
        "severity": ("sev1", "sev2", "sev3", "sev4"),
        "category": (
            "power",
            "fibre_cut",
            "hardware_failure",
            "congestion",
            "configuration",
            "maintenance",
        ),
        "availability_class": (
            "unplanned_outage",
            "degraded",
            "planned_maintenance",
        ),
    },
}

TELEMETRY_METRICS: Final[tuple[str, ...]] = (
    "cpu_pct",
    "mem_pct",
    "latency_ms",
    "packet_loss_pct",
)


@dataclass(frozen=True)
class DimensionReferences:
    """Chaves válidas das dimensões, usadas para validar os factos."""

    site_ids: tuple[str, ...] = ()
    device_ids: tuple[str, ...] = ()
    device_to_site: dict[str, str] | None = None


@dataclass(frozen=True)
class QuarantineResult:
    """Resultado da separação: linhas válidas e linhas rejeitadas."""

    valid: DataFrame
    quarantine: DataFrame
    # Duplicados idênticos já removidos das dimensões; conta para a
    # reconciliação `Bronze = Silver + Quarentena + Duplicados`.
    duplicates_removed: int = 0


def _non_empty(column: str) -> Column:
    return F.col(column).isNotNull() & (F.trim(F.col(column)) != "")


def _try_cast(column: str, data_type: str) -> Column:
    """Conversão tolerante: devolve nulo em vez de falhar (modo ANSI)."""
    return F.expr(f"try_cast(`{column}` as {data_type})")


def _reason_array(checks: list[tuple[str, Column]]) -> Column:
    """Array de códigos detetados, sem nulos e por ordem de regra."""
    codes = [F.when(condition, F.lit(code)) for code, condition in checks]
    if not codes:
        return F.array().cast("array<string>")
    return F.filter(F.array(*codes), lambda value: value.isNotNull())


def _rule_conditions(
    table_name: str, references: DimensionReferences
) -> list[tuple[str, Column]]:
    checks: list[tuple[str, Column]] = []

    # a) NULL_REQUIRED
    null_condition = F.lit(False)
    for column in REQUIRED_COLUMNS.get(table_name, ()):
        null_condition = null_condition | ~_non_empty(column)
    checks.append(("NULL_REQUIRED", null_condition))

    # b) SCHEMA_CAST
    cast_condition = F.lit(False)
    for column, data_type in CAST_COLUMNS.get(table_name, {}).items():
        cast_condition = cast_condition | (_non_empty(column) & _try_cast(column, data_type).isNull())
    checks.append(("SCHEMA_CAST", cast_condition))

    # c) OUT_OF_RANGE
    if table_name == "fact_telemetry_hourly":
        out_of_range = F.lit(False)
        for column in ("cpu_pct", "mem_pct", "packet_loss_pct"):
            value = _try_cast(column, "decimal(10,3)")
            out_of_range = out_of_range | (
                value.isNotNull() & ((value < 0) | (value > 100))
            )
        latency = _try_cast("latency_ms", "decimal(10,3)")
        out_of_range = out_of_range | (latency.isNotNull() & (latency < 0))
        checks.append(("OUT_OF_RANGE", out_of_range))
    elif table_name == "dim_site":
        # A meta de disponibilidade é a base das penalidades: tem de existir e
        # estar no intervalo percentual válido.
        target = _try_cast("sla_target_availability_pct", "decimal(5,2)")
        out_of_range = target.isNotNull() & ((target < 0) | (target > 100))
        checks.append(("OUT_OF_RANGE", out_of_range))

    # d) ORPHAN_KEY
    orphan = F.lit(False)
    site_ids = references.site_ids
    device_ids = references.device_ids
    if table_name in FACT_TABLES:
        if site_ids:
            orphan = orphan | (_non_empty("site_id") & ~F.col("site_id").isin(list(site_ids)))
        if device_ids:
            orphan = orphan | (
                _non_empty("device_id") & ~F.col("device_id").isin(list(device_ids))
            )
    elif table_name == "dim_device" and site_ids:
        orphan = orphan | (_non_empty("site_id") & ~F.col("site_id").isin(list(site_ids)))
    checks.append(("ORPHAN_KEY", orphan))

    # e) SITE_MISMATCH
    if table_name in FACT_TABLES and references.device_to_site:
        mapping_args: list[Column] = []
        for device_id, site_id in references.device_to_site.items():
            mapping_args.extend([F.lit(device_id), F.lit(site_id)])
        expected_site = F.create_map(*mapping_args)[F.col("device_id")]
        # Só é mismatch se o site reportado existir na dimensão: um site
        # desconhecido é ORPHAN_KEY, não um equipamento no site errado.
        mismatch = (
            expected_site.isNotNull()
            & _non_empty("site_id")
            & F.col("site_id").isin(list(site_ids))
            & (expected_site != F.col("site_id"))
        )
        checks.append(("SITE_MISMATCH", mismatch))

    # f) BAD_ENUM
    enum_condition = F.lit(False)
    for column, domain in ENUM_DOMAINS.get(table_name, {}).items():
        enum_condition = enum_condition | (
            _non_empty(column) & ~F.col(column).isin(list(domain))
        )
    checks.append(("BAD_ENUM", enum_condition))

    # g) STATUS_CONFLICT
    if table_name == "fact_telemetry_hourly":
        any_metric_present = F.lit(False)
        any_metric_missing = F.lit(False)
        for column in TELEMETRY_METRICS:
            any_metric_present = any_metric_present | F.col(column).isNotNull()
            any_metric_missing = any_metric_missing | F.col(column).isNull()
        status = F.col("measurement_status")
        conflict = ((status == "missing") & any_metric_present) | (
            (status == "ok") & any_metric_missing
        )
        checks.append(("STATUS_CONFLICT", conflict))

    # h) BAD_WINDOW
    if table_name == "fact_incident":
        start = _try_cast("start_ts", "timestamp")
        end = _try_cast("end_ts", "timestamp")
        duration = _try_cast("duration_minutes", "int")
        window_minutes = (F.unix_timestamp(end) - F.unix_timestamp(start)) / 60
        bad_window = (
            start.isNotNull()
            & end.isNotNull()
            & (
                (end <= start)
                | (
                    duration.isNotNull()
                    & (F.abs(duration - window_minutes) > 0.5)
                )
            )
        )
        checks.append(("BAD_WINDOW", bad_window))

    # i) BAD_TIMESTAMP
    if table_name == "fact_telemetry_hourly":
        event_ts = _try_cast("event_ts", "timestamp")
        emitted_ts = _try_cast("emitted_ts", "timestamp")
        bad_timestamp = (
            event_ts.isNotNull()
            & emitted_ts.isNotNull()
            & (emitted_ts < event_ts)
        )
        checks.append(("BAD_TIMESTAMP", bad_timestamp))

    return checks


def split_table(
    frame: DataFrame,
    table_name: str,
    references: DimensionReferences | None = None,
) -> QuarantineResult:
    """Avalia todas as regras e separa linhas válidas de quarentena."""
    checks = _rule_conditions(table_name, references or DimensionReferences())
    reasons = _reason_array(checks)
    annotated = frame.withColumn("reasons", reasons)

    valid = annotated.filter(F.size("reasons") == 0).drop("reasons")
    quarantine = annotated.filter(F.size("reasons") > 0)
    return QuarantineResult(valid=valid, quarantine=quarantine)


def build_references(
    valid_sites: DataFrame, valid_devices: DataFrame
) -> DimensionReferences:
    """Constrói as referências a partir das dimensões já validadas."""
    site_rows = valid_sites.select("site_id").distinct().collect()
    site_ids = tuple(sorted(row["site_id"] for row in site_rows if row["site_id"]))

    device_rows = valid_devices.select("device_id", "site_id").distinct().collect()
    device_ids = tuple(
        sorted(row["device_id"] for row in device_rows if row["device_id"])
    )
    device_to_site = {
        row["device_id"]: row["site_id"]
        for row in device_rows
        if row["device_id"] and row["site_id"]
    }
    if not site_ids:
        raise ValueError(
            "Dimensão dim_site sem registos válidos: ORPHAN_KEY ficaria "
            "desativado; a execução foi abortada."
        )
    if not device_ids:
        raise ValueError(
            "Dimensão dim_device sem registos válidos: ORPHAN_KEY ficaria "
            "desativado; a execução foi abortada."
        )
    return DimensionReferences(
        site_ids=site_ids,
        device_ids=device_ids,
        device_to_site=device_to_site,
    )


def _dedup_dimension(result: QuarantineResult, table_name: str) -> QuarantineResult:
    """Deduplica uma dimensão válida antes de servir de referência aos factos.

    Conflitos divergentes (`DUPLICATE_CONFLICT`) juntam-se à quarentena da
    dimensão, para que a referência usada nos factos seja já única. As cópias
    exatamente idênticas são removidas aqui e a contagem é devolvida, para que
    o job não volte a deduplicar nem registe 0 duplicados.
    """
    before = result.valid.count()
    deduped = deduplicate_table(result.valid, table_name)
    conflict_rows = deduped.quarantine.count()
    silver_rows = deduped.deduplicated.count()
    removed = before - conflict_rows - silver_rows
    if removed < 0:
        raise ValueError(
            f"{table_name}: duplicados removidos negativos ({removed}); "
            "reconciliação impossível."
        )
    quarantine = result.quarantine.unionByName(deduped.quarantine)
    return QuarantineResult(
        valid=deduped.deduplicated,
        quarantine=quarantine,
        duplicates_removed=removed,
    )


def validate_bronze_tables(
    datasets: dict[str, DataFrame]
) -> dict[str, QuarantineResult]:
    """Valida dimensões primeiro e usa as válidas como referência dos factos."""
    results: dict[str, QuarantineResult] = {}

    site_result = _dedup_dimension(
        split_table(datasets["dim_site"], "dim_site"), "dim_site"
    )
    results["dim_site"] = site_result

    site_ids = tuple(
        sorted(
            row["site_id"]
            for row in site_result.valid.select("site_id").distinct().collect()
            if row["site_id"]
        )
    )
    device_result = _dedup_dimension(
        split_table(
            datasets["dim_device"],
            "dim_device",
            DimensionReferences(site_ids=site_ids),
        ),
        "dim_device",
    )
    results["dim_device"] = device_result

    # Referências vêm já deduplicadas; dimensões vazias abortam o job.
    references = build_references(site_result.valid, device_result.valid)
    for table_name in FACT_TABLES:
        if table_name in datasets:
            results[table_name] = split_table(
                datasets[table_name], table_name, references
            )
    return results
