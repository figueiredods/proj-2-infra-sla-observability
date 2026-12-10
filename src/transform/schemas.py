"""Schemas da camada Bronze (cabeçalhos) e tipos de destino da Silver.

A Bronze é um contrato de *formato* (nomes e ordem das colunas, tudo texto);
a Silver é um contrato de *tipos*. Separar os dois permite rejeitar valores
inválidos linha a linha (quarentena) em vez de falhar o ficheiro inteiro.
"""

from __future__ import annotations

from typing import Final

from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---------------------------------------------------------------------------
# Bronze: cabeçalhos esperados, pela ordem em que o gerador escreve o CSV.
# ---------------------------------------------------------------------------

BRONZE_HEADERS: Final[dict[str, tuple[str, ...]]] = {
    "dim_site": (
        "site_id",
        "site_name",
        "city",
        "region",
        "country",
        "site_type",
        "criticality",
        "latitude",
        "longitude",
        "sla_target_availability_pct",
    ),
    "dim_device": (
        "device_id",
        "site_id",
        "device_type",
        "vendor",
        "model",
        "firmware_version",
        "install_date",
        "is_critical",
    ),
    "fact_telemetry_hourly": (
        "telemetry_id",
        "device_id",
        "site_id",
        "event_ts",
        "emitted_ts",
        "cpu_pct",
        "mem_pct",
        "latency_ms",
        "packet_loss_pct",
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
        "root_cause_note",
    ),
}

# Colunas de linhagem adicionadas pelo reader (sempre no fim).
LINEAGE_COLUMNS: Final[tuple[str, ...]] = ("source_file", "batch_id", "ingest_ts")

# ---------------------------------------------------------------------------
# Silver: tipos de destino.
# `DecimalType` em vez de `DoubleType` para percentagens e coordenadas: somas
# e comparações de SLA têm de ser exatas (ex.: 99.50 não pode ser 99.4999...).
# ---------------------------------------------------------------------------

SILVER_SCHEMAS: Final[dict[str, StructType]] = {
    "dim_site": StructType(
        [
            StructField("site_id", StringType(), False),
            StructField("site_name", StringType(), True),
            StructField("city", StringType(), True),
            StructField("region", StringType(), True),
            StructField("country", StringType(), True),
            StructField("site_type", StringType(), True),
            StructField("criticality", StringType(), True),
            StructField("latitude", DecimalType(9, 6), True),
            StructField("longitude", DecimalType(9, 6), True),
            StructField("sla_target_availability_pct", DecimalType(5, 2), True),
        ]
    ),
    "dim_device": StructType(
        [
            StructField("device_id", StringType(), False),
            StructField("site_id", StringType(), False),
            StructField("device_type", StringType(), True),
            StructField("vendor", StringType(), True),
            StructField("model", StringType(), True),
            StructField("firmware_version", StringType(), True),
            StructField("install_date", DateType(), True),
            StructField("is_critical", BooleanType(), True),
        ]
    ),
    "fact_telemetry_hourly": StructType(
        [
            StructField("telemetry_id", StringType(), False),
            StructField("device_id", StringType(), False),
            StructField("site_id", StringType(), False),
            StructField("availability_state", StringType(), True),
            StructField("measurement_status", StringType(), True),
            StructField("event_ts", TimestampType(), True),
            StructField("emitted_ts", TimestampType(), True),
            StructField("cpu_pct", DecimalType(6, 3), True),
            StructField("mem_pct", DecimalType(6, 3), True),
            StructField("packet_loss_pct", DecimalType(6, 3), True),
            StructField("latency_ms", DecimalType(10, 3), True),
            StructField("is_sla_breach", BooleanType(), True),
        ]
    ),
    "fact_incident": StructType(
        [
            StructField("incident_id", StringType(), False),
            StructField("device_id", StringType(), False),
            StructField("site_id", StringType(), False),
            StructField("severity", StringType(), True),
            StructField("category", StringType(), True),
            StructField("availability_class", StringType(), True),
            StructField("root_cause_note", StringType(), True),
            StructField("start_ts", TimestampType(), True),
            StructField("end_ts", TimestampType(), True),
            StructField("duration_minutes", IntegerType(), True),
            StructField("sla_breached", BooleanType(), True),
        ]
    ),
}


def expected_header(table_name: str) -> tuple[str, ...]:
    """Devolve o cabeçalho Bronze esperado para uma tabela.

    Args:
        table_name: Nome da tabela Bronze.

    Returns:
        Tuplo com os nomes das colunas, pela ordem do CSV.

    Raises:
        ValueError: Se a tabela não fizer parte do contrato.
    """
    try:
        return BRONZE_HEADERS[table_name]
    except KeyError as exc:
        raise ValueError(f"Tabela Bronze desconhecida: {table_name}") from exc
