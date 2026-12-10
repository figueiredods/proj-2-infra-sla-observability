"""Testes do motor de regras: uma verificação explícita por código."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from transform.rules import (
    DimensionReferences,
    build_references,
    split_table,
    validate_bronze_tables,
)

ROOT = Path(__file__).resolve().parents[1]
BRONZE_DIR = ROOT / "data" / "bronze"

REFERENCES = DimensionReferences(
    site_ids=("SITE-001", "SITE-002"),
    device_ids=("DEV-0001", "DEV-0002"),
    device_to_site={"DEV-0001": "SITE-001", "DEV-0002": "SITE-002"},
)

TELEMETRY_COLUMNS = (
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
)
TELEMETRY_DEFAULT: dict[str, Any] = {
    "telemetry_id": "TEL-0000001",
    "device_id": "DEV-0001",
    "site_id": "SITE-001",
    "event_ts": "2026-11-09 00:00:00",
    "emitted_ts": "2026-11-09 00:05:00",
    "cpu_pct": "10.000",
    "mem_pct": "20.000",
    "latency_ms": "5.000",
    "packet_loss_pct": "0.100",
    "availability_state": "online",
    "measurement_status": "ok",
    "is_sla_breach": "false",
}

INCIDENT_COLUMNS = (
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
)
INCIDENT_DEFAULT: dict[str, Any] = {
    "incident_id": "INC-00001",
    "device_id": "DEV-0001",
    "site_id": "SITE-001",
    "start_ts": "2026-11-09 00:00:00",
    "end_ts": "2026-11-09 02:00:00",
    "duration_minutes": "120",
    "severity": "sev2",
    "category": "power",
    "availability_class": "unplanned_outage",
    "sla_breached": "true",
    "root_cause_note": "synthetic",
}


def _frame(
    spark: SparkSession, columns: tuple[str, ...], rows: list[dict[str, Any]]
) -> DataFrame:
    """Cria um DataFrame só com colunas `string`, como na Bronze.

    Args:
        spark: Sessão Spark.
        columns: Colunas, pela ordem do contrato.
        rows: Linhas como dicionários; chaves em falta ficam nulas.

    Returns:
        DataFrame com todas as colunas em texto.
    """
    schema = ", ".join(f"`{column}` string" for column in columns)
    data = [tuple(row.get(column) for column in columns) for row in rows]
    return spark.createDataFrame(data, schema=schema)


def _telemetry(spark: SparkSession, **overrides: Any) -> DataFrame:
    """Uma linha de telemetria válida com os campos indicados alterados."""
    return _frame(spark, TELEMETRY_COLUMNS, [{**TELEMETRY_DEFAULT, **overrides}])


def _incident(spark: SparkSession, **overrides: Any) -> DataFrame:
    """Uma linha de incidente válida com os campos indicados alterados."""
    return _frame(spark, INCIDENT_COLUMNS, [{**INCIDENT_DEFAULT, **overrides}])


def _reasons(frame: DataFrame) -> list[list[str]]:
    """Códigos `reasons` de cada linha, ordenados para comparação estável."""
    return [sorted(row["reasons"]) for row in frame.collect()]


def _assert_single_code(frame: DataFrame, code: str, rows: int = 1) -> None:
    """Garante `rows` linhas rejeitadas, cada uma só com o código `code`."""
    collected = frame.collect()
    assert len(collected) == rows
    for row in collected:
        assert sorted(row["reasons"]) == [code]


def test_null_required(spark: SparkSession) -> None:
    """Chave primária vazia -> NULL_REQUIRED."""
    result = split_table(
        _telemetry(spark, telemetry_id=""), "fact_telemetry_hourly", REFERENCES
    )
    assert result.valid.count() == 0
    _assert_single_code(result.quarantine, "NULL_REQUIRED")


def test_schema_cast(spark: SparkSession) -> None:
    """Texto numa coluna numérica -> SCHEMA_CAST."""
    result = split_table(
        _telemetry(spark, cpu_pct="abc"), "fact_telemetry_hourly", REFERENCES
    )
    assert result.valid.count() == 0
    _assert_single_code(result.quarantine, "SCHEMA_CAST")


def test_out_of_range(spark: SparkSession) -> None:
    """CPU > 100 % e latência negativa -> OUT_OF_RANGE."""
    frame = _frame(
        spark,
        TELEMETRY_COLUMNS,
        [
            {**TELEMETRY_DEFAULT, "cpu_pct": "150.000"},
            {**TELEMETRY_DEFAULT, "latency_ms": "-1.000"},
        ],
    )
    result = split_table(frame, "fact_telemetry_hourly", REFERENCES)
    assert result.valid.count() == 0
    _assert_single_code(result.quarantine, "OUT_OF_RANGE", rows=2)


def test_orphan_key(spark: SparkSession) -> None:
    """Equipamento inexistente na dimensão -> ORPHAN_KEY."""
    result = split_table(
        _telemetry(spark, device_id="DEV-9999"), "fact_telemetry_hourly", REFERENCES
    )
    assert result.valid.count() == 0
    _assert_single_code(result.quarantine, "ORPHAN_KEY")


def test_site_mismatch(spark: SparkSession) -> None:
    """Equipamento reportado noutro site conhecido -> SITE_MISMATCH."""
    result = split_table(
        _telemetry(spark, site_id="SITE-002"), "fact_telemetry_hourly", REFERENCES
    )
    assert result.valid.count() == 0
    _assert_single_code(result.quarantine, "SITE_MISMATCH")


def test_bad_enum(spark: SparkSession) -> None:
    """Estado fora do domínio -> BAD_ENUM."""
    result = split_table(
        _telemetry(spark, availability_state="sleeping"),
        "fact_telemetry_hourly",
        REFERENCES,
    )
    assert result.valid.count() == 0
    _assert_single_code(result.quarantine, "BAD_ENUM")


def test_status_conflict(spark: SparkSession) -> None:
    """`missing` com métricas ou `ok` sem métricas -> STATUS_CONFLICT."""
    frame = _frame(
        spark,
        TELEMETRY_COLUMNS,
        [
            {**TELEMETRY_DEFAULT, "measurement_status": "missing"},
            {**TELEMETRY_DEFAULT, "measurement_status": "ok", "cpu_pct": None},
        ],
    )
    result = split_table(frame, "fact_telemetry_hourly", REFERENCES)
    assert result.valid.count() == 0
    _assert_single_code(result.quarantine, "STATUS_CONFLICT", rows=2)


def test_bad_window(spark: SparkSession) -> None:
    """Fim antes do início ou duração incoerente -> BAD_WINDOW."""
    frame = _frame(
        spark,
        INCIDENT_COLUMNS,
        [
            {**INCIDENT_DEFAULT, "start_ts": "2026-11-09 02:00:00"},
            {**INCIDENT_DEFAULT, "duration_minutes": "30"},
        ],
    )
    result = split_table(frame, "fact_incident", REFERENCES)
    assert result.valid.count() == 0
    _assert_single_code(result.quarantine, "BAD_WINDOW", rows=2)


def test_bad_timestamp(spark: SparkSession) -> None:
    """Mensagem emitida antes da medição -> BAD_TIMESTAMP."""
    result = split_table(
        _telemetry(spark, emitted_ts="2026-11-08 23:55:00"),
        "fact_telemetry_hourly",
        REFERENCES,
    )
    assert result.valid.count() == 0
    _assert_single_code(result.quarantine, "BAD_TIMESTAMP")


def test_reasons_aggregate_and_columns_preserved(spark: SparkSession) -> None:
    """Vários defeitos na mesma linha geram vários códigos; colunas mantêm-se texto."""
    result = split_table(
        _telemetry(
            spark,
            telemetry_id="",
            cpu_pct="150.000",
            availability_state="sleeping",
        ),
        "fact_telemetry_hourly",
        REFERENCES,
    )
    assert result.valid.count() == 0
    rows = result.quarantine.collect()
    assert len(rows) == 1
    assert sorted(rows[0]["reasons"]) == ["BAD_ENUM", "NULL_REQUIRED", "OUT_OF_RANGE"]
    assert rows[0]["device_id"] == "DEV-0001"
    dtypes = dict(result.quarantine.dtypes)
    assert all(dtypes[column] == "string" for column in TELEMETRY_COLUMNS)


def test_dimensions_are_validated_first(spark: SparkSession) -> None:
    """Factos que apontam para dimensões rejeitadas são rejeitados em cascata."""
    site_columns = (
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
    )
    device_columns = (
        "device_id",
        "site_id",
        "device_type",
        "vendor",
        "model",
        "firmware_version",
        "install_date",
        "is_critical",
    )
    sites = _frame(
        spark,
        site_columns,
        [
            {
                "site_id": "SITE-001",
                "site_name": "Porto",
                "city": "Porto",
                "region": "Norte",
                "country": "PT",
                "site_type": "core_datacenter",
                "criticality": "tier1",
                "latitude": "41.100000",
                "longitude": "-8.600000",
                "sla_target_availability_pct": "99.50",
            },
            {
                "site_id": None,
                "site_name": "Sem site",
                "city": "Porto",
                "region": "Norte",
                "country": "PT",
                "site_type": "edge_pop",
                "criticality": "tier2",
                "latitude": "41.000000",
                "longitude": "-8.000000",
                "sla_target_availability_pct": "99.50",
            },
        ],
    )
    devices = _frame(
        spark,
        device_columns,
        [
            {
                "device_id": "DEV-0001",
                "site_id": "SITE-001",
                "device_type": "router",
                "vendor": "Cisco",
                "model": "CISC-1",
                "firmware_version": "1.0.0",
                "install_date": "2020-01-01",
                "is_critical": "true",
            },
            {
                "device_id": "DEV-0002",
                "site_id": "SITE-999",
                "device_type": "switch",
                "vendor": "Cisco",
                "model": "CISC-2",
                "firmware_version": "1.0.0",
                "install_date": "2020-01-01",
                "is_critical": "false",
            },
        ],
    )
    telemetry = _telemetry(spark, device_id="DEV-0002", site_id="SITE-999")

    results = validate_bronze_tables(
        {
            "dim_site": sites,
            "dim_device": devices,
            "fact_telemetry_hourly": telemetry,
        }
    )

    assert results["dim_site"].quarantine.count() == 1
    assert results["dim_device"].quarantine.count() == 1
    fact_reasons = _reasons(results["fact_telemetry_hourly"].quarantine)
    assert len(fact_reasons) == 1
    # O site inválido não entra nas referências; o device recusado também não,
    # por isso a linha é órfã nas duas chaves.
    assert "ORPHAN_KEY" in fact_reasons[0]


def test_site_mismatch_requires_known_site(spark: SparkSession) -> None:
    """Site desconhecido é ORPHAN_KEY e não SITE_MISMATCH."""
    # Site inexistente é ORPHAN_KEY; só há SITE_MISMATCH se o site existir.
    result = split_table(
        _telemetry(spark, site_id="SITE-999"), "fact_telemetry_hourly", REFERENCES
    )
    reasons = _reasons(result.quarantine)
    assert len(reasons) == 1
    assert "ORPHAN_KEY" in reasons[0]
    assert "SITE_MISMATCH" not in reasons[0]


def test_empty_references_abort_the_job(spark: SparkSession) -> None:
    """Dimensões sem linhas válidas abortam em vez de desligar ORPHAN_KEY."""
    empty_sites = spark.createDataFrame([], schema="site_id string")
    empty_devices = spark.createDataFrame([], schema="device_id string, site_id string")

    with pytest.raises(ValueError, match="dim_site"):
        build_references(empty_sites, empty_devices)

    with pytest.raises(ValueError, match="dim_device"):
        build_references(_frame(spark, ("site_id",), [{"site_id": "SITE-001"}]), empty_devices)


@pytest.fixture(scope="module")
def bronze_available() -> None:
    """Salta o teste se a Bronze real (`make generate`) não existir."""
    if not (BRONZE_DIR / "fact_telemetry_hourly.csv").is_file():
        pytest.skip("Massa Bronze indisponível; corre `make generate` primeiro.")


def _count_by_reason(frame: DataFrame, code: str) -> int:
    """Número de linhas cujo array `reasons` contém `code`."""
    return frame.filter(F.array_contains(F.col("reasons"), code)).count()


def test_real_bronze_reason_counts(
    spark: SparkSession, bronze_available: None
) -> None:
    """Na Bronze seed 42 cada erro injetado é apanhado pela regra esperada."""
    results = validate_bronze_tables(
        {
            "dim_site": spark.read.option("header", True)
            .option("inferSchema", False)
            .csv(str(BRONZE_DIR / "dim_site.csv")),
            "dim_device": spark.read.option("header", True)
            .option("inferSchema", False)
            .csv(str(BRONZE_DIR / "dim_device.csv")),
            "fact_telemetry_hourly": spark.read.option("header", True)
            .option("inferSchema", False)
            .csv(str(BRONZE_DIR / "fact_telemetry_hourly.csv")),
            "fact_incident": spark.read.option("header", True)
            .option("inferSchema", False)
            .csv(str(BRONZE_DIR / "fact_incident.csv")),
        }
    )

    telemetry = results["fact_telemetry_hourly"].quarantine
    assert _count_by_reason(telemetry, "OUT_OF_RANGE") == 90
    assert _count_by_reason(telemetry, "ORPHAN_KEY") == 60
    assert _count_by_reason(telemetry, "NULL_REQUIRED") == 60
    assert _count_by_reason(telemetry, "SCHEMA_CAST") == 60

    incidents = results["fact_incident"].quarantine
    assert _count_by_reason(incidents, "ORPHAN_KEY") == 8
    assert _count_by_reason(incidents, "NULL_REQUIRED") == 8
    assert _count_by_reason(incidents, "SCHEMA_CAST") == 8


def test_incident_business_fields_are_required(spark: SparkSession) -> None:
    """Severidade, categoria e classe de disponibilidade são obrigatórias."""
    # Sem classe de disponibilidade não se calcula indisponibilidade; sem
    # severidade/categoria o incidente não é reportável.
    for column in ("severity", "category", "availability_class"):
        result = split_table(
            _incident(spark, **{column: None}), "fact_incident", REFERENCES
        )
        assert result.valid.count() == 0
        _assert_single_code(result.quarantine, "NULL_REQUIRED")


def test_site_sla_target_is_required_and_validated(spark: SparkSession) -> None:
    """A meta de SLA do site é obrigatória e tem de estar em [0, 100]."""
    site_columns = (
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
    )
    base = {
        "site_id": "SITE-001",
        "site_name": "Porto",
        "city": "Porto",
        "region": "Norte",
        "country": "PT",
        "site_type": "core_datacenter",
        "criticality": "tier1",
        "latitude": "41.100000",
        "longitude": "-8.600000",
        "sla_target_availability_pct": "99.50",
    }

    missing = split_table(
        _frame(spark, site_columns, [{**base, "sla_target_availability_pct": ""}]),
        "dim_site",
    )
    _assert_single_code(missing.quarantine, "NULL_REQUIRED")

    too_high = split_table(
        _frame(spark, site_columns, [{**base, "sla_target_availability_pct": "120"}]),
        "dim_site",
    )
    _assert_single_code(too_high.quarantine, "OUT_OF_RANGE")

    negative = split_table(
        _frame(spark, site_columns, [{**base, "sla_target_availability_pct": "-1"}]),
        "dim_site",
    )
    _assert_single_code(negative.quarantine, "OUT_OF_RANGE")
