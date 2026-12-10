"""Testes da deduplicação sobre registos válidos (pós-quarentena)."""

from __future__ import annotations

from typing import Any

from pyspark.sql import DataFrame, SparkSession

from transform.dedup import CONFLICT_CODE, deduplicate_table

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


def _telemetry(spark: SparkSession, rows: list[dict[str, Any]]) -> DataFrame:
    """Frame de telemetria a partir de linhas de teste."""
    return _frame(spark, TELEMETRY_COLUMNS, rows)


def _incident(spark: SparkSession, rows: list[dict[str, Any]]) -> DataFrame:
    """Frame de incidentes a partir de linhas de teste."""
    return _frame(spark, INCIDENT_COLUMNS, rows)


def _telemetry_row(**overrides: Any) -> dict[str, Any]:
    """Linha de telemetria válida, com os campos indicados substituídos.

    Args:
        **overrides: Campos a alterar em relação à linha base.

    Returns:
        Dicionário com todas as colunas de telemetria.
    """
    base: dict[str, Any] = {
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
    return {**base, **overrides}


def _incident_row(**overrides: Any) -> dict[str, Any]:
    """Linha de incidente válida, com os campos indicados substituídos.

    Args:
        **overrides: Campos a alterar em relação à linha base.

    Returns:
        Dicionário com todas as colunas de incidente.
    """
    base: dict[str, Any] = {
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
    return {**base, **overrides}


def test_telemetry_keeps_latest_emitted_ts(spark: SparkSession) -> None:
    """Na mesma hora/equipamento fica a mensagem com `emitted_ts` mais recente."""
    frame = _telemetry(
        spark,
        [
            _telemetry_row(emitted_ts="2026-11-09 00:05:00", cpu_pct="10.000"),
            _telemetry_row(emitted_ts="2026-11-09 00:12:00", cpu_pct="42.000"),
        ],
    )
    result = deduplicate_table(frame, "fact_telemetry_hourly")

    rows = result.deduplicated.collect()
    assert len(rows) == 1
    assert rows[0]["emitted_ts"] == "2026-11-09 00:12:00"
    assert rows[0]["cpu_pct"] == "42.000"
    assert result.quarantine.count() == 0


def test_telemetry_tiebreak_is_deterministic(spark: SparkSession) -> None:
    """Com `emitted_ts` empatado, o hash escolhe sempre a mesma linha."""
    # Mesmo emitted_ts: o desempate por hash mantém exatamente uma linha.
    frame = _telemetry(
        spark,
        [
            _telemetry_row(telemetry_id="TEL-A", emitted_ts="2026-11-09 00:05:00"),
            _telemetry_row(telemetry_id="TEL-B", emitted_ts="2026-11-09 00:05:00"),
        ],
    )
    first = deduplicate_table(frame, "fact_telemetry_hourly").deduplicated.collect()
    second = deduplicate_table(frame, "fact_telemetry_hourly").deduplicated.collect()

    assert len(first) == 1
    assert first[0]["telemetry_id"] == second[0]["telemetry_id"]


def test_telemetry_without_event_ts_is_not_dropped(spark: SparkSession) -> None:
    """Linhas com chave incompleta passam intactas (nada desaparece em silêncio)."""
    # Chave incompleta: a deduplicação não pode agrupar nem eliminar estas linhas.
    frame = _telemetry(
        spark,
        [
            _telemetry_row(telemetry_id="TEL-NULL-A", event_ts=None),
            _telemetry_row(telemetry_id="TEL-NULL-B", event_ts=None),
            _telemetry_row(telemetry_id="TEL-NULL-C", event_ts=""),
            _telemetry_row(telemetry_id="TEL-OK", event_ts="2026-11-09 00:00:00"),
        ],
    )
    result = deduplicate_table(frame, "fact_telemetry_hourly")

    kept = {row["telemetry_id"] for row in result.deduplicated.collect()}
    assert kept == {"TEL-NULL-A", "TEL-NULL-B", "TEL-NULL-C", "TEL-OK"}
    assert result.deduplicated.count() == 4
    assert result.quarantine.count() == 0


def test_incident_exact_duplicates_are_collapsed(spark: SparkSession) -> None:
    """Três cópias idênticas de um incidente ficam reduzidas a uma."""
    frame = _incident(
        spark,
        [
            _incident_row(),
            _incident_row(),
            _incident_row(),
        ],
    )
    result = deduplicate_table(frame, "fact_incident")

    assert result.deduplicated.count() == 1
    assert result.quarantine.count() == 0
    assert result.deduplicated.collect()[0]["incident_id"] == "INC-00001"


def test_incident_conflict_goes_to_quarantine(spark: SparkSession) -> None:
    """Payloads divergentes do mesmo `incident_id` vão todos para quarentena."""
    frame = _incident(
        spark,
        [
            _incident_row(severity="sev2"),
            _incident_row(severity="sev1"),
        ],
    )
    result = deduplicate_table(frame, "fact_incident")

    assert result.deduplicated.count() == 0
    quarantine = result.quarantine.collect()
    assert len(quarantine) == 2
    for row in quarantine:
        assert row["reasons"] == [CONFLICT_CODE]
        assert row["incident_id"] == "INC-00001"
    # Colunas originais preservadas como string.
    dtypes = dict(result.quarantine.dtypes)
    assert all(dtypes[column] == "string" for column in INCIDENT_COLUMNS)
