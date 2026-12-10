"""Teste de integração ponta a ponta da camada Silver (Bronze seed 42)."""

from __future__ import annotations

from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession

from transform.schemas import SILVER_SCHEMAS
from transform.silver_job import run_silver_job

ROOT = Path(__file__).resolve().parents[1]
BRONZE_DIR = ROOT / "data" / "bronze"
MANIFEST = BRONZE_DIR / "_manifest.json"

EXPECTED = {
    "dim_site": {
        "bronze_rows": 20,
        "quarantine_rows": 0,
        "duplicates_removed": 0,
        "silver_rows": 20,
    },
    "dim_device": {
        "bronze_rows": 200,
        "quarantine_rows": 0,
        "duplicates_removed": 0,
        "silver_rows": 200,
    },
    "fact_telemetry_hourly": {
        "bronze_rows": 144_120,
        "quarantine_rows": 270,
        "duplicates_removed": 120,
        "silver_rows": 143_730,
    },
    "fact_incident": {
        "bronze_rows": 150,
        "quarantine_rows": 24,
        "duplicates_removed": 10,
        "silver_rows": 116,
    },
}


@pytest.fixture(scope="module")
def bronze_available() -> None:
    """Salta o módulo se a massa Bronze (`make generate`) não existir."""
    if not (BRONZE_DIR / "fact_telemetry_hourly.csv").is_file():
        pytest.skip("Massa Bronze indisponível; corre `make generate` primeiro.")


def _silver_counts(spark: SparkSession, silver_dir: Path) -> dict[str, int]:
    """Conta as linhas de cada tabela Silver gravada em Delta."""
    return {
        table: spark.read.format("delta")
        .load(str(silver_dir / table))
        .count()
        for table in EXPECTED
    }


def assert_silver_dtypes(spark: SparkSession, silver_dir: Path) -> None:
    """Confirma que cada tabela Silver respeita `SILVER_SCHEMAS`."""
    for table, schema in SILVER_SCHEMAS.items():
        dtypes = dict(
            spark.read.format("delta").load(str(silver_dir / table)).dtypes
        )
        for field in schema.fields:
            expected = field.dataType.simpleString()
            assert dtypes[field.name] == expected, (
                f"{table}.{field.name}: esperado {expected}, obtido "
                f"{dtypes[field.name]}"
            )
        # Nenhuma coluna não-texto pode ficar como string simples.
        non_text = {
            field.name
            for field in schema.fields
            if field.dataType.simpleString() != "string"
        }
        assert not {name for name in non_text if dtypes[name] == "string"}, (
            f"{table}: colunas não-texto gravadas como string: "
            f"{sorted(name for name in non_text if dtypes[name] == 'string')}"
        )


def test_silver_job_acceptance(
    spark: SparkSession, tmp_path: Path, bronze_available: None
) -> None:
    """Aceitação com seed 42: contagens, reconciliação, quarentena, tipos e run log."""
    silver_dir = tmp_path / "silver"
    summary = run_silver_job(
        bronze_dir=BRONZE_DIR,
        manifest_path=MANIFEST,
        silver_dir=silver_dir,
        spark=spark,
    )

    assert summary["tables"] == EXPECTED

    # Reconciliação: Bronze = Silver + Quarentena + Duplicados removidos.
    for table, counts in summary["tables"].items():
        assert counts["bronze_rows"] == (
            counts["silver_rows"]
            + counts["quarantine_rows"]
            + counts["duplicates_removed"]
        ), f"{table}: reconciliação falhou em {counts}"

    # Contagens relidas das tabelas Delta gravadas.
    assert _silver_counts(spark, silver_dir) == {
        table: expected["silver_rows"] for table, expected in EXPECTED.items()
    }

    # Quarentena Delta gravada com as contagens esperadas.
    for table, expected in EXPECTED.items():
        quarantine_count = (
            spark.read.format("delta")
            .load(str(silver_dir / "quarantine" / table))
            .count()
        )
        assert quarantine_count == expected["quarantine_rows"]

    # Tipos gravados: schema Silver aplicado, nada fica em texto por omissão.
    assert_silver_dtypes(spark, silver_dir)

    # Particionamento da telemetria por event_date.
    telemetry = spark.read.format("delta").load(
        str(silver_dir / "fact_telemetry_hourly")
    )
    assert "event_date" in telemetry.columns
    assert dict(telemetry.dtypes)["event_date"] == "date"

    # Run log presente com uma linha por tabela e estado de sucesso.
    run_log = spark.read.format("delta").load(str(silver_dir / "_dq_runs"))
    assert run_log.count() == len(EXPECTED)
    assert {row["table_name"] for row in run_log.select("table_name").collect()} == set(
        EXPECTED
    )
    assert {row["status"] for row in run_log.select("status").collect()} == {"success"}


def test_silver_job_is_idempotent(
    spark: SparkSession, tmp_path: Path, bronze_available: None
) -> None:
    """Dois runs dão as mesmas tabelas; o run log é append-only (2 runs)."""
    silver_dir = tmp_path / "silver"
    first = run_silver_job(
        bronze_dir=BRONZE_DIR,
        manifest_path=MANIFEST,
        silver_dir=silver_dir,
        spark=spark,
    )
    first_counts = _silver_counts(spark, silver_dir)

    second = run_silver_job(
        bronze_dir=BRONZE_DIR,
        manifest_path=MANIFEST,
        silver_dir=silver_dir,
        spark=spark,
    )
    second_counts = _silver_counts(spark, silver_dir)

    assert first["tables"] == second["tables"]
    assert first_counts == second_counts == {
        table: expected["silver_rows"] for table, expected in EXPECTED.items()
    }

    # O run log é append-only: dois runs deixam o histórico das 8 linhas.
    run_log = spark.read.format("delta").load(str(silver_dir / "_dq_runs"))
    assert run_log.count() == 2 * len(EXPECTED)
    run_ids = {row["run_id"] for row in run_log.select("run_id").collect()}
    assert len(run_ids) == 2


def _write_bronze(directory: Path) -> None:
    """Massa mínima com um conflito divergente em `dim_site`."""
    headers = {
        "dim_site": (
            "site_id,site_name,city,region,country,site_type,criticality,"
            "latitude,longitude,sla_target_availability_pct"
        ),
        "dim_device": (
            "device_id,site_id,device_type,vendor,model,firmware_version,"
            "install_date,is_critical"
        ),
        "fact_telemetry_hourly": (
            "telemetry_id,device_id,site_id,event_ts,emitted_ts,cpu_pct,"
            "mem_pct,latency_ms,packet_loss_pct,availability_state,"
            "measurement_status,is_sla_breach"
        ),
        "fact_incident": (
            "incident_id,device_id,site_id,start_ts,end_ts,duration_minutes,"
            "severity,category,availability_class,sla_breached,root_cause_note"
        ),
    }
    rows = {
        "dim_site": [
            "SITE-001,Porto A,Porto,Norte,PT,core_datacenter,tier1,"
            "41.100000,-8.600000,99.50",
            "SITE-002,Lisboa A,Lisboa,Sul,PT,edge_pop,tier2,"
            "38.700000,-9.100000,99.00",
            "SITE-002,Lisboa B,Lisboa,Sul,PT,edge_pop,tier2,"
            "38.800000,-9.100000,99.00",
        ],
        "dim_device": [
            "DEV-0001,SITE-001,router,Cisco,CISC-1,1.0.0,2020-01-01,true"
        ],
        "fact_telemetry_hourly": [
            "TEL-0000001,DEV-0001,SITE-001,2026-11-09 00:00:00,"
            "2026-11-09 00:05:00,10.000,20.000,5.000,0.100,online,ok,false"
        ],
        "fact_incident": [
            "INC-00001,DEV-0001,SITE-001,2026-11-09 00:00:00,"
            "2026-11-09 02:00:00,120,sev2,power,unplanned_outage,true,synthetic"
        ],
    }
    directory.mkdir(parents=True, exist_ok=True)
    for table, header in headers.items():
        body = "\n".join(rows[table])
        (directory / f"{table}.csv").write_text(
            f"{header}\n{body}\n", encoding="utf-8"
        )
    (directory / "_manifest.json").write_text(
        '{"batch_id": "reconciliation-test"}', encoding="utf-8"
    )


def test_reconciliation_with_dedup_conflicts(
    spark: SparkSession, tmp_path: Path
) -> None:
    """Duplicados divergentes vão para quarentena e não contam como removidos."""
    bronze_dir = tmp_path / "bronze"
    _write_bronze(bronze_dir)
    silver_dir = tmp_path / "silver"

    summary = run_silver_job(
        bronze_dir=bronze_dir,
        manifest_path=bronze_dir / "_manifest.json",
        silver_dir=silver_dir,
        spark=spark,
    )

    # As duas linhas de SITE-002 divergem e vão ambas para quarentena; não
    # podem contar outra vez como duplicados removidos.
    site = summary["tables"]["dim_site"]
    assert site == {
        "bronze_rows": 3,
        "quarantine_rows": 2,
        "duplicates_removed": 0,
        "silver_rows": 1,
    }

    for counts in summary["tables"].values():
        assert counts["bronze_rows"] == (
            counts["silver_rows"]
            + counts["quarantine_rows"]
            + counts["duplicates_removed"]
        ), counts

    run_log = spark.read.format("delta").load(str(silver_dir / "_dq_runs"))
    assert {row["status"] for row in run_log.select("status").collect()} == {"success"}


def test_identical_dimension_duplicates_are_counted(
    spark: SparkSession, tmp_path: Path
) -> None:
    """Cópias idênticas nas dimensões contam como duplicados removidos."""
    bronze_dir = tmp_path / "bronze"
    headers = {
        "dim_site": (
            "site_id,site_name,city,region,country,site_type,criticality,"
            "latitude,longitude,sla_target_availability_pct"
        ),
        "dim_device": (
            "device_id,site_id,device_type,vendor,model,firmware_version,"
            "install_date,is_critical"
        ),
        "fact_telemetry_hourly": (
            "telemetry_id,device_id,site_id,event_ts,emitted_ts,cpu_pct,"
            "mem_pct,latency_ms,packet_loss_pct,availability_state,"
            "measurement_status,is_sla_breach"
        ),
        "fact_incident": (
            "incident_id,device_id,site_id,start_ts,end_ts,duration_minutes,"
            "severity,category,availability_class,sla_breached,root_cause_note"
        ),
    }
    site = "SITE-001,Porto A,Porto,Norte,PT,core_datacenter,tier1,41.100000,-8.600000,99.50"
    other_site = "SITE-002,Lisboa A,Lisboa,Sul,PT,edge_pop,tier2,38.700000,-9.100000,99.00"
    device = "DEV-0001,SITE-001,router,Cisco,CISC-1,1.0.0,2020-01-01,true"
    rows = {
        "dim_site": [site, site, other_site],
        "dim_device": [device, device],
        "fact_telemetry_hourly": [
            "TEL-0000001,DEV-0001,SITE-001,2026-11-09 00:00:00,"
            "2026-11-09 00:05:00,10.000,20.000,5.000,0.100,online,ok,false"
        ],
        "fact_incident": [
            "INC-00001,DEV-0001,SITE-001,2026-11-09 00:00:00,"
            "2026-11-09 02:00:00,120,sev2,power,unplanned_outage,true,synthetic"
        ],
    }
    bronze_dir.mkdir(parents=True, exist_ok=True)
    for table, header in headers.items():
        body = "\n".join(rows[table])
        (bronze_dir / f"{table}.csv").write_text(
            f"{header}\n{body}\n", encoding="utf-8"
        )
    (bronze_dir / "_manifest.json").write_text(
        '{"batch_id": "dedup-dimension-test"}', encoding="utf-8"
    )

    silver_dir = tmp_path / "silver"
    summary = run_silver_job(
        bronze_dir=bronze_dir,
        manifest_path=bronze_dir / "_manifest.json",
        silver_dir=silver_dir,
        spark=spark,
    )

    assert summary["tables"]["dim_site"] == {
        "bronze_rows": 3,
        "quarantine_rows": 0,
        "duplicates_removed": 1,
        "silver_rows": 2,
    }
    assert summary["tables"]["dim_device"] == {
        "bronze_rows": 2,
        "quarantine_rows": 0,
        "duplicates_removed": 1,
        "silver_rows": 1,
    }
    for counts in summary["tables"].values():
        assert counts["bronze_rows"] == (
            counts["silver_rows"]
            + counts["quarantine_rows"]
            + counts["duplicates_removed"]
        ), counts


def test_failure_log_reuses_completed_rows(
    spark: SparkSession, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Uma falha não pode gravar tabelas concluídas como sucesso a zero."""
    import transform.silver_job as silver_job_module

    bronze_dir = tmp_path / "bronze"
    _write_bronze(bronze_dir)
    silver_dir = tmp_path / "silver"

    original = silver_job_module.write_silver_table
    calls = {"count": 0}

    def _flaky(table: str, frame: DataFrame, directory: Path) -> Path:
        """Substituto de `write_silver_table` que falha na segunda tabela."""
        calls["count"] += 1
        if calls["count"] == 2:
            raise RuntimeError("falha forçada no teste")
        return original(table, frame, directory)

    monkeypatch.setattr(silver_job_module, "write_silver_table", _flaky)

    with pytest.raises(RuntimeError, match="falha forçada"):
        run_silver_job(
            bronze_dir=bronze_dir,
            manifest_path=bronze_dir / "_manifest.json",
            silver_dir=silver_dir,
            spark=spark,
        )

    run_log = spark.read.format("delta").load(str(silver_dir / "_dq_runs"))
    rows = {row["table_name"]: row.asDict() for row in run_log.collect()}
    assert set(rows) == set(EXPECTED)

    # dim_site terminou antes da falha: mantém as contagens reais.
    assert rows["dim_site"]["status"] == "success"
    assert rows["dim_site"]["bronze_rows"] == 3
    assert rows["dim_site"]["silver_rows"] == 1
    # dim_device falhou a meio: é marcada `failed`, não `success` a zero.
    assert rows["dim_device"]["status"] == "failed"
    assert rows["dim_device"]["bronze_rows"] == 1
    assert rows["fact_telemetry_hourly"]["status"] == "failed"
    assert rows["fact_incident"]["status"] == "failed"
