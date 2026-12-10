"""Testes da camada Bronze: reprodutibilidade, chaves, limites e coerência.

Executar com:
    pytest -q
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src" / "generator"))

import generate_data as gen  # noqa: E402

MANIFEST_KEYS = {
    "generator_version",
    "seed",
    "start_ts",
    "days",
    "rows",
    "base_rows",
    "dirty_data_counts",
    "total_injected_errors",
    "valid_missing_measurements",
}


@pytest.fixture(scope="module")
def generated() -> tuple[dict[str, pd.DataFrame], dict[str, Any]]:
    """Gera a massa de dados uma única vez para toda a suite."""
    return gen.generate_dataset(gen.GeneratorConfig())


@pytest.fixture(scope="module")
def dataset(generated: tuple[dict[str, pd.DataFrame], dict[str, Any]]) -> dict[str, pd.DataFrame]:
    """Tabelas Bronze geradas (com erros injetados)."""
    return generated[0]


@pytest.fixture(scope="module")
def manifest(generated: tuple[dict[str, pd.DataFrame], dict[str, Any]]) -> dict[str, Any]:
    """Manifesto da geração (seed, contagens e erros injetados)."""
    return generated[1]


def _numeric(series: pd.Series) -> pd.Series:
    """Converte para numérico, transformando tipos inválidos em NaN."""
    return pd.to_numeric(series, errors="coerce")


def _duplicate_extra_mask(telemetry: pd.DataFrame) -> pd.Series:
    """Marca as ocorrências extra de um `telemetry_id` duplicado."""
    ids = telemetry["telemetry_id"]
    return ids.notna() & ids.duplicated(keep="first")


def test_reproducibility(tmp_path: Path) -> None:
    """A mesma seed deve produzir exatamente os mesmos registos e valores."""
    first_data, first_manifest = gen.generate_dataset(gen.GeneratorConfig(seed=gen.SEED))
    second_data, second_manifest = gen.generate_dataset(gen.GeneratorConfig(seed=gen.SEED))

    assert set(first_data) == set(second_data)
    for name in first_data:
        pd.testing.assert_frame_equal(
            first_data[name], second_data[name], check_exact=True
        )
    assert first_manifest == second_manifest

    # Confirma também ao nível dos ficheiros escritos (bytes iguais).
    first_dir = tmp_path / "run_a"
    second_dir = tmp_path / "run_b"
    gen.write_bronze(first_data, first_dir, first_manifest)
    gen.write_bronze(second_data, second_dir, second_manifest)

    for path in sorted(first_dir.iterdir()):
        mirror = second_dir / path.name
        assert mirror.is_file(), f"ficheiro em falta na segunda execução: {path.name}"
        assert path.read_bytes() == mirror.read_bytes(), f"conteúdo divergente: {path.name}"

    written_manifest = json.loads((first_dir / "_manifest.json").read_text("utf-8"))
    assert written_manifest["seed"] == gen.SEED


def test_key_integrity(
    dataset: dict[str, pd.DataFrame], manifest: dict[str, Any]
) -> None:
    """Chaves válidas existem nas dimensões; órfãs batem com o manifesto."""
    sites = dataset["dim_site"]
    devices = dataset["dim_device"]
    telemetry = dataset["fact_telemetry_hourly"]
    incidents = dataset["fact_incident"]
    counts = manifest["dirty_data_counts"]

    site_ids = set(sites["site_id"])
    device_ids = set(devices["device_id"])

    assert len(site_ids) == gen.N_SITES
    assert len(device_ids) == gen.N_DEVICES
    assert sites["site_id"].is_unique and sites["site_id"].notna().all()
    assert devices["device_id"].is_unique and devices["device_id"].notna().all()

    # Telemetria: as chaves válidas apontam para as dimensões.
    telemetry_orphans = ~telemetry["device_id"].isin(device_ids) | ~telemetry[
        "site_id"
    ].isin(site_ids)
    assert int(telemetry_orphans.sum()) == counts["telemetry_orphan_key_rows"]

    clean_telemetry = telemetry[~telemetry_orphans]
    assert set(clean_telemetry["device_id"]) <= device_ids
    assert set(clean_telemetry["site_id"]) <= site_ids

    # O site do facto tem de coincidir com o site do equipamento.
    device_site = devices.set_index("device_id")["site_id"]
    mapped = clean_telemetry["device_id"].map(device_site)
    assert (mapped == clean_telemetry["site_id"]).all()

    # Incidentes: órfãos contabilizados; restantes coerentes.
    incident_orphans = ~incidents["device_id"].isin(device_ids) | ~incidents[
        "site_id"
    ].isin(site_ids)
    assert int(incident_orphans.sum()) == counts["incident_orphan_key_rows"]

    clean_incidents = incidents[~incident_orphans]
    incident_mapped = clean_incidents["device_id"].map(device_site)
    assert (incident_mapped == clean_incidents["site_id"]).all()


def test_ranges_and_coverage(
    dataset: dict[str, pd.DataFrame], manifest: dict[str, Any]
) -> None:
    """Métricas dentro dos limites e cobertura horária completa de 30 dias."""
    telemetry = dataset["fact_telemetry_hourly"]
    incidents = dataset["fact_incident"]
    counts = manifest["dirty_data_counts"]

    cpu = _numeric(telemetry["cpu_pct"])
    mem = _numeric(telemetry["mem_pct"])
    latency = _numeric(telemetry["latency_ms"])
    loss = _numeric(telemetry["packet_loss_pct"])

    # As linhas com valores fora do intervalo correspondem exatamente às
    # anomalias injetadas; depois de as remover, tudo tem de estar válido.
    out_of_range = (
        ~cpu.isna() & ~cpu.between(0.0, 100.0)
        | ~mem.isna() & ~mem.between(0.0, 100.0)
        | ~latency.isna() & (latency < 0)
        | ~loss.isna() & ~loss.between(0.0, 100.0)
    )
    assert int(out_of_range.sum()) == counts["telemetry_out_of_range_rows"]

    clean = ~out_of_range
    assert cpu[clean].dropna().between(0.0, 100.0).all()
    assert mem[clean].dropna().between(0.0, 100.0).all()
    assert latency[clean].dropna().ge(0).all()
    assert loss[clean].dropna().between(0.0, 100.0).all()

    # Estados válidos nas linhas limpas.
    assert set(telemetry.loc[clean, "availability_state"].dropna()) <= set(
        gen.TELEMETRY_STATES
    )

    # Tipos inválidos propositados: strings explícitas em campos numéricos.
    assert (telemetry["cpu_pct"] == "ERR").sum() == counts[
        "telemetry_invalid_type_rows"
    ] // 2
    assert (telemetry["latency_ms"] == "N/A").sum() == counts[
        "telemetry_invalid_type_rows"
    ] // 2
    string_cells = telemetry[["cpu_pct", "mem_pct", "latency_ms", "packet_loss_pct"]].apply(
        lambda column: column.apply(lambda value: isinstance(value, str))
    )
    assert int(string_cells.to_numpy().sum()) == counts["telemetry_invalid_type_rows"]
    numeric_latency = _numeric(telemetry["latency_ms"])
    assert numeric_latency[telemetry["latency_ms"] == "N/A"].isna().all()

    # `emitted_ts` existe e nunca antecede o instante da medição.
    assert "emitted_ts" in telemetry.columns
    valid_emission = telemetry["emitted_ts"].notna() & telemetry["event_ts"].notna()
    assert (telemetry.loc[valid_emission, "emitted_ts"] >= telemetry.loc[valid_emission, "event_ts"]).all()

    # Cobertura: cada equipamento tem exatamente uma medição por hora.
    original = telemetry[~_duplicate_extra_mask(telemetry)]
    expected_hours = pd.date_range(gen.START_TS, periods=gen.TELEMETRY_HOURS, freq="h")
    assert len(original) == gen.N_DEVICES * gen.TELEMETRY_HOURS

    per_device = original.groupby("device_id")["event_ts"].agg(["count", "min", "max"])
    assert (per_device["count"] == gen.TELEMETRY_HOURS).all()
    assert (per_device["min"] == expected_hours[0]).all()
    assert (per_device["max"] == expected_hours[-1]).all()
    assert original["event_ts"].min() == gen.START_TS
    assert original["event_ts"].max() - original["event_ts"].min() == pd.Timedelta(
        hours=gen.TELEMETRY_HOURS - 1
    )

    for _, group in original.groupby("device_id"):
        assert group["event_ts"].is_monotonic_increasing
        assert group["event_ts"].is_unique

    # Incidentes: janelas válidas e dentro do período coberto (ignorando os
    # registos com duração inválida injetada).
    window_end = gen.START_TS + pd.Timedelta(hours=gen.TELEMETRY_HOURS)
    duration = _numeric(incidents["duration_minutes"])
    valid_incidents = incidents[duration.notna() & incidents["incident_id"].notna()]
    assert (valid_incidents["end_ts"] > valid_incidents["start_ts"]).all()
    assert (_numeric(valid_incidents["duration_minutes"]) > 0).all()
    assert (valid_incidents["start_ts"] >= gen.START_TS).all()
    assert (valid_incidents["end_ts"] <= window_end).all()

    unique_incidents = valid_incidents.drop_duplicates("incident_id")
    assert unique_incidents["incident_id"].notna().all()
    assert len(unique_incidents) == (
        gen.GeneratorConfig().n_incidents
        - counts["incident_null_required_rows"]
        - counts["incident_invalid_type_rows"]
    )


def test_incident_telemetry_coherence(dataset: dict[str, pd.DataFrame]) -> None:
    """Estado `offline` e incidentes de indisponibilidade contam a mesma história."""
    telemetry = dataset["fact_telemetry_hourly"]
    incidents = dataset["fact_incident"]

    device_ids = set(dataset["dim_device"]["device_id"])
    offline = telemetry[
        (telemetry["availability_state"] == "offline")
        & telemetry["device_id"].isin(device_ids)
    ][["device_id", "event_ts"]]

    unplanned = incidents[
        (incidents["availability_class"] == "unplanned_outage")
        & incidents["device_id"].isin(device_ids)
        & incidents["incident_id"].notna()
    ][["incident_id", "device_id", "start_ts", "end_ts"]]

    assert not offline.empty
    assert not unplanned.empty

    # 1) Cada hora `offline` está dentro de uma janela de indisponibilidade.
    uncovered = 0
    for device_id, rows in offline.groupby("device_id"):
        windows = unplanned[unplanned["device_id"] == device_id]
        starts = windows["start_ts"].to_numpy()
        ends = windows["end_ts"].to_numpy()
        for timestamp in rows["event_ts"]:
            if not np.any((starts <= timestamp) & (timestamp < ends)):
                uncovered += 1
    assert uncovered == 0

    # 2) Cada incidente de indisponibilidade tem pelo menos uma hora `offline`.
    offline_by_device = {
        device_id: rows["event_ts"].to_numpy()
        for device_id, rows in offline.groupby("device_id")
    }
    for incident in unplanned.itertuples(index=False):
        hours = offline_by_device.get(incident.device_id, np.array([]))
        inside = (hours >= incident.start_ts) & (hours < incident.end_ts)
        assert inside.any(), f"incidente sem telemetria offline: {incident.incident_id}"


def test_manifest_metadata(
    dataset: dict[str, pd.DataFrame], manifest: dict[str, Any]
) -> None:
    """O manifesto reflete a seed real, as contagens e o total de erros."""
    assert MANIFEST_KEYS <= set(manifest)
    assert manifest["seed"] == gen.SEED
    assert manifest["generator_version"] == gen.GENERATOR_VERSION
    assert manifest["days"] == gen.TELEMETRY_DAYS
    assert manifest["start_ts"] == gen.START_TS.isoformat()

    for name, frame in dataset.items():
        assert manifest["rows"][name] == len(frame)

    counts = manifest["dirty_data_counts"]
    assert manifest["total_injected_errors"] == sum(counts.values()) == 424
    assert counts["telemetry_duplicate_rows"] == int(
        _duplicate_extra_mask(dataset["fact_telemetry_hourly"]).sum()
    )
    assert counts["telemetry_null_required_rows"] == int(
        dataset["fact_telemetry_hourly"]["telemetry_id"].isna().sum()
    )
    assert manifest["valid_missing_measurements"] == int(
        (dataset["fact_telemetry_hourly"]["measurement_status"] == "missing").sum()
    )
    assert "telemetry_missing_measurement_rows" not in counts

    # A seed configurada tem de ser propagada ao manifesto (não fixa em 42).
    custom_seed = 123
    _, custom_manifest = gen.generate_dataset(gen.GeneratorConfig(seed=custom_seed))
    assert custom_manifest["seed"] == custom_seed
    assert custom_manifest["dirty_data_counts"] == counts


def test_incident_dirty_records(
    dataset: dict[str, pd.DataFrame], manifest: dict[str, Any]
) -> None:
    """`fact_incident` contém duplicados e nulos propositados e contabilizados."""
    incidents = dataset["fact_incident"]
    counts = manifest["dirty_data_counts"]
    ids = incidents["incident_id"]

    duplicated = ids.notna() & ids.duplicated(keep="first")
    assert int(duplicated.sum()) == counts["incident_duplicate_rows"]
    duplicated_ids = ids[duplicated]
    occurrences = ids[ids.isin(duplicated_ids)].value_counts()
    assert len(occurrences) == int(duplicated.sum())
    assert occurrences.eq(2).all()

    # Cada duplicado é uma cópia exata da linha de origem.
    sources = incidents[ids.isin(duplicated_ids) & ~duplicated]
    merged = incidents[duplicated].merge(
        sources, on="incident_id", suffixes=("_dup", "_src")
    )
    for column in (
        "device_id",
        "site_id",
        "start_ts",
        "end_ts",
        "duration_minutes",
        "severity",
        "category",
        "availability_class",
        "sla_breached",
    ):
        assert (merged[f"{column}_dup"] == merged[f"{column}_src"]).all()

    # Nulos em chave primária e coluna obrigatória.
    nulls = ids.isna()
    assert int(nulls.sum()) == counts["incident_null_required_rows"]
    assert incidents.loc[nulls, "severity"].isna().all()


def test_anomaly_non_overlap(dataset: dict[str, pd.DataFrame]) -> None:
    """Medições `missing` não têm métricas, não são SLA e não são duplicadas."""
    telemetry = dataset["fact_telemetry_hourly"]
    missing = telemetry["measurement_status"] == "missing"
    assert missing.any()

    missing_rows = telemetry[missing]
    for column in ("cpu_pct", "mem_pct", "latency_ms", "packet_loss_pct"):
        assert _numeric(missing_rows[column]).isna().all(), f"{column} preenchido em missing"
    assert (missing_rows["availability_state"] == "unknown").all()
    assert not missing_rows["is_sla_breach"].any()

    # As linhas `missing` são únicas e nunca colidem com chaves órfãs.
    ids = missing_rows["telemetry_id"]
    assert ids.notna().all()
    assert ids.is_unique

    site_ids = set(dataset["dim_site"]["site_id"])
    device_ids = set(dataset["dim_device"]["device_id"])
    assert missing_rows["site_id"].isin(site_ids).all()
    assert missing_rows["device_id"].isin(device_ids).all()

    # Duplicados propositados: chave repetida, emissão posterior.
    duplicated = telemetry[_duplicate_extra_mask(telemetry)]
    assert not duplicated.empty
    sources = telemetry[
        telemetry["telemetry_id"].isin(duplicated["telemetry_id"])
        & ~_duplicate_extra_mask(telemetry)
    ]
    merged = duplicated.merge(
        sources[["telemetry_id", "emitted_ts"]],
        on="telemetry_id",
        suffixes=("_dup", "_src"),
    )
    assert (merged["emitted_ts_dup"] > merged["emitted_ts_src"]).all()
