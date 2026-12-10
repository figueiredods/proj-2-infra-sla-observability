"""Gerador de dados sintéticos de telemetria e incidentes (camada Bronze).

O objetivo é produzir uma massa de dados reprodutível que permita testar o
pipeline de SLA de ponta a ponta: dimensões de sites e equipamentos,
telemetria horária de 30 dias e incidentes com janelas de indisponibilidade.

A partir da versão 1.1 os incidentes são gerados **primeiro** e os estados de
telemetria (`offline`, `degraded`, `maintenance`) são derivados das suas
janelas temporais. Isto garante coerência entre `fact_incident` e
`fact_telemetry_hourly`.

Além disso, o gerador suporta a injeção controlada de erros (*dirty data*)
através de `inject_dirty_data`, com RNG próprio e contagens exatas registadas
no `_manifest.json`.

Uso:
    python3 src/generator/generate_data.py
    python3 src/generator/generate_data.py --output-dir data/bronze --seed 42
"""

from __future__ import annotations

import argparse
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

import numpy as np
import pandas as pd

# ---------------------------------------------------------------------------
# Parâmetros do gerador
# ---------------------------------------------------------------------------

GENERATOR_VERSION: Final[str] = "1.1.0"

SEED: Final[int] = 42
N_SITES: Final[int] = 20
N_DEVICES: Final[int] = 200
TELEMETRY_DAYS: Final[int] = 30
HOURS_PER_DAY: Final[int] = 24

# Janela temporal fixa: 30 dias completos, para que a reprodutibilidade não
# dependa da data em que o script é executado.
# Timestamps ingénuos em UTC (o ficheiro CSV não transporta a timezone).
START_TS: Final[pd.Timestamp] = pd.Timestamp("2026-11-09 00:00:00")
TELEMETRY_HOURS: Final[int] = TELEMETRY_DAYS * HOURS_PER_DAY

# Limites de SLA usados para marcar quebras na camada Bronze.
LATENCY_SLA_MS: Final[float] = 100.0
PACKET_LOSS_SLA_PCT: Final[float] = 2.0
AVAILABILITY_SLA_PCT: Final[float] = 99.5

# Proporção de medições em falta (estado `unknown`, sem quebra de SLA).
MISSING_RATE: Final[float] = 0.01

# Volume de erros propositados por categoria em `inject_dirty_data`.
DIRTY_DUPLICATE_TELEMETRY: Final[int] = 120
DIRTY_DUPLICATE_INCIDENTS: Final[int] = 10
DIRTY_OUT_OF_RANGE: Final[int] = 90
DIRTY_ORPHAN_TELEMETRY: Final[int] = 60
DIRTY_NULL_TELEMETRY: Final[int] = 60
DIRTY_INVALID_TYPE_TELEMETRY: Final[int] = 60
DIRTY_ORPHAN_INCIDENTS: Final[int] = 8
DIRTY_NULL_INCIDENTS: Final[int] = 8
DIRTY_INVALID_TYPE_INCIDENTS: Final[int] = 8

DEVICE_TYPES: Final[tuple[str, ...]] = (
    "router",
    "switch",
    "firewall",
    "base_station",
    "olt",
    "server",
)
SITE_TYPES: Final[tuple[str, ...]] = (
    "core_datacenter",
    "regional_hub",
    "edge_pop",
    "customer_site",
)
CRITICALITY: Final[tuple[str, ...]] = ("tier1", "tier2", "tier3")

# Estados possíveis na telemetria (inclui manutenção e medição em falta).
TELEMETRY_STATES: Final[tuple[str, ...]] = (
    "online",
    "degraded",
    "offline",
    "maintenance",
    "unknown",
)
# Estados que não contam como quebra de SLA.
SLA_NEUTRAL_STATES: Final[tuple[str, ...]] = ("maintenance", "unknown")

INCIDENT_TO_STATE: Final[dict[str, str]] = {
    "unplanned_outage": "offline",
    "degraded": "degraded",
    "planned_maintenance": "maintenance",
}
# Prioridade quando duas janelas de incidentes se sobrepõem no mesmo equipamento.
STATE_PRIORITY: Final[dict[str, int]] = {
    "online": 0,
    "maintenance": 1,
    "degraded": 2,
    "offline": 3,
}

SEVERITIES: Final[tuple[str, ...]] = ("sev1", "sev2", "sev3", "sev4")
INCIDENT_CATEGORIES: Final[tuple[str, ...]] = (
    "power",
    "fibre_cut",
    "hardware_failure",
    "congestion",
    "configuration",
    "maintenance",
)
AVAILABILITY_CLASSES: Final[tuple[str, ...]] = (
    "unplanned_outage",
    "degraded",
    "planned_maintenance",
)

PORTO = ("Porto", "Norte")
BRAGA = ("Braga", "Norte")
COIMBRA = ("Coimbra", "Centro")
LISBOA = ("Lisboa", "Lisboa")
SETUBAL = ("Setúbal", "Lisboa")
EVORA = ("Évora", "Alentejo")
FARO = ("Faro", "Algarve")
FUNCHAL = ("Funchal", "Madeira")

CITIES: Final[tuple[tuple[str, str], ...]] = (
    PORTO, BRAGA, COIMBRA, LISBOA, SETUBAL, EVORA, FARO, FUNCHAL,
)

VENDOR_MODELS: Final[dict[str, tuple[str, ...]]] = {
    "router": ("Cisco", "Juniper", "Nokia"),
    "switch": ("Cisco", "Arista", "Huawei"),
    "firewall": ("Fortinet", "Palo Alto", "Check Point"),
    "base_station": ("Ericsson", "Nokia", "Samsung"),
    "olt": ("Huawei", "ZTE", "Nokia"),
    "server": ("Dell", "HPE", "Supermicro"),
}


@dataclass(frozen=True)
class GeneratorConfig:
    """Configuração imutável de uma execução do gerador.

    Attributes:
        seed: Semente do RNG principal (mesma seed -> mesmos ficheiros).
        n_sites: Número de sites.
        n_devices: Número de equipamentos.
        days: Dias de telemetria.
        n_incidents: Incidentes a gerar antes da injeção de erros.
    """

    seed: int = SEED
    n_sites: int = N_SITES
    n_devices: int = N_DEVICES
    days: int = TELEMETRY_DAYS
    n_incidents: int = 140

    @property
    def n_hours(self) -> int:
        """Número de horas de telemetria por equipamento (`days * 24`)."""
        return self.days * HOURS_PER_DAY


# ---------------------------------------------------------------------------
# Dimensões
# ---------------------------------------------------------------------------


def generate_sites(rng: np.random.Generator, n_sites: int = N_SITES) -> pd.DataFrame:
    """Gera a dimensão de sites (localizações geridas).

    Args:
        rng: Gerador NumPy partilhado (a ordem das chamadas define o resultado).
        n_sites: Número de sites.

    Returns:
        DataFrame `dim_site` com meta de SLA de 99,5 %.
    """
    rows: list[dict[str, object]] = []
    for i in range(n_sites):
        city, region = CITIES[i % len(CITIES)]
        site_type = SITE_TYPES[int(rng.integers(0, len(SITE_TYPES)))]
        criticality = CRITICALITY[int(rng.integers(0, len(CRITICALITY)))]
        rows.append(
            {
                "site_id": f"SITE-{i + 1:03d}",
                "site_name": f"{city} {site_type.replace('_', ' ').title()} {i + 1:02d}",
                "city": city,
                "region": region,
                "country": "PT",
                "site_type": site_type,
                "criticality": criticality,
                "latitude": round(float(rng.uniform(36.9, 42.1)), 6),
                "longitude": round(float(rng.uniform(-9.5, -6.2)), 6),
                "sla_target_availability_pct": AVAILABILITY_SLA_PCT,
            }
        )
    return pd.DataFrame(rows)


def generate_devices(
    rng: np.random.Generator, sites: pd.DataFrame, n_devices: int = N_DEVICES
) -> pd.DataFrame:
    """Gera a dimensão de equipamentos de rede/infraestrutura.

    Args:
        rng: Gerador NumPy partilhado.
        sites: Dimensão de sites já gerada.
        n_devices: Número de equipamentos.

    Returns:
        DataFrame `dim_device`.
    """
    site_ids = sites["site_id"].to_numpy()
    rows: list[dict[str, object]] = []
    for i in range(n_devices):
        # Distribuição round-robin garante que todos os sites têm equipamentos.
        site_id = str(site_ids[i % len(site_ids)])
        device_type = DEVICE_TYPES[int(rng.integers(0, len(DEVICE_TYPES)))]
        vendor = VENDOR_MODELS[device_type][int(rng.integers(0, 3))]
        install = pd.Timestamp("2018-01-01") + pd.Timedelta(
            days=int(rng.integers(0, 8 * 365))
        )
        rows.append(
            {
                "device_id": f"DEV-{i + 1:04d}",
                "site_id": site_id,
                "device_type": device_type,
                "vendor": vendor,
                "model": f"{vendor[:4].upper()}-{int(rng.integers(1000, 9999))}",
                "firmware_version": f"{int(rng.integers(1, 9))}.{int(rng.integers(0, 20))}.{int(rng.integers(0, 9))}",
                "install_date": install.date().isoformat(),
                "is_critical": bool(rng.random() < 0.35),
            }
        )
    return pd.DataFrame(rows)


# ---------------------------------------------------------------------------
# Factos: incidentes primeiro, telemetria derivada
# ---------------------------------------------------------------------------


def generate_incidents(
    rng: np.random.Generator,
    devices: pd.DataFrame,
    config: GeneratorConfig,
) -> pd.DataFrame:
    """Gera incidentes sintéticos com janelas alinhadas à hora.

    As janelas começam numa hora exata e duram um número inteiro de horas, o
    que permite derivar a telemetria horária sem ambiguidade. Se uma janela
    ultrapassar o fim do período, é cortada nesse limite.

    Args:
        rng: Gerador NumPy partilhado.
        devices: Dimensão de equipamentos.
        config: Parâmetros da execução.

    Returns:
        DataFrame `fact_incident`, ordenado por início e id.
    """
    n = config.n_incidents
    window_end = START_TS + pd.Timedelta(hours=config.n_hours)

    device_idx = rng.integers(0, len(devices), n)
    classes = rng.choice(AVAILABILITY_CLASSES, size=n, p=(0.55, 0.30, 0.15))
    severities = rng.choice(SEVERITIES, size=n, p=(0.10, 0.30, 0.40, 0.20))
    categories = rng.choice(INCIDENT_CATEGORIES, size=n)

    # Início em qualquer hora da janela; duração entre 1 e 8 horas.
    start_offsets = rng.integers(0, config.n_hours, n)
    duration_hours = rng.integers(1, 9, n)

    rows: list[dict[str, object]] = []
    for i in range(n):
        device = devices.iloc[int(device_idx[i])]
        start = START_TS + pd.Timedelta(hours=int(start_offsets[i]))
        end = start + pd.Timedelta(hours=int(duration_hours[i]))
        if end > window_end:
            end = window_end
        duration_minutes = int((end - start).total_seconds() // 60)
        rows.append(
            {
                "incident_id": f"INC-{i + 1:05d}",
                "device_id": device["device_id"],
                "site_id": device["site_id"],
                "start_ts": start,
                "end_ts": end,
                "duration_minutes": duration_minutes,
                "severity": str(severities[i]),
                "category": str(categories[i]),
                "availability_class": str(classes[i]),
                "sla_breached": bool(classes[i] == "unplanned_outage"),
                "root_cause_note": "synthetic_portfolio_data",
            }
        )
    incidents = pd.DataFrame(rows)
    return incidents.sort_values(["start_ts", "incident_id"]).reset_index(drop=True)


def _build_state_map(
    incidents: pd.DataFrame, config: GeneratorConfig
) -> dict[tuple[str, int], str]:
    """Mapeia (device_id, offset_horas) para o estado derivado do incidente.

    Args:
        incidents: Incidentes gerados.
        config: Parâmetros da execução.

    Returns:
        Estado por `(device_id, hora desde START_TS)`; horas ausentes são
        `online`.
    """
    state_map: dict[tuple[str, int], str] = {}
    for incident in incidents.itertuples(index=False):
        state = INCIDENT_TO_STATE.get(str(incident.availability_class))
        if state is None:
            continue
        start_offset = int(
            (incident.start_ts - START_TS) / pd.Timedelta(hours=1)
        )
        end_offset = int((incident.end_ts - START_TS) / pd.Timedelta(hours=1))
        end_offset = min(end_offset, config.n_hours)
        for offset in range(start_offset, end_offset):
            key = (str(incident.device_id), offset)
            current = state_map.get(key, "online")
            # Incidentes sobrepostos: fica o estado mais grave
            # (offline > degraded > maintenance > online).
            if STATE_PRIORITY[state] > STATE_PRIORITY[current]:
                state_map[key] = state
    return state_map


def generate_telemetry(
    rng: np.random.Generator,
    devices: pd.DataFrame,
    incidents: pd.DataFrame,
    config: GeneratorConfig,
) -> pd.DataFrame:
    """Gera telemetria horária e deriva o estado das janelas de incidentes.

    Regras principais:
    - `offline`, `degraded` e `maintenance` derivam de `fact_incident`.
    - Medições em falta ficam com estado `unknown`, métricas nulas e
      `is_sla_breach=False` (uma ausência não é automaticamente uma quebra).
    - `emitted_ts` registra o instante de emissão da mensagem (UTC), útil para
      desempate de deduplicação na Silver.

    Implementação vetorizada (NumPy): 200 equipamentos x 720 horas = 144 mil
    linhas geradas sem ciclos Python linha a linha.

    Args:
        rng: Gerador NumPy partilhado.
        devices: Dimensão de equipamentos.
        incidents: Incidentes (fonte dos estados).
        config: Parâmetros da execução.

    Returns:
        DataFrame `fact_telemetry_hourly` (ainda sem erros injetados).
    """
    hours = pd.date_range(START_TS, periods=config.n_hours, freq="h")
    n_devices = len(devices)
    n_hours = len(hours)
    n_rows = n_devices * n_hours

    # Layout "equipamento-major": as primeiras n_hours linhas são do 1.º
    # equipamento, as seguintes do 2.º, etc. `repeat` repete cada id n_hours
    # vezes; `tile` repete a sequência de horas para cada equipamento.
    device_ids = np.repeat(devices["device_id"].to_numpy(), n_hours)
    site_ids = np.repeat(devices["site_id"].to_numpy(), n_hours)
    event_ts = np.tile(hours.to_numpy(), n_devices)

    # Baseline por equipamento: torna cada série distinta mas estável.
    base_cpu = rng.uniform(12, 48, n_devices)
    base_mem = rng.uniform(25, 62, n_devices)
    base_latency = rng.uniform(4, 28, n_devices)
    base_loss = rng.uniform(0.0, 0.6, n_devices)

    cpu_base = np.repeat(base_cpu, n_hours)
    mem_base = np.repeat(base_mem, n_hours)
    latency_base = np.repeat(base_latency, n_hours)
    loss_base = np.repeat(base_loss, n_hours)

    hour_of_day = pd.DatetimeIndex(event_ts).hour.to_numpy()
    # Padrão diurno: pico de utilização ao início da tarde.
    diurnal = np.sin((hour_of_day - 6) / 24 * 2 * np.pi) * 0.5 + 0.5

    cpu = cpu_base + 18.0 * diurnal + rng.normal(0, 3.5, n_rows)
    mem = mem_base + 11.0 * diurnal + rng.normal(0, 2.8, n_rows)
    latency = latency_base + 9.0 * diurnal + rng.gamma(1.4, 2.2, n_rows)
    loss = loss_base + rng.gamma(0.6, 0.25, n_rows)

    # Atraso de emissão da mensagem (1 a 15 minutos após a medição).
    emission_delay = rng.integers(1, 16, n_rows)
    emitted_ts = pd.DatetimeIndex(event_ts) + pd.to_timedelta(
        emission_delay, unit="m"
    )

    # Estado derivado dos incidentes (prioridade offline > degraded > maintenance).
    states = np.full(n_rows, "online", dtype=object)
    state_map = _build_state_map(incidents, config)
    # Posição da 1.ª linha de cada equipamento; linha = posição + offset.
    device_pos = {device_id: i * n_hours for i, device_id in enumerate(device_ids[::n_hours])}
    for (device_id, offset), state in state_map.items():
        states[device_pos[device_id] + offset] = state

    offline_mask = states == "offline"
    degraded_mask = states == "degraded"
    latency[offline_mask] = rng.uniform(250.0, 600.0, int(offline_mask.sum()))
    loss[offline_mask] = rng.uniform(15.0, 100.0, int(offline_mask.sum()))
    latency[degraded_mask] += rng.uniform(40.0, 90.0, int(degraded_mask.sum()))
    loss[degraded_mask] += rng.uniform(2.0, 6.0, int(degraded_mask.sum()))

    # Limites físicos antes de injetar ausências.
    cpu = np.clip(cpu, 0.0, 100.0)
    mem = np.clip(mem, 0.0, 100.0)
    latency = np.clip(latency, 0.0, None)
    loss = np.clip(loss, 0.0, 100.0)

    # Medições em falta apenas em horas sem incidente, para que cada incidente
    # continue visível na telemetria como estado `offline`/`degraded`.
    missing_candidates = np.flatnonzero(states == "online")
    missing_idx = rng.choice(
        missing_candidates,
        size=int(n_rows * MISSING_RATE),
        replace=False,
    )
    cpu[missing_idx] = np.nan
    mem[missing_idx] = np.nan
    latency[missing_idx] = np.nan
    loss[missing_idx] = np.nan
    states[missing_idx] = "unknown"
    measurement_status = np.full(n_rows, "ok", dtype=object)
    measurement_status[missing_idx] = "missing"

    # Quebra de SLA: indisponibilidade ou métricas acima do limite, excluindo
    # manutenção planeada e medições em falta.
    sla_breach = (
        ((states == "offline") | (latency > LATENCY_SLA_MS) | (loss > PACKET_LOSS_SLA_PCT))
        & ~np.isin(states, SLA_NEUTRAL_STATES)
        & (measurement_status == "ok")
    )

    telemetry = pd.DataFrame(
        {
            "telemetry_id": [f"TEL-{i + 1:07d}" for i in range(n_rows)],
            "device_id": device_ids,
            "site_id": site_ids,
            "event_ts": event_ts,
            "emitted_ts": emitted_ts,
            "cpu_pct": np.round(cpu, 3),
            "mem_pct": np.round(mem, 3),
            "latency_ms": np.round(latency, 3),
            "packet_loss_pct": np.round(loss, 3),
            "availability_state": states,
            "measurement_status": measurement_status,
            "is_sla_breach": sla_breach,
        }
    )
    return telemetry


# ---------------------------------------------------------------------------
# Injeção controlada de erros
# ---------------------------------------------------------------------------


def inject_dirty_data(
    datasets: dict[str, pd.DataFrame], seed: int
) -> tuple[dict[str, pd.DataFrame], dict[str, int]]:
    """Injeta erros propositados e devolve as contagens exatas de cada tipo.

    Usa um RNG próprio (derivado da seed) para não alterar a sequência
    principal. As linhas afetadas por cada categoria são disjuntas entre si e
    nunca coincidem com medições `missing` válidas ou com horas de incidente.

    Args:
        datasets: Tabelas limpas por nome.
        seed: Seed da execução (o RNG dos erros usa `seed + 7919`).

    Returns:
        `(tabelas com erros, contagem exata por tipo de erro)`.

    Raises:
        ValueError: Se não houver linhas candidatas suficientes.
    """
    rng = np.random.default_rng(seed + 7919)
    telemetry = datasets["fact_telemetry_hourly"].copy()
    incidents = datasets["fact_incident"].copy()

    # Candidatos: linhas "online" (fora de incidentes e fora de `missing`).
    candidates = np.flatnonzero(
        (telemetry["measurement_status"] == "ok").to_numpy()
        & (telemetry["availability_state"] == "online").to_numpy()
    )
    order = rng.permutation(candidates)
    # Fatias consecutivas da mesma permutação: cada categoria recebe linhas
    # diferentes, logo as contagens do manifesto são exatas (sem sobreposição).

    offsets = {
        "duplicates": 0,
        "out_of_range": DIRTY_DUPLICATE_TELEMETRY,
        "orphan": DIRTY_DUPLICATE_TELEMETRY + DIRTY_OUT_OF_RANGE,
        "nulls": DIRTY_DUPLICATE_TELEMETRY + DIRTY_OUT_OF_RANGE + DIRTY_ORPHAN_TELEMETRY,
        "invalid": (
            DIRTY_DUPLICATE_TELEMETRY
            + DIRTY_OUT_OF_RANGE
            + DIRTY_ORPHAN_TELEMETRY
            + DIRTY_NULL_TELEMETRY
        ),
    }
    total_needed = offsets["invalid"] + DIRTY_INVALID_TYPE_TELEMETRY
    if total_needed > len(order):
        raise ValueError("Dados insuficientes para injetar todos os erros.")

    dup_idx = order[offsets["duplicates"] : offsets["out_of_range"]]
    oor_idx = order[offsets["out_of_range"] : offsets["orphan"]]
    orphan_idx = order[offsets["orphan"] : offsets["nulls"]]
    null_idx = order[offsets["nulls"] : offsets["invalid"]]
    invalid_idx = order[offsets["invalid"] : total_needed]

    # (a) Duplicados de telemetria, reemitidos 2 minutos depois.
    duplicates = telemetry.iloc[dup_idx].copy()
    duplicates["emitted_ts"] = duplicates["emitted_ts"] + pd.Timedelta(minutes=2)
    telemetry = pd.concat([telemetry, duplicates], ignore_index=True)

    # (b) Valores fora do intervalo (CPU, memória e latência negativa).
    third = len(oor_idx) // 3
    cpu_idx = oor_idx[:third]
    mem_idx = oor_idx[third : 2 * third]
    latency_idx = oor_idx[2 * third :]
    telemetry.loc[cpu_idx, "cpu_pct"] = np.where(
        np.arange(len(cpu_idx)) % 2 == 0, -5.0, 150.0
    )
    telemetry.loc[mem_idx, "mem_pct"] = np.where(
        np.arange(len(mem_idx)) % 2 == 0, -12.0, 118.0
    )
    telemetry.loc[latency_idx, "latency_ms"] = -10.0

    # (c) Chaves órfãs: site inexistente (o equipamento órfão é injetado nos
    # incidentes, para não afetar a cobertura horária por equipamento).
    telemetry.loc[orphan_idx, "site_id"] = "SITE-999"

    # (d) Nulos em chave primária e coluna obrigatória.
    telemetry.loc[null_idx, "telemetry_id"] = None
    telemetry.loc[null_idx, "availability_state"] = None

    # (e) Tipos inválidos: strings em campos numéricos.
    telemetry["cpu_pct"] = telemetry["cpu_pct"].astype(object)
    telemetry["latency_ms"] = telemetry["latency_ms"].astype(object)
    for position, row_index in enumerate(invalid_idx):
        if position % 2 == 0:
            telemetry.at[row_index, "cpu_pct"] = "ERR"
        else:
            telemetry.at[row_index, "latency_ms"] = "N/A"

    # --- Incidentes -----------------------------------------------------
    # Os erros de chave/nulo incidem apenas em incidentes que não sejam
    # indisponibilidades, para não quebrar a coerência com o estado `offline`.
    non_outage = np.flatnonzero(
        incidents["availability_class"].to_numpy() != "unplanned_outage"
    )
    shuffled = rng.permutation(non_outage)
    needed = (
        DIRTY_DUPLICATE_INCIDENTS
        + DIRTY_ORPHAN_INCIDENTS
        + DIRTY_NULL_INCIDENTS
        + DIRTY_INVALID_TYPE_INCIDENTS
    )
    if needed > len(shuffled):
        raise ValueError("Incidentes não-indisponibilidade insuficientes para erros.")

    inc_dup = shuffled[:DIRTY_DUPLICATE_INCIDENTS]
    inc_orphan = shuffled[
        DIRTY_DUPLICATE_INCIDENTS : DIRTY_DUPLICATE_INCIDENTS + DIRTY_ORPHAN_INCIDENTS
    ]
    inc_null = shuffled[
        DIRTY_DUPLICATE_INCIDENTS
        + DIRTY_ORPHAN_INCIDENTS : DIRTY_DUPLICATE_INCIDENTS
        + DIRTY_ORPHAN_INCIDENTS
        + DIRTY_NULL_INCIDENTS
    ]
    inc_invalid = shuffled[
        DIRTY_DUPLICATE_INCIDENTS
        + DIRTY_ORPHAN_INCIDENTS
        + DIRTY_NULL_INCIDENTS : needed
    ]

    incident_duplicates = incidents.iloc[inc_dup].copy()
    incidents = pd.concat([incidents, incident_duplicates], ignore_index=True)
    incidents.loc[inc_orphan, "site_id"] = "SITE-999"
    incidents.loc[inc_orphan, "device_id"] = "DEV-9999"
    incidents.loc[inc_null, "incident_id"] = None
    incidents.loc[inc_null, "severity"] = None
    incidents["duration_minutes"] = incidents["duration_minutes"].astype(object)
    incidents.loc[inc_invalid, "duration_minutes"] = "unknown"

    datasets = dict(datasets)
    datasets["fact_telemetry_hourly"] = telemetry
    datasets["fact_incident"] = incidents

    counts = {
        "telemetry_duplicate_rows": int(len(dup_idx)),
        "telemetry_out_of_range_rows": int(len(oor_idx)),
        "telemetry_orphan_key_rows": int(len(orphan_idx)),
        "telemetry_null_required_rows": int(len(null_idx)),
        "telemetry_invalid_type_rows": int(len(invalid_idx)),
        "incident_duplicate_rows": int(len(inc_dup)),
        "incident_orphan_key_rows": int(len(inc_orphan)),
        "incident_null_required_rows": int(len(inc_null)),
        "incident_invalid_type_rows": int(len(inc_invalid)),
    }
    return datasets, counts


# ---------------------------------------------------------------------------
# Orquestração e manifesto
# ---------------------------------------------------------------------------


def build_manifest(
    datasets: dict[str, pd.DataFrame],
    config: GeneratorConfig,
    dirty_counts: dict[str, int],
) -> dict[str, Any]:
    """Constrói o manifesto com a seed real, contagens e metadados.

    Separa explicitamente os erros sujos injetados das medições em falta
    válidas (`missing`), que são um estado de negócio e não um erro de dados.

    Args:
        datasets: Tabelas finais (com erros).
        config: Parâmetros da execução.
        dirty_counts: Contagens de `inject_dirty_data`.

    Returns:
        Manifesto serializável em JSON (inclui `batch_id`, período e contagens).
    """
    telemetry = datasets["fact_telemetry_hourly"]
    missing_measurements = int((telemetry["measurement_status"] == "missing").sum())
    return {
        "generator_version": GENERATOR_VERSION,
        "batch_id": f"seed-{config.seed}-v{GENERATOR_VERSION}",
        "seed": int(config.seed),
        "start_ts": START_TS.isoformat(),
        "days": int(config.days),
        "rows": {name: int(len(frame)) for name, frame in datasets.items()},
        "base_rows": {
            "dim_site": int(config.n_sites),
            "dim_device": int(config.n_devices),
            "fact_telemetry_hourly": int(config.n_devices * config.n_hours),
            "fact_incident": int(config.n_incidents),
        },
        "dirty_data_counts": {key: int(value) for key, value in dirty_counts.items()},
        "total_injected_errors": int(sum(dirty_counts.values())),
        "valid_missing_measurements": missing_measurements,
        "note": "Projeto de portfólio com dados sintéticos.",
    }


def generate_dataset(
    config: GeneratorConfig = GeneratorConfig(),
) -> tuple[dict[str, pd.DataFrame], dict[str, Any]]:
    """Gera todas as tabelas Bronze e o respetivo manifesto.

    Args:
        config: Parâmetros da execução.

    Returns:
        `(tabelas por nome, manifesto)`.
    """
    rng = np.random.default_rng(config.seed)
    sites = generate_sites(rng, config.n_sites)
    devices = generate_devices(rng, sites, config.n_devices)

    # Incidentes primeiro; a telemetria deriva deles.
    incidents = generate_incidents(rng, devices, config)
    telemetry = generate_telemetry(rng, devices, incidents, config)

    datasets = {
        "dim_site": sites,
        "dim_device": devices,
        "fact_telemetry_hourly": telemetry,
        "fact_incident": incidents,
    }
    datasets, dirty_counts = inject_dirty_data(datasets, config.seed)
    manifest = build_manifest(datasets, config, dirty_counts)
    return datasets, manifest


def write_bronze(
    datasets: dict[str, pd.DataFrame],
    output_dir: Path,
    manifest: dict[str, Any],
) -> list[Path]:
    """Escreve cada tabela como CSV na pasta Bronze e o `_manifest.json`.

    Args:
        datasets: Tabelas por nome.
        output_dir: Pasta Bronze (criada se não existir).
        manifest: Manifesto a gravar.

    Returns:
        Caminhos escritos (CSV + manifesto).
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []
    for name, frame in datasets.items():
        path = output_dir / f"{name}.csv"
        frame.to_csv(path, index=False)
        written.append(path)

    manifest_path = output_dir / "_manifest.json"
    manifest_path.write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8"
    )
    written.append(manifest_path)
    return written


def parse_args() -> argparse.Namespace:
    """Lê `--output-dir` e `--seed` da linha de comandos.

    Returns:
        Argumentos interpretados.
    """
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("data/bronze"),
        help="Pasta de destino da camada Bronze (default: data/bronze).",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=SEED,
        help=f"Seed de reprodutibilidade (default: {SEED}).",
    )
    return parser.parse_args()


def main() -> None:
    """Gera a Bronze com os argumentos da CLI e imprime um resumo."""
    args = parse_args()
    config = GeneratorConfig(seed=args.seed)
    datasets, manifest = generate_dataset(config)
    paths = write_bronze(datasets, args.output_dir, manifest)

    print("Dados sintéticos gerados (camada Bronze):")
    for name, frame in datasets.items():
        print(f"  - {name}: {len(frame):,} registos")
    print(f"Seed: {manifest['seed']} | Erros injetados: {manifest['total_injected_errors']:,} | Medições em falta válidas: {manifest['valid_missing_measurements']:,}")
    print(f"Total de ficheiros escritos: {len(paths)} em {args.output_dir}")


if __name__ == "__main__":
    main()
