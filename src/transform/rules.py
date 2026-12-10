"""Motor de regras de qualidade: separa Bronze em válidos e quarentena.

Cada linha é avaliada uma única vez por todas as regras aplicáveis à sua
tabela. As linhas rejeitadas vão para quarentena com a coluna `reasons`, um
array com todos os códigos de erro detetados. As colunas originais mantêm-se
como texto.

As dimensões devem ser validadas primeiro: apenas as linhas válidas de
`dim_site` e `dim_device` servem de referência para `ORPHAN_KEY` e
`SITE_MISMATCH` nos factos.

Regras (códigos gravados em `reasons`):

=================  =========================================================
NULL_REQUIRED      Coluna obrigatória nula ou só com espaços.
SCHEMA_CAST        Valor preenchido que não converte para o tipo Silver.
OUT_OF_RANGE       Percentagem fora de [0, 100] ou latência negativa.
ORPHAN_KEY         `site_id`/`device_id` que não existe na dimensão válida.
SITE_MISMATCH      Equipamento reportado num site diferente do da dimensão.
BAD_ENUM           Valor fora do domínio (ex.: `severity = 'sev9'`).
STATUS_CONFLICT    `measurement_status` contradiz as métricas presentes.
BAD_WINDOW         Incidente com fim <= início ou duração incoerente.
BAD_TIMESTAMP      Mensagem emitida antes do instante medido.
=================  =========================================================

Porquê quarentena e não `DROP`: nenhuma linha desaparece em silêncio. A
reconciliação `Bronze = Silver + Quarentena + Duplicados` prova-o em cada run.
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
    """Chaves válidas das dimensões, usadas para validar os factos.

    Attributes:
        site_ids: Sites válidos (ordenados, para planos Spark estáveis).
        device_ids: Equipamentos válidos.
        device_to_site: Site oficial de cada equipamento.
    """

    site_ids: tuple[str, ...] = ()
    device_ids: tuple[str, ...] = ()
    device_to_site: dict[str, str] | None = None


@dataclass(frozen=True)
class QuarantineResult:
    """Resultado da separação: linhas válidas e linhas rejeitadas.

    Attributes:
        valid: Linhas que passaram todas as regras (sem a coluna `reasons`).
        quarantine: Linhas rejeitadas, com `reasons` não vazio.
        duplicates_removed: Cópias idênticas removidas (só dimensões).
    """

    valid: DataFrame
    quarantine: DataFrame
    # Duplicados idênticos já removidos das dimensões; conta para a
    # reconciliação `Bronze = Silver + Quarentena + Duplicados`.
    duplicates_removed: int = 0


def _non_empty(column: str) -> Column:
    """Expressão: coluna não nula e não composta só por espaços.

    Args:
        column: Nome da coluna.

    Returns:
        Expressão booleana Spark.
    """
    return F.col(column).isNotNull() & (F.trim(F.col(column)) != "")


def _try_cast(column: str, data_type: str) -> Column:
    """Conversão tolerante: devolve nulo em vez de falhar (modo ANSI).

    Com `spark.sql.ansi.enabled` (padrão no Spark 4), `cast('ERR' as int)`
    lança erro e derruba o job inteiro. `try_cast` devolve nulo e permite
    marcar só a linha inválida.

    Args:
        column: Nome da coluna (entre crases, aceita nomes especiais).
        data_type: Tipo Spark SQL de destino (ex.: `decimal(6,3)`).

    Returns:
        Expressão Spark com o valor convertido ou nulo.
    """
    return F.expr(f"try_cast(`{column}` as {data_type})")


def _reason_array(checks: list[tuple[str, Column]]) -> Column:
    """Array de códigos detetados, sem nulos e por ordem de regra.

    Cada regra produz o seu código quando a condição é verdadeira e nulo no
    caso contrário; o `filter` final remove os nulos. Assim uma linha com dois
    problemas fica com os dois códigos, numa única passagem pelos dados.

    Args:
        checks: Pares `(código, condição)`.

    Returns:
        Expressão Spark `array<string>`; vazio quando a linha é válida.
    """
    codes = [F.when(condition, F.lit(code)) for code, condition in checks]
    if not codes:
        return F.array().cast("array<string>")
    return F.filter(F.array(*codes), lambda value: value.isNotNull())


def _rule_conditions(
    table_name: str, references: DimensionReferences
) -> list[tuple[str, Column]]:
    """Constrói as condições de rejeição aplicáveis a uma tabela.

    As condições são expressões Spark (avaliadas em paralelo, sem `collect`).
    Cada regra só olha para valores preenchidos: um nulo é responsabilidade
    exclusiva de NULL_REQUIRED, para que o mesmo defeito não gere dois códigos.

    Args:
        table_name: Tabela a validar.
        references: Chaves válidas das dimensões (vazias para `dim_site`).

    Returns:
        Lista ordenada de `(código, condição)`.
    """
    checks: list[tuple[str, Column]] = []

    # a) NULL_REQUIRED
    null_condition = F.lit(False)
    for column in REQUIRED_COLUMNS.get(table_name, ()):
        null_condition = null_condition | ~_non_empty(column)
    checks.append(("NULL_REQUIRED", null_condition))

    # b) SCHEMA_CAST: preenchido mas não convertível (ex.: "ERR" em cpu_pct).
    cast_condition = F.lit(False)
    for column, data_type in CAST_COLUMNS.get(table_name, {}).items():
        cast_condition = cast_condition | (_non_empty(column) & _try_cast(column, data_type).isNull())
    checks.append(("SCHEMA_CAST", cast_condition))

    # c) OUT_OF_RANGE
    if table_name == "fact_telemetry_hourly":
        out_of_range = F.lit(False)
        for column in ("cpu_pct", "mem_pct", "packet_loss_pct"):
            # decimal(10,3) é mais largo do que o tipo Silver (6,3): um 150.0
            # cabe aqui e é rejeitado como OUT_OF_RANGE, não como SCHEMA_CAST.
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
        # Constrói um literal MAP<device_id, site_id> dentro da expressão:
        # evita um join com a dimensão (~200 equipamentos cabem no plano).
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

    # g) STATUS_CONFLICT: `missing` tem de ter as 4 métricas nulas e `ok` as
    # 4 preenchidas. Uma mistura indica uma mensagem corrompida.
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
        # Tolerância de 0,5 min para arredondamentos de origem; acima disso a
        # duração declarada contradiz a janela e o incidente não é fiável.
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

    # i) BAD_TIMESTAMP: uma mensagem não pode ser emitida antes da medição.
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
    """Avalia todas as regras e separa linhas válidas de quarentena.

    Args:
        frame: Tabela Bronze (texto + linhagem).
        table_name: Nome da tabela.
        references: Chaves válidas das dimensões; vazio por omissão.

    Returns:
        `QuarantineResult` com válidos e rejeitados.
    """
    checks = _rule_conditions(table_name, references or DimensionReferences())
    reasons = _reason_array(checks)
    annotated = frame.withColumn("reasons", reasons)

    valid = annotated.filter(F.size("reasons") == 0).drop("reasons")
    quarantine = annotated.filter(F.size("reasons") > 0)
    return QuarantineResult(valid=valid, quarantine=quarantine)


def build_references(
    valid_sites: DataFrame, valid_devices: DataFrame
) -> DimensionReferences:
    """Constrói as referências a partir das dimensões já validadas.

    Faz `collect` para o driver: as dimensões são pequenas (dezenas/centenas
    de linhas) e as listas entram nas expressões `isin` das regras.

    Args:
        valid_sites: `dim_site` válida e deduplicada.
        valid_devices: `dim_device` válida e deduplicada.

    Returns:
        `DimensionReferences` preenchidas.

    Raises:
        ValueError: Se alguma dimensão ficar vazia. Com uma lista vazia a regra
            ORPHAN_KEY seria desligada e todos os factos passariam: é mais
            seguro abortar.
    """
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

    Args:
        result: Separação das regras para a dimensão.
        table_name: `dim_site` ou `dim_device`.

    Returns:
        Novo `QuarantineResult` com válidos únicos e quarentena acumulada.

    Raises:
        ValueError: Se a contagem de duplicados der negativa (erro lógico).
    """
    before = result.valid.count()
    deduped = deduplicate_table(result.valid, table_name)
    conflict_rows = deduped.quarantine.count()
    silver_rows = deduped.deduplicated.count()
    # Reconciliação: tudo o que entrou e não está nem na Silver nem nos
    # conflitos foi removido como cópia idêntica.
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
    """Valida dimensões primeiro e usa as válidas como referência dos factos.

    Ordem obrigatória: `dim_site` -> `dim_device` (órfãos de site) -> factos
    (órfãos e site errado). Um facto que aponte para um site rejeitado também
    é rejeitado, em cascata.

    Args:
        datasets: Tabelas Bronze por nome (`dim_site` e `dim_device` exigidas).

    Returns:
        `QuarantineResult` por tabela.

    Raises:
        KeyError: Se faltar uma dimensão.
        ValueError: Se uma dimensão ficar sem linhas válidas.
    """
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
