"""Leitura validada da camada Bronze para o pipeline Silver."""

from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from transform.schemas import expected_header


class BronzeSchemaError(ValueError):
    """O cabeçalho do CSV não corresponde ao contrato da Bronze."""


def _read_manifest(manifest_path: str | Path) -> dict:
    """Lê o `_manifest.json` escrito pelo gerador Bronze.

    Args:
        manifest_path: Caminho do manifesto.

    Returns:
        Conteúdo do manifesto como dicionário.

    Raises:
        FileNotFoundError: Se o manifesto não existir.
    """
    path = Path(manifest_path)
    if not path.is_file():
        raise FileNotFoundError(f"Manifesto Bronze não encontrado: {path}")
    return json.loads(path.read_text(encoding="utf-8"))


def _validate_header(table_name: str, actual: tuple[str, ...]) -> None:
    """Compara o cabeçalho lido com o contrato da Bronze.

    A comparação é estrita (mesmas colunas, mesma ordem): um CSV com colunas
    trocadas seria lido sem erro mas com valores nas colunas erradas.

    Args:
        table_name: Tabela Bronze.
        actual: Colunas lidas do CSV, pela ordem do ficheiro.

    Raises:
        BronzeSchemaError: Com o detalhe das colunas ausentes, extra ou fora
            de ordem.
    """
    expected = expected_header(table_name)
    if actual == expected:
        return

    missing = [column for column in expected if column not in actual]
    extra = [column for column in actual if column not in expected]
    details: list[str] = []
    if missing:
        details.append(f"colunas ausentes: {missing}")
    if extra:
        details.append(f"colunas extra: {extra}")
    if not missing and not extra:
        details.append(
            "colunas fora de ordem: "
            f"esperado {list(expected)}, recebido {list(actual)}"
        )
    raise BronzeSchemaError(
        f"Cabeçalho inválido para {table_name}. " + "; ".join(details)
    )


def read_bronze_table(
    spark: SparkSession,
    table_name: str,
    bronze_dir: str | Path,
    manifest_path: str | Path,
) -> DataFrame:
    """Lê um CSV Bronze sem inferência de schema e valida o cabeçalho.

    - Todas as colunas originais são lidas como `string`.
    - Colunas ausentes, extra ou fora de ordem falham o job imediatamente.
    - Adiciona linhagem: `source_file`, `batch_id` (do manifesto) e
      `ingest_ts` (`current_timestamp()` em UTC).

    Args:
        spark: Sessão Spark ativa.
        table_name: Tabela Bronze (ex.: `fact_incident`).
        bronze_dir: Pasta com os CSV.
        manifest_path: Manifesto com o `batch_id`.

    Returns:
        DataFrame com as colunas originais em texto e as 3 colunas de linhagem.

    Raises:
        FileNotFoundError: Se o CSV ou o manifesto não existirem.
        BronzeSchemaError: Se o cabeçalho divergir ou faltar `batch_id`.
    """
    csv_path = Path(bronze_dir) / f"{table_name}.csv"
    if not csv_path.is_file():
        raise FileNotFoundError(f"Ficheiro Bronze não encontrado: {csv_path}")

    # Sem inferência: um "ERR" numa coluna numérica não pode virar nulo em
    # silêncio. A conversão de tipos é feita depois, com regras explícitas
    # (SCHEMA_CAST) que mandam a linha para quarentena.
    # `enforceSchema=False` faz o Spark validar o cabeçalho contra o ficheiro.
    raw = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .option("enforceSchema", False)
        .csv(str(csv_path))
    )
    actual_header = tuple(raw.columns)
    _validate_header(table_name, actual_header)

    # Garante explicitamente o tipo string em todas as colunas originais.
    typed = tuple(column for column in expected_header(table_name))
    frame = raw.select(
        [F.col(column).cast(StringType()).alias(column) for column in typed]
    )

    manifest = _read_manifest(manifest_path)
    batch_id = manifest.get("batch_id")
    if not batch_id:
        raise BronzeSchemaError(
            "Manifesto sem 'batch_id'; não é possível registar a linhagem."
        )

    return (
        frame.withColumn("source_file", F.input_file_name())
        .withColumn("batch_id", F.lit(str(batch_id)))
        .withColumn("ingest_ts", F.current_timestamp())
    )
