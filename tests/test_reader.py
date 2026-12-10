"""Testes do reader Bronze: validação de cabeçalho e linhagem."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from transform.reader import BronzeSchemaError, read_bronze_table
from transform.schemas import BRONZE_HEADERS, LINEAGE_COLUMNS

DIM_SITE_HEADER = BRONZE_HEADERS["dim_site"]
DIM_SITE_ROWS = (
    "SITE-001,Porto Core 01,Porto,Norte,PT,core_datacenter,tier1,41.1,-8.6,99.5",
    "SITE-002,Braga Edge 02,Braga,Norte,PT,edge_pop,tier2,41.5,-8.4,99.5",
)


def _write_csv(path: Path, header: tuple[str, ...], rows: tuple[str, ...]) -> None:
    """Escreve um CSV com o cabeçalho e as linhas (já em texto) indicados."""
    path.write_text("\n".join([",".join(header), *rows]) + "\n", encoding="utf-8")


def _write_manifest(path: Path, batch_id: str = "batch-2026-12-08") -> None:
    """Escreve um manifesto mínimo com seed e batch_id."""
    path.write_text(
        json.dumps({"seed": 42, "batch_id": batch_id}), encoding="utf-8"
    )


@pytest.fixture()
def bronze_dir(tmp_path: Path) -> Path:
    """Pasta Bronze vazia e isolada por teste."""
    directory = tmp_path / "bronze"
    directory.mkdir()
    return directory


def _prepare(bronze_dir: Path, header: tuple[str, ...], rows: tuple[str, ...]) -> tuple[Path, Path]:
    """Prepara `dim_site.csv` e o manifesto numa pasta Bronze.

    Args:
        bronze_dir: Pasta de destino.
        header: Cabeçalho a escrever (válido ou propositadamente inválido).
        rows: Linhas de dados.

    Returns:
        `(pasta Bronze, caminho do manifesto)`.
    """
    _write_csv(bronze_dir / "dim_site.csv", header, rows)
    manifest = bronze_dir / "_manifest.json"
    _write_manifest(manifest)
    return bronze_dir, manifest


@pytest.mark.parametrize(
    "header, expected_fragment",
    [
        (
            DIM_SITE_HEADER[:-1],
            "ausentes",
        ),
        (
            DIM_SITE_HEADER + ("coluna_extra",),
            "extra",
        ),
        (
            (DIM_SITE_HEADER[1], DIM_SITE_HEADER[0]) + DIM_SITE_HEADER[2:],
            "fora de ordem",
        ),
    ],
)
def test_invalid_header_fails(
    spark: SparkSession,
    bronze_dir: Path,
    header: tuple[str, ...],
    expected_fragment: str,
) -> None:
    """Cabeçalho ausente, extra ou fora de ordem falha o job."""
    rows = (
        "SITE-001,Porto Core 01,Porto,Norte,PT,core_datacenter,tier1,41.1,-8.6",
        "SITE-002,Braga Edge 02,Braga,Norte,PT,edge_pop,tier2,41.5,-8.4",
    )
    bronze, manifest = _prepare(bronze_dir, header, rows)

    with pytest.raises(BronzeSchemaError) as error:
        read_bronze_table(spark, "dim_site", bronze, manifest)

    assert expected_fragment in str(error.value)


def test_lineage_metadata_is_added(spark: SparkSession, bronze_dir: Path) -> None:
    """`source_file`, `batch_id` e `ingest_ts` são adicionados corretamente."""
    bronze, manifest = _prepare(bronze_dir, DIM_SITE_HEADER, DIM_SITE_ROWS)
    frame = read_bronze_table(spark, "dim_site", bronze, manifest)

    assert frame.columns == list(DIM_SITE_HEADER) + list(LINEAGE_COLUMNS)

    # Colunas originais continuam todas como string.
    dtypes = dict(frame.dtypes)
    assert all(dtypes[column] == "string" for column in DIM_SITE_HEADER)

    rows = frame.collect()
    assert len(rows) == len(DIM_SITE_ROWS)
    for row in rows:
        assert row.source_file.endswith("dim_site.csv")
        assert row.batch_id == "batch-2026-12-08"
        assert row.ingest_ts is not None
        assert row.site_id is not None

    assert spark.conf.get("spark.sql.session.timeZone") == "UTC"
