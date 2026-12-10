"""Carga da camada Gold (Delta) para SQL Server: staging e promoção atómica.

Fluxo:
    data/gold/<tabela>  --JDBC-->  stg.<tabela>  --promote.sql-->  gold.<tabela>

A escrita em `stg` é feita com o driver JDBC fixado no arranque da sessão
Spark (`mssql-jdbc` via `extra_packages`). A promoção corre com `pymssql` e
`SET XACT_ABORT ON`; qualquer erro ou falha forçada faz rollback e gold
mantém o estado anterior. Cada tentativa fica registada em `gold.load_audit`.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Final, Sequence

from pyspark.sql import DataFrame, SparkSession

from gold.gold_job import GOLD_TABLES, check_latest_silver_run
from load.config import ROOT, SqlServerConfig
from load.sqlserver import (
    SqlServerError,
    apply_sql_directory,
    connect,
    execute,
    execute_script,
    render_sql,
    sql_literal,
)
from load.verify import verify_parity

DEFAULT_GOLD_DIR: Final[Path] = ROOT / "data" / "gold"
DEFAULT_SILVER_DIR: Final[Path] = ROOT / "data" / "silver"
DDL_DIR: Final[Path] = ROOT / "sql" / "ddl"
VIEWS_DIR: Final[Path] = ROOT / "sql" / "views"
PROMOTE_SQL: Final[Path] = ROOT / "sql" / "load" / "promote.sql"

JDBC_DRIVER: Final[str] = "com.microsoft.sqlserver.jdbc.SQLServerDriver"
SUMMARY_TABLE: Final[str] = "*"


def apply_ddl(config: SqlServerConfig) -> list[str]:
    """Cria base, schemas, login de aplicação, tabelas e views (idempotente)."""
    connection = connect(config, admin=True, database="master", autocommit=True)
    try:
        applied = apply_sql_directory(
            connection,
            DDL_DIR,
            {
                "AppLogin": config.app_user,
                "AppPassword": sql_literal(config.app_password),
            },
        )
        applied.extend(apply_sql_directory(connection, VIEWS_DIR))
    finally:
        connection.close()
    return applied


def get_load_session(config: SqlServerConfig) -> SparkSession:
    """Sessão Spark que nasce com o driver JDBC do SQL Server."""
    from transform.spark_session import get_spark_session

    return get_spark_session(
        app_name="infra-sla-load",
        extra_packages=[config.jdbc_package],
    )


def _read_delta(spark: SparkSession, gold_dir: Path, table: str) -> DataFrame:
    path = gold_dir / table
    if not path.is_dir():
        raise FileNotFoundError(f"Tabela Gold não encontrada: {path}")
    return spark.read.format("delta").load(str(path))


def stage_table(
    spark: SparkSession,
    gold_dir: Path,
    table: str,
    config: SqlServerConfig,
) -> int:
    """Trunca e reescreve `stg.<tabela>`; devolve o número de linhas."""
    frame = _read_delta(spark, gold_dir, table)
    row_count = int(frame.count())
    (
        frame.write.format("jdbc")
        .option("url", config.jdbc_url)
        .option("dbtable", f"stg.{table}")
        .option("driver", JDBC_DRIVER)
        .option("user", config.app_user)
        .option("password", config.app_password)
        .option("truncate", "true")
        .option("batchsize", 1000)
        .mode("overwrite")
        .save()
    )
    return row_count


def stage_all(
    spark: SparkSession, gold_dir: Path, config: SqlServerConfig
) -> dict[str, int]:
    return {
        table: stage_table(spark, gold_dir, table, config) for table in GOLD_TABLES
    }


def run_promotion(config: SqlServerConfig, force_failure_table: str | None) -> None:
    """Executa `promote.sql` numa única transação."""
    script = render_sql(
        PROMOTE_SQL.read_text(encoding="utf-8"),
        {"ForceFailure": "1" if force_failure_table else "0"},
    )
    connection = connect(config, autocommit=True)
    try:
        execute_script(connection, script)
    except SqlServerError:
        raise
    except Exception as exc:  # pragma: no cover - salvaguarda
        raise SqlServerError(f"Falha na promoção: {exc}") from exc
    finally:
        connection.close()


def _insert_audit(
    config: SqlServerConfig,
    run_id: str,
    rows: Sequence[tuple[str, int, str, str | None]],
) -> None:
    connection = connect(config, autocommit=True)
    try:
        for table_name, row_count, status, message in rows:
            execute(
                connection,
                "INSERT INTO gold.load_audit "
                "(run_id, table_name, row_count, status, error_message) "
                "VALUES (%s, %s, %s, %s, %s)",
                (run_id, table_name, row_count, status, message),
            )
    finally:
        connection.close()


def audit_success(config: SqlServerConfig, run_id: str, counts: dict[str, int]) -> None:
    rows = [(table, counts[table], "success", None) for table in counts]
    rows.append((SUMMARY_TABLE, sum(counts.values()), "success", None))
    _insert_audit(config, run_id, rows)


def audit_failure(config: SqlServerConfig, run_id: str, error: str) -> None:
    try:
        _insert_audit(
            config,
            run_id,
            [(SUMMARY_TABLE, 0, "failed", error[:4000])],
        )
    except Exception as exc:  # pragma: no cover - auditoria best effort
        print(f"Aviso: não foi possível registar a falha em load_audit: {exc}", file=sys.stderr)


def load_gold_to_sqlserver(
    *,
    config: SqlServerConfig | None = None,
    spark: SparkSession | None = None,
    gold_dir: str | Path = DEFAULT_GOLD_DIR,
    silver_dir: str | Path = DEFAULT_SILVER_DIR,
    apply_ddl_scripts: bool = True,
    force_failure_table: str | None = None,
    run_id: str | None = None,
) -> dict[str, Any]:
    """Carrega todas as tabelas Gold e promove-as atomicamente."""
    settings = config or SqlServerConfig.from_env()
    session = spark or get_load_session(settings)
    gold_path = Path(gold_dir)
    silver_path = Path(silver_dir)

    if apply_ddl_scripts:
        apply_ddl(settings)

    if run_id is None:
        run_id = check_latest_silver_run(session, silver_path)

    counts = stage_all(session, gold_path, settings)
    try:
        run_promotion(settings, force_failure_table)
    except Exception as exc:
        audit_failure(settings, run_id, str(exc))
        raise
    audit_success(settings, run_id, counts)

    return {
        "run_id": run_id,
        "tables": counts,
        "total_rows": sum(counts.values()),
        "forced_failure": force_failure_table,
    }


def main(argv: Sequence[str] | None = None) -> None:  # pragma: no cover - CLI
    parser = argparse.ArgumentParser(description="Carga Delta -> SQL Server")
    parser.add_argument("--gold-dir", default=str(DEFAULT_GOLD_DIR))
    parser.add_argument("--silver-dir", default=str(DEFAULT_SILVER_DIR))
    parser.add_argument("--ddl-only", action="store_true", help="aplica só DDL e views")
    parser.add_argument(
        "--verify-only", action="store_true", help="só compara Delta e SQL Server"
    )
    parser.add_argument("--skip-ddl", action="store_true", help="não reaplica DDL")
    parser.add_argument("--verify", action="store_true", help="compara Delta e SQL Server")
    parser.add_argument("--force-failure", metavar="TABELA", default=None)
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args(argv)

    settings = SqlServerConfig.from_env()
    if args.ddl_only:
        print(json.dumps({"ddl": apply_ddl(settings)}, indent=2))
        return
    if args.verify_only:
        session = get_load_session(settings)
        print(
            json.dumps(
                {
                    "parity": verify_parity(
                        session, Path(args.gold_dir), settings, GOLD_TABLES
                    )
                },
                indent=2,
            )
        )
        return

    summary = load_gold_to_sqlserver(
        config=settings,
        gold_dir=args.gold_dir,
        silver_dir=args.silver_dir,
        apply_ddl_scripts=not args.skip_ddl,
        force_failure_table=args.force_failure,
        run_id=args.run_id,
    )
    if args.verify:
        session = get_load_session(settings)
        summary["parity"] = verify_parity(
            session, Path(args.gold_dir), settings, GOLD_TABLES
        )
    print(json.dumps(summary, indent=2, default=str))


if __name__ == "__main__":  # pragma: no cover
    main()
