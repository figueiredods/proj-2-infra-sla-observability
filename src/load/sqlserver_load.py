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
# Linha-resumo da auditoria: `table_name = '*'` agrega o run inteiro.
SUMMARY_TABLE: Final[str] = "*"


def apply_ddl(config: SqlServerConfig) -> list[str]:
    """Cria base, schemas, login de aplicação, tabelas e views (idempotente).

    Corre como administrador na base `master` e em `autocommit`, porque
    `CREATE DATABASE` e `CREATE LOGIN` não podem estar dentro de transações.
    Os scripts usam `IF NOT EXISTS` / `CREATE OR ALTER`, por isso repetir a
    chamada não falha nem duplica objetos.

    Args:
        config: Configuração com credenciais de administrador e de aplicação.

    Returns:
        Nomes dos ficheiros DDL e de views aplicados, por ordem.

    Raises:
        SqlServerError: Se algum lote falhar.
    """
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
    """Sessão Spark que nasce com o driver JDBC do SQL Server.

    Args:
        config: Configuração com a versão do driver `mssql-jdbc`.

    Returns:
        Sessão Spark com Delta Lake e o driver JDBC no classpath.
    """
    # Import tardio: evita arrancar a JVM só por importar este módulo.
    from transform.spark_session import get_spark_session

    return get_spark_session(
        app_name="infra-sla-load",
        extra_packages=[config.jdbc_package],
    )


def _read_delta(spark: SparkSession, gold_dir: Path, table: str) -> DataFrame:
    """Lê uma tabela Gold em Delta.

    Args:
        spark: Sessão Spark ativa.
        gold_dir: Pasta `data/gold`.
        table: Nome da tabela.

    Returns:
        DataFrame da tabela.

    Raises:
        FileNotFoundError: Se a pasta da tabela não existir (Gold por correr).
    """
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
    """Trunca e reescreve `stg.<tabela>`; devolve o número de linhas.

    `mode("overwrite")` com `truncate=true` faz `TRUNCATE` em vez de
    `DROP/CREATE`: o Spark não recria a tabela com tipos próprios e os tipos
    definidos em `sql/ddl/90_staging.sql` mantêm-se.

    Args:
        spark: Sessão Spark com o driver JDBC.
        gold_dir: Pasta `data/gold`.
        table: Tabela Gold a copiar para `stg`.
        config: Ligação ao SQL Server.

    Returns:
        Número de linhas escritas em staging.
    """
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
        # Lotes de 1000 linhas por INSERT: equilíbrio entre round-trips e memória.
        .option("batchsize", 1000)
        .mode("overwrite")
        .save()
    )
    return row_count


def stage_all(
    spark: SparkSession, gold_dir: Path, config: SqlServerConfig
) -> dict[str, int]:
    """Copia todas as tabelas Gold para o schema `stg`.

    Escrever em staging não toca em `gold.*`: se esta fase falhar, os
    relatórios continuam a ver o estado anterior.

    Args:
        spark: Sessão Spark com o driver JDBC.
        gold_dir: Pasta `data/gold`.
        config: Ligação ao SQL Server.

    Returns:
        Linhas escritas por tabela.
    """
    return {
        table: stage_table(spark, gold_dir, table, config) for table in GOLD_TABLES
    }


def run_promotion(config: SqlServerConfig, force_failure_table: str | None) -> None:
    """Executa `promote.sql` numa única transação.

    A transação é aberta e fechada dentro do próprio script (`SET XACT_ABORT
    ON; BEGIN TRAN ... COMMIT`), por isso a ligação usa `autocommit=True`.
    Com `XACT_ABORT ON`, qualquer erro em tempo de execução faz rollback de
    toda a transação: `gold.*` fica inteiro no estado antigo ou inteiro no novo.

    Args:
        config: Ligação ao SQL Server.
        force_failure_table: Se definido, ativa `$(ForceFailure)` no script,
            que provoca um erro no fim da transação. Serve para provar em teste
            que o rollback repõe o estado anterior.

    Raises:
        SqlServerError: Se a promoção falhar (incluindo a falha forçada).
    """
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
    """Insere linhas em `gold.load_audit` numa ligação própria.

    A auditoria usa uma ligação separada da promoção: se esta fez rollback, o
    registo da falha não pode ser revertido com ela.

    Args:
        config: Ligação ao SQL Server.
        run_id: Identificador do run Silver que originou a carga.
        rows: Tuplos `(tabela, linhas, estado, mensagem_de_erro)`.
    """
    connection = connect(config, autocommit=True)
    try:
        for table_name, row_count, status, message in rows:
            # Parâmetros `%s` (nunca f-string): a mensagem de erro pode
            # conter plicas e não deve ser interpretada como SQL.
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
    """Regista uma linha `success` por tabela e uma linha-resumo `*`.

    Args:
        config: Ligação ao SQL Server.
        run_id: Run Silver de origem.
        counts: Linhas carregadas por tabela.
    """
    rows = [(table, counts[table], "success", None) for table in counts]
    rows.append((SUMMARY_TABLE, sum(counts.values()), "success", None))
    _insert_audit(config, run_id, rows)


def audit_failure(config: SqlServerConfig, run_id: str, error: str) -> None:
    """Regista a falha da promoção, sem nunca mascarar o erro original.

    A mensagem é cortada a 4000 carateres (limite da coluna `error_message`).
    Se a própria auditoria falhar, só se emite um aviso: o chamador volta a
    lançar a exceção original da promoção.

    Args:
        config: Ligação ao SQL Server.
        run_id: Run Silver de origem.
        error: Texto do erro (já descodificado por `describe_error`).
    """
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
    """Carrega todas as tabelas Gold e promove-as atomicamente.

    Fases: (1) DDL idempotente, (2) validação do último run Silver,
    (3) staging via JDBC, (4) promoção transacional, (5) auditoria.

    Args:
        config: Ligação ao SQL Server; por omissão lê `MSSQL_*`.
        spark: Sessão Spark; por omissão cria uma com o driver JDBC.
        gold_dir: Pasta `data/gold`.
        silver_dir: Pasta `data/silver` (para ler `_dq_runs`).
        apply_ddl_scripts: Se falso, assume que o DDL já existe.
        force_failure_table: Ativa a falha forçada na promoção (testes).
        run_id: Identificador a auditar; por omissão o último run Silver.

    Returns:
        Resumo com `run_id`, linhas por tabela, total e falha forçada.

    Raises:
        ValueError: Se o último run Silver não estiver completo e `success`.
        SqlServerError: Se o DDL ou a promoção falharem.
    """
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
        # Audita e volta a lançar: quem chama vê sempre o erro original.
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
    """Ponto de entrada CLI (`make load`, `make load-verify`, ...).

    Args:
        argv: Argumentos da linha de comandos; `None` usa `sys.argv`.
    """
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
