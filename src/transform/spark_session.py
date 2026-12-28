"""Sessão PySpark partilhada com suporte a Delta Lake.

A sessão é criada com:
- extensão e catálogo Delta (`DeltaSparkSessionExtension` / `DeltaCatalog`);
- timezone de sessão em UTC;
- pacotes Delta resolvidos a partir da versão instalada (`delta-spark`).

Uso:
    from transform.spark_session import get_spark_session

    spark = get_spark_session()
"""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Sequence

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

DEFAULT_APP_NAME = "infra-sla-silver"


def _ensure_java_home() -> None:
    """Usa Java 17 quando disponível e `JAVA_HOME` não estiver definido.

    O Spark 4 só suporta Java 17/21. Em macOS, `/usr/libexec/java_home -v 17`
    devolve a instalação certa mesmo que o Java por omissão da shell seja
    outro (ex.: 25 via sdkman). Noutros sistemas o comando não existe e a
    função não faz nada (`OSError`), deixando o `JAVA_HOME` do ambiente/CI.
    """
    if os.environ.get("JAVA_HOME"):
        return
    try:
        java_home = subprocess.check_output(
            ["/usr/libexec/java_home", "-v", "17"], text=True
        ).strip()
    except (OSError, subprocess.CalledProcessError):
        return
    if java_home:
        os.environ["JAVA_HOME"] = java_home


def get_spark_session(
    app_name: str = DEFAULT_APP_NAME,
    extra_packages: Sequence[str] | None = None,
) -> SparkSession:
    """Devolve uma SparkSession configurada para Delta Lake e UTC.

    `extra_packages` fixa pacotes Maven (por exemplo o driver `mssql-jdbc`)
    no arranque da sessão. A sessão tem de nascer já com o driver: um pacote
    pedido a uma sessão ativa sem ele provoca erro em vez de ser ignorado.

    Se já existir uma sessão ativa no processo, reutiliza-a para evitar
    múltiplos contextos Spark (que não são suportados no mesmo processo).

    Args:
        app_name: Nome da aplicação Spark (visível nos logs).
        extra_packages: Coordenadas Maven adicionais a carregar no arranque.

    Returns:
        A sessão ativa ou uma nova sessão local configurada.

    Raises:
        RuntimeError: Se já existir uma sessão ativa sem os pacotes pedidos.
    """
    requested = tuple(extra_packages or ())
    active = SparkSession.getActiveSession()
    if active is not None:
        if requested:
            configured = active.conf.get("spark.jars.packages", "")
            missing = [pkg for pkg in requested if pkg not in configured]
            if missing:
                raise RuntimeError(
                    "A sessão Spark ativa não tem os pacotes pedidos "
                    f"({', '.join(missing)}); inicia um processo novo ou "
                    "cria a sessão com `get_spark_session(extra_packages=...)`."
                )
        return active

    _ensure_java_home()
    # Os workers usam o mesmo Python do driver (.venv), não o python3 do PATH.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    # Evita que o Spark tente resolver o hostname da máquina (lento ou
    # falhado em redes de escritório/VPN); tudo corre em local.
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    warehouse_dir = Path(tempfile.gettempdir()) / "infra_sla_spark_warehouse"
    ivy_dir = Path(tempfile.gettempdir()) / "infra_sla_ivy"
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[2]"))
        # UTC fixo: `to_date(event_ts)` e os limites de dia/mês não podem
        # depender do fuso horário da máquina que corre o job.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", str(warehouse_dir))
        .config("spark.jars.ivy", str(ivy_dir))
        # Volumes pequenos (~150 mil linhas): 4 partições em vez das 200 por
        # omissão evitam centenas de tarefas vazias; sem UI para poupar portas.
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )

    # Adiciona os pacotes Delta (delta-spark_2.13) ao classpath do Spark,
    # mantendo os pacotes extra (ex.: driver JDBC do SQL Server).
    builder = configure_spark_with_delta_pip(
        builder, extra_packages=list(requested) or None
    )
    return builder.getOrCreate()
