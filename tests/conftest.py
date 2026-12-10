"""Fixtures partilhadas da suite de testes."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))


def _ensure_java_home() -> None:
    """Usa Java 17 quando disponível (versão suportada pelo Spark 4)."""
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


@pytest.fixture(scope="session")
def spark():
    """SparkSession partilhada e configurada para Delta Lake."""
    _ensure_java_home()
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

    from transform.spark_session import get_spark_session

    session = get_spark_session(app_name="infra-sla-tests")
    yield session
    session.stop()
