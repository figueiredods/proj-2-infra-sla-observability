"""Configuração da carga para SQL Server a partir de variáveis de ambiente.

As credenciais nunca ficam no código nem em ficheiros versionados: são lidas
de `MSSQL_*` (ambiente ou `.env` local, ignorado pelo Git). O login
administrador só é usado para criar a base, os schemas e o login de aplicação;
a carga e a promoção usam o login de aplicação.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Mapping

ROOT: Final[Path] = Path(__file__).resolve().parents[2]
DEFAULT_ENV_FILE: Final[Path] = ROOT / ".env"
LOCAL_HOSTS: Final[frozenset[str]] = frozenset({"127.0.0.1", "localhost", "::1"})
DEFAULT_JDBC_VERSION: Final[str] = "12.8.1"
IDENTIFIER_PATTERN: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class ConfigError(ValueError):
    """Configuração em falta ou inválida."""


def load_env_file(path: str | Path = DEFAULT_ENV_FILE) -> None:
    """Carrega um `.env` simples sem sobrepor variáveis já definidas."""
    env_path = Path(path)
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        if line.startswith("export "):
            line = line[len("export ") :]
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        if key:
            os.environ.setdefault(key, value)


def parse_bool(value: str | bool | None, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    text = value.strip()
    if not text:
        return default
    return text.lower() in {"1", "true", "yes", "y", "on"}


def _identifier(env: Mapping[str, str], name: str, default: str) -> str:
    value = (env.get(name) or default).strip()
    if not IDENTIFIER_PATTERN.match(value):
        raise ConfigError(
            f"{name} inválido: use letras, números e underscore (começar por letra)."
        )
    return value


@dataclass(frozen=True)
class SqlServerConfig:
    """Ligação e credenciais do armazém."""

    host: str
    port: int
    database: str
    admin_user: str
    admin_password: str
    app_user: str
    app_password: str
    trust_server_certificate: bool
    jdbc_version: str = DEFAULT_JDBC_VERSION

    @property
    def is_local(self) -> bool:
        return self.host.strip().lower() in LOCAL_HOSTS

    @property
    def jdbc_url(self) -> str:
        trust = "true" if self.trust_server_certificate else "false"
        return (
            f"jdbc:sqlserver://{self.host}:{self.port};"
            f"databaseName={self.database};"
            f"encrypt=true;trustServerCertificate={trust};loginTimeout=10"
        )

    @property
    def jdbc_package(self) -> str:
        return f"com.microsoft.sqlserver:mssql-jdbc:{self.jdbc_version}.jre11"

    def admin_kwargs(self, database: str | None = None) -> dict:
        return {
            "server": self.host,
            "port": self.port,
            "user": self.admin_user,
            "password": self.admin_password,
            "database": database or self.database,
        }

    def app_kwargs(self) -> dict:
        return {
            "server": self.host,
            "port": self.port,
            "user": self.app_user,
            "password": self.app_password,
            "database": self.database,
        }

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str] | None = None,
        env_file: str | Path | None = DEFAULT_ENV_FILE,
    ) -> "SqlServerConfig":
        if env is None:
            if env_file is not None:
                load_env_file(env_file)
            env = os.environ

        def required(name: str) -> str:
            value = (env.get(name) or "").strip()
            if not value:
                raise ConfigError(f"Variável de ambiente obrigatória em falta: {name}")
            return value

        host = (env.get("MSSQL_HOST") or "127.0.0.1").strip()
        port_text = (env.get("MSSQL_PORT") or "1433").strip()
        try:
            port = int(port_text)
        except ValueError as exc:
            raise ConfigError(f"MSSQL_PORT inválido: {port_text!r}") from exc

        is_local = host.lower() in LOCAL_HOSTS
        trust = is_local and parse_bool(
            env.get("MSSQL_TRUST_SERVER_CERTIFICATE"), default=True
        )

        return cls(
            host=host,
            port=port,
            database=_identifier(env, "MSSQL_DATABASE", "infra_sla"),
            admin_user=_identifier(env, "MSSQL_ADMIN_USER", "sa"),
            admin_password=required("MSSQL_ADMIN_PASSWORD"),
            app_user=_identifier(env, "MSSQL_APP_USER", "infra_sla_app"),
            app_password=required("MSSQL_APP_PASSWORD"),
            trust_server_certificate=trust,
            jdbc_version=(env.get("MSSQL_JDBC_VERSION") or DEFAULT_JDBC_VERSION).strip(),
        )
