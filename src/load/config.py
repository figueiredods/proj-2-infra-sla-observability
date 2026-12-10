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
    """Carrega um `.env` simples sem sobrepor variáveis já definidas.

    Suporta linhas `CHAVE=valor`, prefixo `export `, comentários `#` e valores
    entre aspas. Usa `os.environ.setdefault`: o ambiente real (ex.: secrets do
    CI) tem sempre prioridade sobre o ficheiro local.

    Args:
        path: Caminho do ficheiro `.env`. Se não existir, nada acontece.
    """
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
        # Remove aspas envolventes apenas quando abrem e fecham com o mesmo
        # caráter (`"x"` ou `'x'`); aspas internas ficam intactas.
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        if key:
            os.environ.setdefault(key, value)


def parse_bool(value: str | bool | None, default: bool = False) -> bool:
    """Interpreta texto de variáveis de ambiente como booleano.

    Args:
        value: Texto (`"1"`, `"true"`, `"yes"`, `"y"`, `"on"`), booleano ou `None`.
        default: Valor a devolver quando `value` é `None` ou vazio.

    Returns:
        `True` para os textos afirmativos reconhecidos; `False` para os
        restantes; `default` quando não há valor.
    """
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    text = value.strip()
    if not text:
        return default
    return text.lower() in {"1", "true", "yes", "y", "on"}


def _identifier(env: Mapping[str, str], name: str, default: str) -> str:
    """Lê um identificador SQL (base, login) e valida-o contra injeção.

    Os identificadores entram em DDL (`CREATE LOGIN [$(AppLogin)]`), onde não
    há parâmetros; por isso só se aceitam letras, dígitos e `_`.

    Args:
        env: Mapeamento de variáveis de ambiente.
        name: Nome da variável (ex.: `MSSQL_APP_USER`).
        default: Valor usado se a variável estiver ausente ou vazia.

    Returns:
        O identificador validado, sem espaços nas pontas.

    Raises:
        ConfigError: Se o valor tiver carateres fora de `[A-Za-z0-9_]`.
    """
    value = (env.get(name) or default).strip()
    if not IDENTIFIER_PATTERN.match(value):
        raise ConfigError(
            f"{name} inválido: use letras, números e underscore (começar por letra)."
        )
    return value


@dataclass(frozen=True)
class SqlServerConfig:
    """Ligação e credenciais do armazém.

    Imutável (`frozen=True`) para que a configuração lida no arranque não seja
    alterada a meio da carga.

    Attributes:
        host: Servidor SQL Server.
        port: Porta TCP (1433 por omissão).
        database: Base de dados do armazém.
        admin_user: Login administrador, só para DDL.
        admin_password: Password do administrador.
        app_user: Login de aplicação usado na carga e promoção.
        app_password: Password do login de aplicação.
        trust_server_certificate: Aceitar certificado autoassinado (só local).
        jdbc_version: Versão do driver `mssql-jdbc` usado pelo Spark.
    """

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
        """Verdadeiro se o servidor for `localhost`/`127.0.0.1`/`::1`."""
        return self.host.strip().lower() in LOCAL_HOSTS

    @property
    def jdbc_url(self) -> str:
        """URL JDBC usado pelo Spark para escrever no schema `stg`.

        `encrypt=true` é sempre pedido; o certificado só é aceite sem
        validação quando `trust_server_certificate` estiver ativo.
        """
        trust = "true" if self.trust_server_certificate else "false"
        return (
            f"jdbc:sqlserver://{self.host}:{self.port};"
            f"databaseName={self.database};"
            f"encrypt=true;trustServerCertificate={trust};loginTimeout=10"
        )

    @property
    def jdbc_package(self) -> str:
        """Coordenadas Maven do driver JDBC (`.jre11`, compatível com Java 17)."""
        return f"com.microsoft.sqlserver:mssql-jdbc:{self.jdbc_version}.jre11"

    def admin_kwargs(self, database: str | None = None) -> dict:
        """Argumentos de `pymssql.connect` para o login administrador.

        Args:
            database: Base alternativa (ex.: `master` para criar a base).

        Returns:
            Dicionário `server`, `port`, `user`, `password`, `database`.
        """
        return {
            "server": self.host,
            "port": self.port,
            "user": self.admin_user,
            "password": self.admin_password,
            "database": database or self.database,
        }

    def app_kwargs(self) -> dict:
        """Argumentos de `pymssql.connect` para o login de aplicação.

        Returns:
            Dicionário `server`, `port`, `user`, `password`, `database`.
        """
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
        """Constrói a configuração a partir de `MSSQL_*`.

        Args:
            env: Mapeamento explícito (útil em testes). Se `None`, lê o
                `.env` (quando existe) e depois `os.environ`.
            env_file: Ficheiro `.env` a carregar quando `env` é `None`.

        Returns:
            Configuração validada.

        Raises:
            ConfigError: Se faltar uma password, a porta não for numérica ou
                um identificador for inválido.
        """
        if env is None:
            if env_file is not None:
                load_env_file(env_file)
            env = os.environ

        def required(name: str) -> str:
            """Lê uma variável obrigatória (passwords) ou lança `ConfigError`."""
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

        # Segurança por omissão: confiar num certificado autoassinado só é
        # permitido em servidores locais (Docker). Num host remoto o valor de
        # MSSQL_TRUST_SERVER_CERTIFICATE é ignorado e o certificado é validado.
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
