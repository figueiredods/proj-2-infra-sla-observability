"""Utilitários T-SQL: lotes `GO`, substituição de variáveis e ligações.

O executor é deliberadamente pequeno: aplica scripts idempotentes e corre a
promoção transacional. Não há ORM nem SQL construído dinamicamente a partir
de dados de utilizador.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Final, Mapping, Sequence

from load.config import SqlServerConfig

GO_PATTERN: Final[re.Pattern[str]] = re.compile(r"^\s*GO(?:\s+\d+)?\s*$", re.IGNORECASE)
VARIABLE_PATTERN: Final[re.Pattern[str]] = re.compile(r"\$\((\w+)\)")


class SqlServerError(RuntimeError):
    """Falha ao comunicar com o SQL Server."""


def sql_literal(value: str) -> str:
    """Escapa texto para uso dentro de uma string T-SQL."""
    return value.replace("'", "''")


def split_batches(sql_text: str) -> list[str]:
    """Divide um script nas instruções separadas por linhas `GO`."""
    batches: list[str] = []
    current: list[str] = []
    for line in sql_text.splitlines():
        if GO_PATTERN.match(line):
            statement = "\n".join(current).strip()
            if statement:
                batches.append(statement)
            current = []
        else:
            current.append(line)
    statement = "\n".join(current).strip()
    if statement:
        batches.append(statement)
    return batches


def render_sql(sql_text: str, variables: Mapping[str, str]) -> str:
    """Substitui `$(Nome)` pelas variáveis fornecidas; falha se faltar alguma."""
    missing: set[str] = set()

    def replace(match: re.Match[str]) -> str:
        name = match.group(1)
        if name not in variables:
            missing.add(name)
            return match.group(0)
        return str(variables[name])

    rendered = VARIABLE_PATTERN.sub(replace, sql_text)
    if missing:
        raise KeyError(f"Variáveis SQL não fornecidas: {sorted(missing)}")
    return rendered


def connect(
    config: SqlServerConfig,
    *,
    admin: bool = False,
    database: str | None = None,
    autocommit: bool = False,
):
    """Abre uma ligação pymssql com timeout curto e charset UTF-8."""
    try:
        import pymssql
    except ImportError as exc:  # pragma: no cover - dependência declarada
        raise SqlServerError(
            "pymssql não está instalado; corre `make install`."
        ) from exc

    kwargs = config.admin_kwargs(database) if admin else config.app_kwargs()
    if database is not None:
        kwargs["database"] = database
    try:
        return pymssql.connect(
            **kwargs,
            charset="UTF-8",
            autocommit=autocommit,
            login_timeout=10,
            timeout=60,
        )
    except pymssql.Error as exc:
        raise SqlServerError(f"Falha de ligação ao SQL Server: {exc}") from exc


def describe_error(exc: BaseException) -> str:
    """Texto legível de um erro pymssql, cuja mensagem chega em `bytes` UTF-8."""
    parts = [
        arg.decode("utf-8", errors="replace") if isinstance(arg, bytes) else str(arg)
        for arg in exc.args
    ]
    return " ".join(parts) if parts else str(exc)


def execute_script(connection: Any, sql_text: str) -> int:
    """Executa todos os lotes de um script e devolve o número de lotes."""
    batches = split_batches(sql_text)
    cursor = connection.cursor()
    executed = 0
    for index, batch in enumerate(batches, start=1):
        try:
            cursor.execute(batch)
            executed += 1
        except Exception as exc:  # pymssql.Error sem import rígido
            head = " ".join(batch.split())[:120]
            raise SqlServerError(
                f"Erro no lote {index} ({head}...): {describe_error(exc)}"
            ) from exc
    return executed


def apply_sql_directory(
    connection: Any,
    directory: str | Path,
    variables: Mapping[str, str] | None = None,
) -> list[str]:
    """Aplica os `*.sql` de uma pasta por ordem lexicográfica."""
    applied: list[str] = []
    for path in sorted(Path(directory).glob("*.sql")):
        script = path.read_text(encoding="utf-8")
        if variables is not None:
            script = render_sql(script, variables)
        execute_script(connection, script)
        applied.append(path.name)
    return applied


def fetch_scalar(connection: Any, sql: str, parameters: Sequence[Any] = ()) -> Any:
    cursor = connection.cursor()
    cursor.execute(sql, tuple(parameters))
    row = cursor.fetchone()
    return None if row is None else row[0]


def execute(connection: Any, sql: str, parameters: Sequence[Any] = ()) -> None:
    cursor = connection.cursor()
    cursor.execute(sql, tuple(parameters))
