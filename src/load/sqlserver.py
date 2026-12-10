"""Utilitários T-SQL: lotes `GO`, substituição de variáveis e ligações.

O executor é deliberadamente pequeno: aplica scripts idempotentes e corre a
promoção transacional. Não há ORM nem SQL construído dinamicamente a partir
de dados de utilizador.

Conceitos-chave para quem lê o código pela primeira vez:

- `GO` não é T-SQL: é um separador de lotes do `sqlcmd`/SSMS. O driver
  `pymssql` envia texto diretamente ao servidor, por isso o script tem de ser
  partido em lotes do lado do cliente (`split_batches`).
- `$(Nome)` é a sintaxe de variáveis do `sqlcmd`. Replicamos esse contrato em
  `render_sql` para que os mesmos ficheiros `.sql` corram no `sqlcmd` e aqui.
- As mensagens de erro do `pymssql` chegam como `bytes`; `describe_error`
  descodifica-as para que a auditoria e os logs fiquem legíveis.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any, Final, Mapping, Sequence

from load.config import SqlServerConfig

# `GO` sozinho na linha, opcionalmente com contador (`GO 5`), sem distinguir
# maiúsculas. `^...$` garante que um `GO` dentro de texto não parte o lote.
GO_PATTERN: Final[re.Pattern[str]] = re.compile(r"^\s*GO(?:\s+\d+)?\s*$", re.IGNORECASE)
# Variáveis no estilo sqlcmd: `$(AppLogin)` -> grupo 1 = `AppLogin`.
VARIABLE_PATTERN: Final[re.Pattern[str]] = re.compile(r"\$\((\w+)\)")


class SqlServerError(RuntimeError):
    """Falha ao comunicar com o SQL Server.

    Envolve os erros do driver (`pymssql.Error`) numa exceção do projeto, para
    que os chamadores não dependam do import do driver.
    """


def sql_literal(value: str) -> str:
    """Escapa texto para uso dentro de uma string T-SQL.

    Em T-SQL uma plica dentro de um literal escreve-se duplicada (`''`). Só é
    usado para valores de configuração (ex.: a password do login de aplicação
    no DDL), nunca para dados de utilizador.

    Args:
        value: Texto a inserir entre plicas num script T-SQL.

    Returns:
        O texto com cada `'` substituída por `''`.
    """
    return value.replace("'", "''")


def split_batches(sql_text: str) -> list[str]:
    """Divide um script nas instruções separadas por linhas `GO`.

    Args:
        sql_text: Conteúdo completo de um ficheiro `.sql`.

    Returns:
        Lista de lotes não vazios, pela ordem do ficheiro, sem as linhas `GO`.
    """
    batches: list[str] = []
    current: list[str] = []
    for line in sql_text.splitlines():
        if GO_PATTERN.match(line):
            # Fecha o lote acumulado; lotes só com espaços são ignorados.
            statement = "\n".join(current).strip()
            if statement:
                batches.append(statement)
            current = []
        else:
            current.append(line)
    # O último lote não precisa de terminar em `GO`.
    statement = "\n".join(current).strip()
    if statement:
        batches.append(statement)
    return batches


def render_sql(sql_text: str, variables: Mapping[str, str]) -> str:
    """Substitui `$(Nome)` pelas variáveis fornecidas; falha se faltar alguma.

    Args:
        sql_text: Script com marcadores `$(Nome)` no estilo sqlcmd.
        variables: Valores por nome de variável.

    Returns:
        O script com todos os marcadores substituídos.

    Raises:
        KeyError: Se o script usar uma variável que não está em `variables`.
            Falhar cedo evita enviar `$(Nome)` literal ao servidor.
    """
    missing: set[str] = set()

    def replace(match: re.Match[str]) -> str:
        """Devolve o valor da variável `$(nome)` ou regista-a como em falta."""
        # Recolhe todas as variáveis em falta numa só passagem, para que a
        # mensagem de erro as liste todas de uma vez.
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
) -> Any:
    """Abre uma ligação pymssql com timeout curto e charset UTF-8.

    Args:
        config: Credenciais e endereço do servidor.
        admin: Se verdadeiro, usa o login administrador (só para DDL).
        database: Base de dados a usar em vez da configurada (ex.: `master`).
        autocommit: Se verdadeiro, cada instrução é confirmada de imediato.
            A promoção usa `autocommit=True` porque gere a própria transação
            com `BEGIN TRAN`/`COMMIT` dentro do script.

    Returns:
        Uma ligação `pymssql.Connection` aberta.

    Raises:
        SqlServerError: Se o `pymssql` não estiver instalado ou a ligação falhar.
    """
    try:
        # Import tardio: o módulo pode ser importado (e testado) sem o driver.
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
            # Timeouts curtos: num CI um servidor indisponível deve falhar
            # depressa em vez de bloquear o job.
            login_timeout=10,
            timeout=60,
        )
    except pymssql.Error as exc:
        raise SqlServerError(f"Falha de ligação ao SQL Server: {exc}") from exc


def describe_error(exc: BaseException) -> str:
    """Texto legível de um erro pymssql, cuja mensagem chega em `bytes` UTF-8.

    O `pymssql` levanta erros com `args = (codigo, b"mensagem...")`. Um
    `str(exc)` direto produz `b'...'` com escapes (`\\xc3\\xa7`), ilegível
    na auditoria e, pior, capaz de rebentar ao ser inserido numa coluna
    `NVARCHAR`. Por isso cada argumento em `bytes` é descodificado com
    `errors="replace"`: um byte inválido vira `�` em vez de lançar
    `UnicodeDecodeError` e esconder o erro original.

    Args:
        exc: Exceção levantada pelo driver (ou qualquer outra).

    Returns:
        Os argumentos da exceção como texto, separados por espaço; se a
        exceção não tiver argumentos, `str(exc)`.
    """
    parts = [
        # bytes -> str tolerante; outros tipos (ex.: código numérico) via str().
        arg.decode("utf-8", errors="replace") if isinstance(arg, bytes) else str(arg)
        for arg in exc.args
    ]
    return " ".join(parts) if parts else str(exc)


def execute_script(connection: Any, sql_text: str) -> int:
    """Executa todos os lotes de um script e devolve o número de lotes.

    Args:
        connection: Ligação pymssql aberta.
        sql_text: Script completo, possivelmente com separadores `GO`.

    Returns:
        Número de lotes executados com sucesso.

    Raises:
        SqlServerError: No primeiro lote que falhar, com o índice do lote, os
            primeiros 120 caracteres do SQL e a mensagem do servidor já
            descodificada.
    """
    batches = split_batches(sql_text)
    cursor = connection.cursor()
    executed = 0
    for index, batch in enumerate(batches, start=1):
        try:
            cursor.execute(batch)
            executed += 1
        except Exception as exc:  # pymssql.Error sem import rígido
            # Normaliza espaços para a pré-visualização caber numa linha.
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
    """Aplica os `*.sql` de uma pasta por ordem lexicográfica.

    A ordem é garantida pelo prefixo numérico dos ficheiros (`00_`, `10_`,
    `20_`...): base de dados antes de dimensões, dimensões antes de factos.

    Args:
        connection: Ligação pymssql aberta.
        directory: Pasta com os scripts.
        variables: Variáveis sqlcmd a substituir; `None` não substitui nada.

    Returns:
        Nomes dos ficheiros aplicados, pela ordem de execução.

    Raises:
        KeyError: Se faltar uma variável usada num script.
        SqlServerError: Se algum lote falhar.
    """
    applied: list[str] = []
    for path in sorted(Path(directory).glob("*.sql")):
        script = path.read_text(encoding="utf-8")
        if variables is not None:
            script = render_sql(script, variables)
        execute_script(connection, script)
        applied.append(path.name)
    return applied


def fetch_scalar(connection: Any, sql: str, parameters: Sequence[Any] = ()) -> Any:
    """Executa uma consulta parametrizada e devolve a primeira coluna da primeira linha.

    Args:
        connection: Ligação pymssql aberta.
        sql: Consulta com marcadores `%s`.
        parameters: Valores dos marcadores (passados ao driver, nunca
            concatenados no SQL).

    Returns:
        O valor escalar, ou `None` se a consulta não devolver linhas.
    """
    cursor = connection.cursor()
    cursor.execute(sql, tuple(parameters))
    row = cursor.fetchone()
    return None if row is None else row[0]


def execute(connection: Any, sql: str, parameters: Sequence[Any] = ()) -> None:
    """Executa uma instrução parametrizada sem devolver resultados.

    Args:
        connection: Ligação pymssql aberta.
        sql: Instrução com marcadores `%s`.
        parameters: Valores dos marcadores.
    """
    cursor = connection.cursor()
    cursor.execute(sql, tuple(parameters))
