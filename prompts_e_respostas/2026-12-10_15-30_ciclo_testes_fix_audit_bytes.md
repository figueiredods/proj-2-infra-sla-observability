# Ciclo autónomo testar → corrigir → re-testar (2026-12-10 15:30)

## Prompt
Atua em loop autónomo de testes e correção: correr `JAVA_HOME=$(/usr/libexec/java_home -v 17) python -m pytest ./tests/ -v` (ou `make test`); se houver falhas, analisar traceback, corrigir em `src/`, `sql/` ou `tests/`, re-executar; repetir até 100 % verde; apresentar resumo conciso das correções.

## Iteração 1 — suíte local
`pytest ./tests/`: 97 passed, 4 skipped (integração SQL Server desativada sem `MSSQL_TEST=1`). Sem falhas locais.

## Iteração 2 — CI run 48571846397 (commit 93c1861)
A correção 8117 resolveu o DDL das views; o job `Integração com SQL Server` passou a falhar só em:
`test_forced_failure_rolls_back` → `assert int(failed) >= 1` (0 linhas em `gold.load_audit` com `error_message LIKE N'%Falha forçada%'`).

### Causa
O pymssql devolve `exc.args = (50003, b'Falha for\xc3\xa7ada: ...')`. `execute_script` usava `str(exc)`, pelo que o texto gravado em `load_audit` era o repr de bytes (`b'Falha for\xc3\xa7ada'`) e o `LIKE` nunca casava. O `pytest.raises(..., match="...|Erro")` mascarava o problema por casar em "Erro".
Confirmado no SQL Server local: linha da execução sem correção = `(50003, b'Falha fo...`; com correção = `50003 Falha forçada...`.

### Correção
- `src/load/sqlserver.py`: nova `describe_error(exc)` que descodifica argumentos `bytes` em UTF-8; `execute_script` usa-a na mensagem do `SqlServerError`.
- `tests/test_sql_generation.py`: `test_pymssql_byte_messages_are_decoded_for_audit` (sem servidor, cursor falso).

## Validação final
- `pytest ./tests/`: **98 passed, 4 skipped**.
- Integração local (Docker `infra_sla_sqlserver`, `MSSQL_TEST=1`): **4/4 passed**.
- Nota: `.env` local só tem `MSSQL_SA_PASSWORD`; para correr `make test-sql` é preciso definir também `MSSQL_ADMIN_PASSWORD` e `MSSQL_APP_PASSWORD` (ver `.env.example`).
- Nota: `test_forced_failure_rolls_back` não filtra por `run_id`, logo linhas antigas em `load_audit` podem dar falso positivo local (o CI usa base limpa).
- Sem commit/push (não pedido).
