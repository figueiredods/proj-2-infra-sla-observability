# Correção CI — job "Integração com SQL Server" (2026-12-10 14:50)

## Prompt
Executa o comando `gh run view --log-failed` na pasta do projeto `proj-2-infra-sla-observability`, analisa a causa exata da falha no job de integração do SQL Server, aplica a correção nos ficheiros locais e faz um novo commit e push.

## Diagnóstico
- Run: 48566400995 (commit fdef898), job `Integração com SQL Server`, 4 erros em `tests/test_sqlserver_integration.py` (fixture `prepared` → `apply_ddl`).
- Erro: `(8117) Operand data type bit is invalid for max operator`, lote 2 de `sql/views/20_vw_sla_site_monthly.sql`.
- Causa: CTE `month_dim` faz `MAX(is_partial_month)`; `gold.dim_date.is_partial_month` é `bit` e SQL Server não aceita MAX/MIN sobre `bit`. Os testes locais não apanharam porque a integração é skipped sem Docker.

## Correção
`sql/views/20_vw_sla_site_monthly.sql`:
```sql
-        MAX(is_partial_month) AS is_partial_month
+        CAST(MAX(CAST(is_partial_month AS tinyint)) AS bit) AS is_partial_month
```
Mantém o tipo `bit` na saída da view (export Power BI e views 40/50 inalterados).

Regressão estática em `tests/test_sql_assets.py`: `test_views_do_not_aggregate_bit_columns_with_max_min` (lê colunas `bit` do DDL e proíbe `MAX/MIN(col)` nas views). Confirmado que falha sem a correção.

## Validação
`make test`: 97 passed, 4 skipped (integração sem Docker local). Validação final da integração fica no CI após push.
