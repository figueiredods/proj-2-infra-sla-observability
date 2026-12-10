# Documentação pedagógica, perfil mestre e CV Axians (2026-12-10 16:14)

## Prompt (resumo do pedido original)
Fases 1 a 4: (1) docstrings Google Style, type hints e comentários explicativos em
`src/`, `tests/` e `sql/`, e `GUIA_APRENDIZAGEM_CODIGO.md`; (2) atualizar
`perfil_mestre.md` com a M3; (3) `CV_Daniel_Figueiredo_Axians.md`; (4) `git add .`,
commit `docs: add pedagogical code comments, learning guide, updated master profile,
and Axians tailored CV` e push, sem voltar a correr a suíte completa.

## Resposta / relatório
### Fase 1
- Retomado trabalho parcial (29 ficheiros já com docstrings). Completados:
  `tests/test_silver_job.py`, `test_sql_assets.py`, `test_sql_generation.py`,
  `test_sqlserver_integration.py` (docstrings + type hints) e a função interna
  `replace` em `src/load/sqlserver.py`.
- Comentários `--` em `sql/load/promote.sql` (NOCOUNT, XACT_ABORT, @counts, CATCH),
  `sql/ddl/20_facts.sql` (guard reexecutável, PK de episódios, CHECK 1440) e views
  10/20/30/50 (mês do fim com -1 s, censurados fora do MTTR, MAX sobre bit,
  CTE ao grão final sem fan-out, OUTER APPLY TOP (1) com desempate, 100.0 decimal).
- Garantia de não alteração de lógica: comparação de AST HEAD vs. working tree
  sem docstrings, anotações e imports: 0 diferenças em todos os `.py`.
- Validação: `py_compile` em todos os `.py`; testes estáticos SQL
  (`test_sql_assets.py`, `test_sql_generation.py`): 29 passed. Suíte completa não
  reexecutada, por instrução do pedido.
- `GUIA_APRENDIZAGEM_CODIGO.md`: diagrama ASCII Medallion, roteiro de leitura em
  6 passos, decisões técnicas (1440 min, fusão de episódios, bytes pymssql, CTE sem
  fan-out, quarentena Delta), glossário e exercícios.

### Fase 2
- `~/Documents/AI_Shared/carreira/perfil_mestre.md` (fora do repositório, não
  copiado): novo projeto Infra SLA Observability em "Projetos", bloco de bullets
  para CV e competências PySpark/Delta, SQL Server 2022/T-SQL, Docker, GitHub Actions.

### Fase 3
- `CV_Daniel_Figueiredo_Axians.md` na raiz. Repositório público: sem morada,
  telefone, NIF nem e-mail; contacto via LinkedIn e GitHub.

### Fase 4
- Commit e push para `origin/main`.
