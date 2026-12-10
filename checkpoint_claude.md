# CHECKPOINT CLAUDE — infra-sla-observability (2026-12-10)

## 1. Objetivo atual
Projeto #2 de portfólio (`figueiredods`): pipeline Medallion de SLA sintético (Bronze CSV → Silver PySpark/Delta → Gold Delta → SQL Server T-SQL → Power BI). M3 técnica **concluída**; falta publicar (commit/push, CI real, Power BI, perfil, LinkedIn).

## 2. Decisões validadas
- Invariantes: `eligible_min + maintenance_min = 1440` por equipamento/dia; downtime diário = mensal = soma dos episódios. Verificadas em Python, `CHECK` T-SQL e no export Power BI (aborta se falhar).
- Falha = episódio consolidado (`fact_outage_episode`), não incidente bruto. MTBF nas views conta episódios por mês de início; MTTR por mês de fim (fim 00:00 do dia 1 → mês anterior), sem censurados.
- `vw_penalties` replica `gold/penalties.py`: `>= meta` → faixa 4 (0 %); abaixo → `COALESCE(min/max, meta)`; expõe `is_penalty_consistent`.
- Carga: staging JDBC + `promote.sql` numa transação `XACT_ABORT ON`; apagar factos antes de dimensões, inserir dimensões antes de factos; login sem `sa`.
- Power BI Web: via CSV (`make export-pbi` → `dashboard/powerbi/`); Desktop/gateway via views `gold.vw_*`.
- Java: Spark 4 exige 17/21. Shell tem sdkman com Java 25 → `Makefile` fixa `JAVA_HOME` no 17. Correr testes com `make test`.

## 3. Estado dos artefactos
- Testes (`make test`): **98 passed, 4 skipped**; integração local `MSSQL_TEST=1` (Docker): **4/4 passed** (4 = integração SQL Server, sem Docker local).
- Seed 42: disponibilidade 99,7804 %; 73 episódios (72 terminados); MTTR 259,2 min; cobertura 98,81 %; 6/40 site/mês em breach; 700,00 EUR de penalidades; downtime 18 960 min em todos os grãos.
- Alterados 2026-12-10: views 20/30/50, `src/export/powerbi_export.py` (novo), `tests/test_powerbi_export.py` (novo), `tests/test_sql_assets.py` (+2), `Makefile`, `README.md` (premium), `dashboard/powerbi/*`.
- Relatório + bloco perfil GitHub + post LinkedIn: `./prompts_e_respostas/2026-12-10_conclusao_m3_github_linkedin.md`.
- Git: `main` com remote; CI run 48566400995 falhou na integração SQL Server (erro 8117: `MAX()` sobre `bit` em `vw_sla_site_monthly`). Corrigido com `CAST(... AS tinyint)` + teste estático; relatório `./prompts_e_respostas/2026-12-10_14-50_fix_ci_sqlserver_bit_max.md`.

- 2026-12-10 16:14: docstrings/type hints/comentários em src, tests e sql (AST sem alterações de lógica), `GUIA_APRENDIZAGEM_CODIGO.md`, `CV_Daniel_Figueiredo_Axians.md` (sem dados de contacto pessoais), `~/Documents/AI_Shared/carreira/perfil_mestre.md` atualizado com a M3. Relatório `./prompts_e_respostas/2026-12-10_16-14_documentacao_pedagogica_perfil_cv_axians.md`.

## 4. Próximos passos exatos
1. ✅ CI verde no run 48581108125 (commit 831007d): integração SQL Server + Silver. Repo: `figueiredods/proj-2-infra-sla-observability`.
2. Confirmar job CI `Integração com SQL Server` (os 4 testes skipped); trocar badge pytest estático pelo badge do workflow.
3. Construir relatório Power BI Web com `dashboard/powerbi/*.csv`; print para README/post.
4. Colar bloco da secção 4 do relatório no `figueiredods/figueiredods`.
5. Publicar o post LinkedIn (secção 5) após 1-3.
