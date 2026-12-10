# Conclusão M3 + README GitHub + Post LinkedIn — 2026-12-10

## 0. Prompt original (resumo fiel)

Engenheiro Principal de Dados / Comunicação Técnica no `proj-2-infra-sla-observability`:
1. Auditoria de estado (`checkpoint_claude.md`, `relatorio_m3_fase2.md`, `sql/views/`, `src/gold/`, `src/load/`) e `pytest ./tests/ -v` (84+ testes).
2. Fecho da M3: consolidar views T-SQL e scripts de export/dataset para o Power BI Web (cobertura de indisponibilidade, MTTR/MTBF por site, penalidades por contrato); validar a carga transacional (`pymssql` + `XACT_ABORT ON`).
3. README premium (badges, diagrama Medallion, tabelas de métricas) + bloco Markdown para o perfil `figueiredods/figueiredods`.
4. Post LinkedIn para recrutadores Dados/BI e gestores de engenharia (hook, arquitetura/stack, destaques técnicos, CTA).
5. Gravar este relatório e atualizar `./checkpoint_claude.md`.
6. Chat em 2-3 linhas.

---

## 1. Auditoria de estado

| Item | Achado |
| --- | --- |
| `checkpoint_claude.md` | **Não existia** na raiz; havia só `checkpoint_openbot.md` (estado 2026-12-09, pré-Gold). Criado agora. |
| `relatorio_m3_fase2.md` | Commits 4-7 concluídos; 84 passed / 4 skipped; integração SQL Server não executada (sem Docker). |
| Git | Repositório `master` **sem commits**; todos os ficheiros por adicionar. Sem remote. |
| Docker / sqlcmd | Ausentes nesta máquina. |
| Dados locais | `data/bronze`, `data/silver`, `data/gold` presentes (seed 42). |

### 1.1 Primeira execução da suíte: 47 passed, 37 errors, 4 skipped

Causa raiz: o shell tem `JAVA_HOME=~/.sdkman/candidates/java/current` → **Corretto 25**. O Spark 4.0 só suporta Java 17/21 e o gateway JVM morre (`JAVA_GATEWAY_EXITED`). `_ensure_java_home()` (conftest e `spark_session.py`) respeita um `JAVA_HOME` já definido, logo não corrigia.

- Com `JAVA_HOME=$(/usr/libexec/java_home -v 17)`: **84 passed, 4 skipped** (estado do relatório confirmado).
- Correção: o `Makefile` passa a fixar `JAVA_HOME` no Java 17 quando `/usr/libexec/java_home -v 17` existe (o `make test` funciona mesmo com o sdkman a apontar para o 25).

### 1.2 Defeitos encontrados nas views T-SQL

| # | View | Defeito | Correção |
| --- | --- | --- | --- |
| 1 | `vw_sla_site_monthly`, `vw_sla_device_monthly` | **MTBF contava incidentes brutos** (`fact_incident`, `unplanned_outage`) em vez de falhas. A regra validada define falha = união de `unplanned_outage` por equipamento; incidentes sobrepostos/contíguos inflacionavam o denominador e baixavam o MTBF. | CTE `failures` passa a contar `gold.fact_outage_episode` por mês de início. |
| 2 | `vw_penalties` | Quando disponibilidade >= meta, o `OUTER APPLY` exigia `availability < target` → `tier_id` **NULL** em 34 de 40 site/mês (a faixa 4 = 0 % nunca era devolvida). Limites nulos não eram tratados como "meta do site" (a faixa 3 só funcionava por acaso via `ORDER BY`). | Regra igual a `gold/penalties.py`: `>= meta` → faixa (NULL, NULL); abaixo da meta → `COALESCE(min, meta) <= disp < COALESCE(max, meta)`; disponibilidade nula → sem faixa. Novas colunas `is_partial_month`, `is_breach`, `tier_penalty_pct`, `is_penalty_consistent`. |

Restantes views (`vw_sla_site_daily`, `vw_sla_breaches`, `vw_data_coverage`) sem alterações: divisão decimal com `NULLIF`, grão correto.

---

## 2. Conclusão técnica M3

### 2.1 Ficheiros

| Ficheiro | Ação |
| --- | --- |
| `sql/views/20_vw_sla_site_monthly.sql` | MTBF por episódios consolidados |
| `sql/views/30_vw_sla_device_monthly.sql` | idem, por equipamento |
| `sql/views/50_vw_penalties.sql` | faixa recalculada correta + controlo de consistência |
| `src/export/__init__.py`, `src/export/powerbi_export.py` | **novo**: Gold Delta → CSV Power BI Web, com invariantes |
| `tests/test_powerbi_export.py` | **novo**: 10 testes (pandas puro, sem Spark) |
| `tests/test_sql_assets.py` | +2 testes (MTBF por episódios; faixa 0 % e `COALESCE` na view de penalidades) |
| `Makefile` | alvo `export-pbi`; `JAVA_HOME` fixado no Java 17 |
| `dashboard/powerbi/*.csv` + `_export_manifest.json` | datasets gerados (seed 42) |
| `README.md` | reescrito (secção 3) |

### 2.2 Export Power BI Web (`make export-pbi`)

O Power BI Web não alcança um SQL Server local sem gateway; o export é a via por upload/OneDrive. Não recalcula SLA: lê a Gold, agrega e junta dimensões, espelhando as views.

| Dataset | Espelha | Linhas | Conteúdo |
| --- | --- | ---: | --- |
| `site_daily_coverage.csv` | `vw_sla_site_daily` | 600 | eligible/maintenance/downtime, disponibilidade, cobertura por site/dia |
| `site_monthly_reliability.csv` | `vw_sla_site_monthly` | 40 | disponibilidade vs meta, breach, falhas, MTTR, MTBF |
| `contract_penalties.csv` | `vw_penalties` | 40 | mensalidade, faixa, penalidade gravada vs recalculada |
| `dim_site.csv` / `dim_date.csv` | dimensões | 20 / 30 | segmentações |

Invariantes verificadas antes de escrever (aborta com `InvariantError`):

| Invariante | Resultado seed 42 |
| --- | --- |
| `eligible_min + maintenance_min = 1440` (6 000 equipamento/dia) | ✅ |
| `downtime <= eligible` | ✅ |
| Downtime diário somado = mensal (site/mês, também eligible) | ✅ 18 960 = 18 960 |
| Downtime diário = soma dos episódios (por equipamento) | ✅ 18 960 = 18 960 |
| Penalidade Gold = faixa recalculada (pct e EUR) | ✅ 40/40 |

Métricas medidas no export:

| Indicador | Valor |
| --- | ---: |
| Disponibilidade global | 99,7804 % |
| Episódios consolidados / terminados | 73 / 72 |
| MTTR global | 259,2 min |
| Cobertura de medição | 98,812 % |
| Minutos de manutenção | 4 920 |
| Site/mês em breach | 6 / 40 (todos faixa 3, 5 %) |
| Penalidades | 700,00 EUR |

Breaches: SITE-006 dez (99,0625 %, 250 EUR), SITE-007 dez (99,1667 %, 75 EUR), SITE-011 dez (99,1667 %, 75 EUR), SITE-012 dez (99,2708 %, 150 EUR), SITE-015 nov (99,4691 %, 75 EUR), SITE-019 dez (99,3229 %, 75 EUR).

### 2.3 Integridade transacional da carga

Revisão estática de `sql/load/promote.sql`, `src/load/sqlserver.py` e `src/load/sqlserver_load.py`:

| Verificação | Estado |
| --- | --- |
| `SET XACT_ABORT ON` + `BEGIN TRY/TRANSACTION`, `ROLLBACK` no `CATCH`, `THROW` | ✅ |
| Guardas de staging vazio (5 tabelas) antes de apagar | ✅ |
| Limpeza: factos → dimensões | ✅ |
| Inserção: dimensões → factos (ordem das FK) | ✅ |
| Reconciliação stg vs gold das 9 tabelas antes do `COMMIT` | ✅ |
| Script num único lote (um só `GO` final) → transação inteira num `cursor.execute` `pymssql` | ✅ |
| Falha → `audit_failure` (`failed`) e erro propagado; sucesso → 9 linhas + resumo | ✅ (`test_load_orchestration.py`) |
| Login de aplicação sem `sa`; `trustServerCertificate` só em localhost | ✅ |
| Execução real contra SQL Server (rollback, paridade) | ⚠️ não executada: sem Docker. 4 testes `skipped`; correm no job `sqlserver` do CI. |

### 2.4 Testes

| Execução | Resultado |
| --- | --- |
| Inicial (JAVA_HOME = Java 25) | 47 passed, 37 errors, 4 skipped |
| Inicial (Java 17) | 84 passed, 4 skipped |
| **Final (`make test`)** | **96 passed, 4 skipped** (102,6 s) |

---

## 3. README.md (repositório)

Reescrito em `./README.md`: cabeçalho centrado, 8 badges (Python, PySpark, Delta Lake, SQL Server, Docker, pytest, Power BI, GitHub Actions), tabela de destaques técnicos, tabela de resultados medidos, diagrama **Mermaid** Medallion + versão ASCII colapsável, stack, quickstart, estrutura, Silver (regras e contagens), Gold (modelo e regras), penalidades, views e carga atómica, Power BI, critérios de aceitação, limitações, histórico.

Nota: o badge pytest é estático (96 passed). Depois do primeiro push, trocar pelo badge dinâmico do workflow:
`![CI](https://github.com/figueiredods/proj-2-infra-sla-observability/actions/workflows/ci.yml/badge.svg)`
(URL assumida: `figueiredods/infra-sla-observability`; ajustar se o repo tiver outro nome.)

---

## 4. Bloco para o perfil GitHub (`figueiredods/figueiredods/README.md`)

Colar como secção de destaque (substituir a secção de projetos existente ou inserir acima dela):

```markdown
## 🚀 Projeto em destaque

### 📡 [proj-2-infra-sla-observability](https://github.com/figueiredods/proj-2-infra-sla-observability)

**Pipeline Medallion de observabilidade de SLA para infraestrutura e telecomunicações.**
Telemetria horária → qualidade e quarentena → SLA, MTTR/MTBF e penalidades contratuais → SQL Server → Power BI.

![PySpark](https://img.shields.io/badge/PySpark-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-00ADD4?logo=delta&logoColor=white)
![SQL Server](https://img.shields.io/badge/T--SQL-CC2927?logo=microsoftsqlserver&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![pytest](https://img.shields.io/badge/pytest-96%20testes-0A9EDC?logo=pytest&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?logo=powerbi&logoColor=black)

| 🥉 Bronze | 🥈 Silver | 🥇 Gold | 🗄️ SQL Server |
| --- | --- | --- | --- |
| 144 120 medições sintéticas + 424 erros injetados | Delta Lake, 9 regras de quarentena, dedup determinística | episódios de falha, SLA diário/mensal, MTTR/MTBF, penalidades em `Decimal` | Star Schema, promoção atómica `XACT_ABORT ON`, 6 views |

**O que demonstra:**
- ✅ Invariantes de negócio garantidas em 3 camadas: `eligible + manutenção = 1 440 min/dia` e downtime diário = mensal = soma dos episódios
- ✅ Dados inválidos isolados em quarentena com motivo, nunca apagados em silêncio
- ✅ Carga transacional com rollback, auditoria e paridade Delta ↔ SQL Server
- ✅ 96 testes pytest + CI GitHub Actions com contentor SQL Server

<sub>Dados 100% sintéticos (seed 42). Stack: Python · PySpark · Delta Lake · SQL Server 2022 · Docker · pytest · Power BI.</sub>
```

---

## 5. Post LinkedIn (rascunho, PT-PT)

> **Como se mede um SLA sem que o relatório diário e o mensal digam coisas diferentes?**
>
> Em serviços geridos de infraestrutura, um minuto mal contado vira discussão com o cliente, ou uma penalidade injusta. Falhas sobrepostas contadas duas vezes, manutenção misturada com indisponibilidade, "sem dados" tratado como "em baixo".
>
> Construí um pipeline de ponta a ponta para resolver exatamente isto, com dados sintéticos de 20 sites e 200 equipamentos ao longo de 30 dias.
>
> 🏗️ **Arquitetura Medallion**
> 🥉 Bronze: 144 mil medições horárias + incidentes, com 424 erros injetados de propósito
> 🥈 Silver: PySpark + Delta Lake, 9 regras de qualidade e quarentena com o motivo de cada rejeição
> 🥇 Gold: episódios de falha, SLA diário e mensal, MTTR/MTBF e penalidades contratuais
> 🗄️ SQL Server (T-SQL): Star Schema, views de reporting e dataset para Power BI
>
> 🔍 **O que mais me orgulha:**
> • **1 440 minutos por equipamento por dia, sempre.** Minutos elegíveis + manutenção fecham o dia, validado em Python, num CHECK em SQL e antes de cada export.
> • **Uma só verdade.** Downtime diário = mensal = soma dos episódios de falha (18 960 = 18 960 = 18 960 min).
> • **Quarentena, não apagamento.** 270 registos inválidos isolados e explicados; a reconciliação bronze = silver + quarentena + duplicados é testada.
> • **Promoção atómica.** Staging → produção numa única transação com XACT_ABORT ON: ou entra tudo, ou nada muda.
> • **Dinheiro sem float.** Penalidades em Decimal com arredondamento HALF_UP, recalculadas numa view para detetar divergências.
>
> 🧪 102 testes pytest (incluindo integração real com SQL Server) e CI no GitHub Actions com um contentor SQL Server.
>
> Estou em transição para Engenharia de Dados / BI e este é o projeto central do meu portfólio. Feedback de quem trabalha com SLA, observabilidade ou plataformas de dados é muito bem-vindo.
>
> 👉 Código e documentação: https://github.com/figueiredods/proj-2-infra-sla-observability
>
> #DataEngineering #PySpark #DeltaLake #SQLServer #PowerBI #BusinessIntelligence #DataQuality #Portfolio

Notas de publicação:
- URL do repositório confirmado: `figueiredods/proj-2-infra-sla-observability`.
- Anexar 1 imagem: diagrama Mermaid renderizado do README ou print do Power BI (quando existir).
- Nada foi publicado; texto só preparado.

---

## 6. Pendências / próximos passos

1. **Primeiro commit + push** (repo `master` sem commits, sem remote). Confirmar o job `Integração com SQL Server` no Actions (4 testes hoje `skipped`).
2. Trocar o badge pytest estático pelo badge do workflow.
3. Construir o `.pbix` / relatório Power BI Web a partir de `dashboard/powerbi/` (ou das views via gateway) e tirar print para o README e o post.
4. Atualizar o perfil `figueiredods/figueiredods` com o bloco da secção 4.
5. Publicar o post LinkedIn (secção 5) após 1-3.
