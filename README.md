<div align="center">

# 📡 infra-sla-observability

**Pipeline Medallion de observabilidade de SLA para infraestrutura e telecomunicações**
<br/>Telemetria horária → qualidade e quarentena → SLA, MTTR/MTBF e penalidades → SQL Server → Power BI

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-4.0-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-4.0-00ADD4?logo=delta&logoColor=white)
![SQL Server](https://img.shields.io/badge/SQL%20Server-2022%20%C2%B7%20T--SQL-CC2927?logo=microsoftsqlserver&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)
![pytest](https://img.shields.io/badge/pytest-98%20passed-0A9EDC?logo=pytest&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-Web-F2C811?logo=powerbi&logoColor=black)
![GitHub Actions](https://img.shields.io/badge/CI-GitHub%20Actions-2088FF?logo=githubactions&logoColor=white)

</div>

> **Nota de portfólio:** todos os dados são **sintéticos**, gerados por código
> com seed fixa (42). Não representam clientes, redes ou incidentes reais.

---

## 🎯 O problema

Um operador de serviços geridos tem de responder todos os meses, sem margem
para discussão com o cliente:

1. **Os SLAs contratados foram cumpridos**, por site e por equipamento?
2. **Quantos minutos de indisponibilidade** houve, e quanto custam em penalidades?
3. **Onde faltam medições** que possam esconder problemas reais?

Relatórios manuais divergem entre a vista diária e a mensal, contam duas vezes
falhas sobrepostas e misturam "sem dados" com "indisponível". Este projeto
resolve isso com **invariantes verificadas por código, por `CHECK` no SQL e
por testes**.

## ✨ Destaques técnicos

| | Decisão | Porque importa |
| --- | --- | --- |
| 🧮 | **`eligible_min + maintenance_min = 1440`** por equipamento/dia | Nenhum minuto se perde nem é contado duas vezes; garantido em Python, num `CHECK` T-SQL e no export |
| 🔁 | **Downtime diário = mensal = soma dos episódios** | A mesma resposta em qualquer grão; o export aborta se divergir |
| 🧪 | **Quarentena Delta com 9 regras** e `reasons` em array | Linhas inválidas são isoladas e explicadas, nunca apagadas em silêncio |
| 🧬 | **Deduplicação determinística** (`emitted_ts` + SHA-256) | Execuções repetidas produzem exatamente o mesmo estado |
| ⚛️ | **Promoção atómica** `stg → gold` com `SET XACT_ABORT ON` | Qualquer erro faz `ROLLBACK`; a Gold anterior nunca fica a meio |
| 💶 | **Penalidades em `Decimal` HALF_UP** | Sem `float` em dinheiro; a view recalcula a faixa e sinaliza divergências |

## 📊 Resultados (seed 42, 30 dias, medidos)

| Indicador | Valor |
| --- | ---: |
| Medições horárias na Bronze | 144 120 |
| Linhas em quarentena / duplicados removidos (telemetria) | 270 / 120 |
| Equipamentos-dia na Gold | 6 000 |
| Episódios de falha consolidados (de 116 incidentes válidos) | 73 |
| Disponibilidade global | 99,7804 % |
| MTTR global (72 falhas terminadas) | 259,2 min |
| Cobertura de medição (horas `ok`) | 98,81 % |
| Site/mês abaixo da meta | 6 de 40 |
| Penalidades totais simuladas | 700,00 EUR |
| Downtime diário = mensal = episódios | 18 960 = 18 960 = 18 960 min |

Números gerados por `make gold` + `make export-pbi`
(`dashboard/powerbi/_export_manifest.json`).

## 🏗️ Arquitetura Medallion

```mermaid
flowchart LR
    GEN[🐍 Gerador sintético<br/>seed 42] --> B[(🥉 BRONZE<br/>CSV + manifesto)]
    B -->|reader · rules · dedup| S[(🥈 SILVER<br/>Delta Lake · UTC)]
    B -.->|9 regras| Q[(🚫 Quarentena<br/>Delta + reasons)]
    S -->|episódios · minutos · penalidades| G[(🥇 GOLD<br/>Delta Lake)]
    G -->|JDBC mssql-jdbc| STG[(stg.*)]
    STG -->|promote.sql<br/>XACT_ABORT ON| W[(gold.* SQL Server<br/>Star Schema)]
    W --> V[📐 6 views T-SQL]
    W --> AUD[🧾 load_audit]
    G -->|export-pbi + invariantes| CSV[📁 CSV Power BI]
    V --> PBI[📈 Power BI]
    CSV --> PBI
```

<details>
<summary>Versão ASCII</summary>

```
 Gerador (seed 42)
        │
        ▼
 ┌──────────────┐  CSV cru: dim_site, dim_device, fact_telemetry_hourly, fact_incident
 │  🥉 BRONZE    │  + _manifest.json (424 erros injetados, contados por tipo)
 └──────┬───────┘
        │ leitura sem inferência · 9 regras · dedup determinística
        ▼
 ┌──────────────┐        ┌────────────────┐
 │  🥈 SILVER    │──────▶ │  QUARENTENA    │  Delta, reasons[]
 │  Delta · UTC │        └────────────────┘
 └──────┬───────┘
        │ episódios · eligible/maintenance/downtime · MTTR/MTBF · penalidades
        ▼
 ┌──────────────┐  JDBC   ┌──────────┐  XACT_ABORT ON   ┌──────────────┐
 │  🥇 GOLD      │──────▶ │  stg.*   │ ───────────────▶ │  gold.* (SQL) │──▶ views ──▶ Power BI
 │  Delta Lake  │         └──────────┘   1 transação    └──────────────┘
 └──────┬───────┘
        └──▶ export-pbi (CSV + invariantes) ──▶ Power BI Web
```

</details>

## 🧰 Stack

| Camada | Tecnologia |
| --- | --- |
| Geração de dados | Python 3.12, pandas, numpy |
| Transformação | PySpark 4.0 + Delta Lake 4.0 (Bronze → Silver → Gold) |
| Armazém | SQL Server 2022 em Docker, T-SQL (schemas `stg` e `gold`) |
| Carga | JDBC `mssql-jdbc` 12.8 para staging; `pymssql` para a promoção |
| Visualização | Power BI (views T-SQL ou CSV para o Power BI Web) |
| Qualidade | pytest (102 testes) · GitHub Actions com contentor SQL Server |

## 🚀 Como executar

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt
cp .env.example .env   # define MSSQL_ADMIN_PASSWORD e MSSQL_APP_PASSWORD
make generate          # Bronze: data/bronze/*.csv + _manifest.json
make silver            # Bronze -> Silver (quarentena e _dq_runs)
make gold              # Silver -> Gold (SLA, episódios, penalidades)
make export-pbi        # Gold -> dashboard/powerbi/*.csv (valida invariantes)
make test              # suite pytest
make up && make sql    # SQL Server local + DDL e views
make load              # Gold -> stg -> gold, transacional, com paridade
```

Spark 4 requer **Java 17 ou 21**. O `Makefile` fixa o Java 17 em macOS quando
existe; noutros sistemas define `JAVA_HOME` antes de correr.

## 📁 Estrutura

```
src/generator      gerador de dados sintéticos
src/transform      Bronze -> Silver (reader, rules, dedup, writer, silver_job)
src/gold           Silver -> Gold (períodos, episódios, disponibilidade, penalidades)
src/load           Gold -> SQL Server (staging JDBC, promoção, auditoria, paridade)
src/export         Gold -> CSV para o Power BI Web
sql/ddl            base, login de aplicação, dimensões, factos, auditoria, staging
sql/views          6 views de reporting
sql/load           promote.sql (transação XACT_ABORT)
dashboard/powerbi  datasets CSV + manifesto do export
tests              testes unitários, de integração Spark e SQL estáticos
config             contratos e faixas de penalidade (sintéticos)
```

---

## 🥉→🥈 Silver: qualidade, quarentena e deduplicação

A Silver lê a Bronze **sem inferência de schema** (tudo em texto), valida o
cabeçalho, aplica as regras e grava Delta tipado em **UTC**. As dimensões são
validadas primeiro e servem de referência aos factos.

| Código | Deteta |
| --- | --- |
| `NULL_REQUIRED` | coluna obrigatória nula ou vazia |
| `SCHEMA_CAST` | texto que falha a conversão de tipo |
| `OUT_OF_RANGE` | percentagens fora de `[0, 100]`, latência negativa |
| `ORPHAN_KEY` | `site_id`/`device_id` inexistente |
| `SITE_MISMATCH` | equipamento associado ao site errado |
| `BAD_ENUM` | valor fora do domínio |
| `STATUS_CONFLICT` | `missing` com métricas, ou `ok` sem métricas |
| `BAD_WINDOW` | `end_ts <= start_ts` ou duração incoerente |
| `BAD_TIMESTAMP` | `emitted_ts < event_ts` |

Cada linha rejeitada aparece **uma vez** na quarentena, com todos os motivos
em `reasons`. Conflitos de chave com payload diferente vão para quarentena com
`DUPLICATE_CONFLICT`.

| Tabela | Bronze | Quarentena | Duplicados | Silver |
| --- | ---: | ---: | ---: | ---: |
| `dim_site` | 20 | 0 | 0 | 20 |
| `dim_device` | 200 | 0 | 0 | 200 |
| `fact_telemetry_hourly` | 144 120 | 270 | 120 | 143 730 |
| `fact_incident` | 150 | 24 | 10 | 116 |

Reconciliação verificada em teste: `bronze = silver + quarentena + duplicados`.
As 1 440 medições `missing` válidas ficam na Silver: ausência de dados não é
erro nem quebra de SLA.

## 🥇 Gold: modelo e regras de SLA

Período semiaberto `[2026-11-09, 2026-12-09)` UTC; janelas cortadas nos
limites; episódio que termina no fim do período fica `is_censored`.

| Tabela | Grão | Linhas |
| --- | --- | ---: |
| `dim_date` | dia | 30 |
| `dim_site` | site | 20 |
| `dim_device` | equipamento | 200 |
| `dim_sla_contract` | contrato por site | 20 |
| `dim_penalty_tier` | faixa de penalidade | 4 |
| `fact_incident` | incidente | 116 |
| `fact_outage_episode` | episódio consolidado | 73 |
| `fact_sla_device_daily` | equipamento/dia | 6 000 |
| `fact_sla_site_monthly` | site/mês | 40 |

- Só `unplanned_outage` é indisponibilidade; falhas sobrepostas **ou
  contíguas** formam um único episódio.
- Manutenção = união de `planned_maintenance` menos minutos em falha;
  `eligible_min = 1440 - maintenance_min`.
- Disponibilidade = `(eligible - downtime) / eligible`; site/mês soma minutos,
  nunca faz média de percentagens.
- **MTTR** = duração média das falhas terminadas, no mês do fim (fim às 00:00
  do dia 1 conta no mês anterior; censuradas ficam de fora).
- **MTBF** = `(eligible - downtime) / episódios iniciados no mês`.
- **Cobertura** = horas com medição `ok` / 24, apresentada ao lado do SLA.

### 💶 Contratos e penalidades (sintéticos)

| Criticidade | Mensalidade | | Disponibilidade mensal | Penalidade |
| --- | ---: | --- | --- | ---: |
| `tier1` | 5 000,00 EUR | | `>= meta` | 0 % |
| `tier2` | 3 000,00 EUR | | `>= 99,0 %` e `< meta` | 5 % |
| `tier3` | 1 500,00 EUR | | `>= 98,0 %` e `< 99,0 %` | 10 % |
| | | | `< 98,0 %` | 25 % |

Cálculo em `Decimal`, `ROUND_HALF_UP`, sem pro-rata em meses parciais.

## 🗄️ SQL Server: Star Schema, views e carga atómica

| View | Conteúdo |
| --- | --- |
| `vw_sla_site_daily` | indisponibilidade e cobertura por site/dia |
| `vw_sla_site_monthly` | SLA vs meta, MTTR, MTBF e penalidade por site/mês |
| `vw_sla_device_monthly` | as mesmas métricas por equipamento/mês |
| `vw_sla_breaches` | site/mês abaixo da meta, com gap em p.p. |
| `vw_penalties` | penalidade por contrato/mês, faixa recalculada e `is_penalty_consistent` |
| `vw_data_coverage` | horas sem medição válida por equipamento/dia |

**Carga transacional:**

1. `make sql` cria base, schemas, login de aplicação **sem `sa`**, tabelas
   (PK, FK, `CHECK`) e views; scripts reexecutáveis.
2. `make load` reescreve `stg.*` por JDBC.
3. `promote.sql` corre numa **única transação** com `SET XACT_ABORT ON`:
   recusa staging vazio → apaga **factos antes das dimensões** → insere
   **dimensões antes dos factos** → reconcilia contagens → `COMMIT`.
   Qualquer erro faz `ROLLBACK`.
4. `gold.load_audit` regista cada tentativa (`success` por tabela ou `failed`).

## 📈 Power BI

- **Desktop / gateway:** ligar diretamente às views `gold.vw_*`.
- **Power BI Web (sem gateway):** `make export-pbi` gera em
  `dashboard/powerbi/` os datasets `site_daily_coverage`,
  `site_monthly_reliability`, `contract_penalties`, `dim_site` e `dim_date`
  (UTF-8, vírgula, decimal com ponto). O export **aborta** se alguma
  invariante falhar e regista o resultado em `_export_manifest.json`.

## ✅ Critérios de aceitação

| Invariante | Onde é verificada |
| --- | --- |
| Contagens Silver e Gold (seed 42) | `test_silver_job.py`, `test_gold_job.py` |
| `eligible + maintenance = 1440` | `CHECK` T-SQL, testes Gold, export |
| Downtime diário = mensal = episódios | testes Gold, export, paridade SQL |
| Penalidade gravada = faixa recalculada | `test_penalties.py`, `vw_penalties`, export |
| Ordem segura e atomicidade da promoção | `test_sql_assets.py`, `test_load_orchestration.py` |
| Rollback com falha forçada | `test_sqlserver_integration.py` (CI) |

**Estado dos testes:** 98 passed, 4 skipped. Os 4 testes de integração com
SQL Server precisam de Docker (`make test-sql`) e correm no job de CI.

## ⚠️ Limitações e trade-offs

- Dados sintéticos; regras contratuais simplificadas e documentadas.
- Snapshot completo (`overwrite`): com mais volume seria preciso `MERGE`
  incremental.
- A paridade Delta/SQL Server compara contagens e somas, não cada linha.
- A view de penalidades compara a disponibilidade arredondada a 6 casas; a Gold
  usa o valor exato (só difere exatamente no limite).
- A integração com SQL Server foi validada por testes estáticos localmente; a
  execução real depende do job de CI com contentor.

## 🗺️ Histórico

| Milestone | Entrega |
| --- | --- |
| M1 / M1.1 | Gerador sintético, manifesto, injeção controlada de erros, Docker |
| M2 | Silver: leitura tipada, 9 regras, quarentena, dedup, `_dq_runs`, CI |
| M3 | Gold, Star Schema T-SQL, carga atómica, views, export Power BI |
