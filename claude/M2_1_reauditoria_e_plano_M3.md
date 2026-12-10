# infra-sla-observability: reauditoria M2.1 e plano M3

## A. M2.1: APROVADA CONDICIONALMENTE (commit 0 antes da Gold)

Análise estática; 33/33 testes e contagens não reproduzidos.

### Confirmado no código
- Schema Silver aplicado antes da escrita; `dtypes` testados.
- Timestamps, estado, booleanos e duração obrigatórios.
- Conflitos deixam de contar duas vezes.
- `SITE_MISMATCH` só com site existente; referências vazias abortam.
- `_dq_runs` em append; CI usa `-m transform.silver_job`.
- Decomposição 90/60/60/60 no README e nos testes.

### Obrigatório (commit 0)
| # | Problema | Correção |
|---|---|---|
| 1 | Duplicados idênticos em dimensões saem em `_dedup_dimension` e não são contados: o job volta a deduplicar e regista 0. A reconciliação falha | Deduplicar uma só vez e devolver a contagem; teste com 2 linhas iguais em `dim_site` e `dim_device` |
| 2 | `availability_class` nulo ou vazio passa: sairia do cálculo de indisponibilidade | Obrigatório, com `severity` e `category` |
| 3 | `sla_target_availability_pct` pode ser nulo: base das penalidades | Obrigatório; validar 0-100 |
| 4 | Log de falha grava tabelas `success` com contagens a 0 | Reutilizar `run_log_rows`; testar falha forçada |

As contagens da seed 42 não devem mudar.

### Débito (não bloqueia)
- Sem constraints Delta NOT NULL/CHECK.
- Linhas CSV com número errado de campos sem tratamento explícito.
- Testes com `skip` se faltar Bronze.
- README: Silver não tem "flags de SLA"; reconciliação é por tabela, não "linha a linha".

## B. M3: Gold e SQL Server

### Arquitetura
```
Silver Delta -> PySpark -> data/gold/ (Delta)
 -> JDBC -> stg.* -> transação -> gold.* -> views
```
Pré-condição: o run mais recente em `_dq_runs` tem 4 linhas `success` e nenhuma `failed`.

### Estrutura
```
src/gold/{periods,availability,penalties,dimensions,gold_job}.py
src/load/{sqlserver_load.py,promote.sql}
sql/ddl/  sql/views/  config/{contracts,penalty_tiers}.csv
```

### Regras de negócio (sintéticas, documentar)
- Período: [2026-11-09 00:00, 2026-12-09 00:00) UTC, derivado do manifest.
- Intervalos semiabertos; cortar por dia.
- Falha: união das janelas `unplanned_outage` sobrepostas ou contíguas por equipamento.
- Manutenção: união de `planned_maintenance`, menos os minutos em falha.
- `eligible_min = 1440 - maintenance_min`.
- Disponibilidade = (eligible - downtime) / eligible; NULL se eligible = 0.
- Site: soma dos minutos, nunca média de percentagens.
- `degraded` não é indisponibilidade; reportar à parte.
- MTTR = duração das falhas terminadas / n.º de falhas, no mês do fim (fim às 00:00 do dia 1 conta no mês anterior).
- Falha que termina no limite do período: `is_censored`, fora do MTTR.
- MTBF = (eligible - downtime) / falhas iniciadas no mês; NULL sem falhas.
- Cobertura = medições `ok` / 24; mostrar junto do SLA.
- Novembro e dezembro: `is_partial_month = 1`.

### Contratos e penalidades (`config/`)
| Criticidade | Mensalidade fictícia |
|---|---|
| tier1 | 5000,00 EUR |
| tier2 | 3000,00 EUR |
| tier3 | 1500,00 EUR |

| Disponibilidade mensal | Penalidade |
|---|---|
| >= meta | 0% |
| >= 99,0 e < meta | 5% |
| >= 98,0 e < 99,0 | 10% |
| < 98,0 | 25% |

- Meta: `sla_target_availability_pct` do site.
- Comparar o valor não arredondado.
- `DECIMAL(12,2)`, HALF_UP, sem float.
- Mês parcial: valor simulado, sem pro-rata.

### Modelo `gold`
| Tabela | PK | Colunas | Linhas (seed 42) |
|---|---|---|---|
| dim_date | date_key | date, year, month, is_partial_month | 30 |
| dim_site | site_id | site_name, city, region, criticality | 20 |
| dim_device | device_id | site_id, device_type, vendor, is_critical | 200 |
| dim_sla_contract | site_id | target_pct, monthly_fee_eur | 20 |
| dim_penalty_tier | tier_id | min_pct, max_pct (NULL = meta), penalty_pct | 4 |
| fact_incident | incident_id | device_id, site_id, start_ts, end_ts, duration_min, availability_class, severity | 116 |
| fact_outage_episode | device_id, start_ts | end_ts, duration_min, is_censored | calcular |
| fact_sla_device_daily | device_id, date_key | eligible_min, downtime_min, maintenance_min, degraded_hours, ok_hours | 6000 |
| fact_sla_site_monthly | site_id, month_start | eligible_min, downtime_min, availability_pct DECIMAL(9,6), penalty_pct, penalty_eur | 40 |

- Timestamps `DATETIME2(0)` UTC; FK, CHECK (`downtime_min <= eligible_min`).

### Views
| View | Conteúdo |
|---|---|
| vw_sla_site_daily | disponibilidade e cobertura |
| vw_sla_site_monthly | SLA vs meta, MTTR, MTBF |
| vw_sla_device_monthly | idem por equipamento |
| vw_sla_breaches | site/mês abaixo da meta |
| vw_penalties | valor por contrato e mês |
| vw_data_coverage | horas sem medição válida |

Usar `NULLIF` e `CAST` decimal (evitar divisão inteira).

### Carga
- Script cria base `infra_sla`, schemas `stg`/`gold` e login sem `sa`; reexecutável.
- `mssql-jdbc` com versão fixada, via `extra_packages` em `configure_spark_with_delta_pip`; a sessão tem de nascer já com o pacote.
- Escrever `stg`; promover com `pymssql`, `SET XACT_ABORT ON`.
- Apagar factos antes das dimensões; inserir pela ordem inversa.
- `gold.load_audit`: run_id Silver, linhas, estado, data.
- Credenciais em `.env`; `trustServerCertificate=true` só local.

### Aceitação
- Contagens da tabela do modelo.
- Cada equipamento/dia: eligible + maintenance = 1440.
- Soma de downtime diário = mensal = duração dos episódios.
- Toda a hora `offline` está num episódio.
- Somas e contagens iguais em Delta e SQL Server.
- Duas cargas: mesmo resultado; falha forçada: rollback.
- Testes de fronteira: 99,5; 99,0; 98,0; meia-noite; sobreposição.

## C. Commits para o OpenBot
0. `fix(silver): reconciliação de dimensões, obrigatórios, log de falha`
1. `feat(gold): config de contratos e função de penalidade + testes`
2. `feat(gold): intervalos e episódios de falha + testes`
3. `feat(gold): factos diários e mensais + gold_job` -> **enviar para auditoria**
4. `feat(sql): base, schemas, DDL, views`
5. `feat(load): staging e promoção transacional`
6. `ci: integração com SQL Server`
7. `docs: README Gold e limites`
