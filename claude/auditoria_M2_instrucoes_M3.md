# infra-sla-observability: auditoria M2 e instruções M3

## A. Auditoria M2: NÃO APROVADA (corrigir em M2.1)

Análise estática; PySpark indisponível aqui. Os 28/28 testes não foram reproduzidos.
Não anexados: `dedup`/`rules`/`reader` tests, `conftest.py`, `requirements.txt`, `Makefile`, gerador atualizado.

### P0
| # | Problema | Onde | Correção |
|---|---|---|---|
| 1 | Silver gravada toda em texto: `SILVER_SCHEMAS` nunca é aplicado | writer, silver_job | `try_cast` e select pelo schema antes de escrever; testar `dtypes` |
| 2 | `event_ts`, `emitted_ts`, `availability_state`, `measurement_status`, `start_ts`, `end_ts` e outros podem ser nulos e passar | rules `REQUIRED_COLUMNS` | Tornar obrigatórios (também booleanos e duração) |
| 3 | `event_ts` nulo agrupa linhas na dedup e apaga-as em silêncio | dedup | Resolvido por 2; criar teste |
| 4 | README diz que os 270 rejeitados são "ausências legítimas" com conflito de estado. Falso: são 90 fora de intervalo, 60 órfãos, 60 nulos, 60 de tipo | README | Reescrever |
| 5 | `duplicates_removed` inclui conflitos que também contam na quarentena | silver_job | Subtrair conflitos; testar reconciliação |

Após o ponto 1, apagar `data/silver/` uma vez: sem `overwriteSchema`, a escrita sobre tabelas em texto falha.

### P1
| Problema | Correção |
|---|---|
| `SITE-999` recebe `ORPHAN_KEY` e `SITE_MISMATCH` | Mismatch só se o site existir |
| Referências vazias desligam `ORPHAN_KEY` (aceita tudo) | Falhar o job |
| Factos validados contra dimensões antes da dedup/conflito | Deduplicar dimensões primeiro |
| `_dq_runs` em overwrite: sem histórico | `append`; ajustar teste |
| Falha a meio mistura lotes; `status` sempre `success` | Registar `failed`; Gold só lê lote completo |
| Sem constraints NOT NULL/CHECK Delta | Adicionar |
| Linhas CSV com número errado de campos não são tratadas explicitamente | `FAILFAST` ou coluna de registo corrompido |
| Sem `cache`: várias recomputações | Cache de Bronze e válidos |
| Testes só validam totais | Contagem por motivo: 90/60/60/60 e 8/8/8 |
| Teste faz `skip` sem Bronze | Gerar Bronze em fixture |
| CI usa `-m src.transform.silver_job` com imports `transform.*` | `-m transform.silver_job` |
| Job exige `manifest["batch_id"]` | Confirmar no gerador e testar |

### Correto
- Leitura sem inferência e validação de cabeçalho.
- `try_cast`; `reasons` agregado.
- Desempate por `emitted_ts` e SHA-256.
- Partição por `event_date`.

## B. M3: Gold e SQL Server

### Arquitetura
```
Silver Delta (lote completo)
  -> PySpark -> data/gold/ (Delta)
  -> JDBC -> SQL Server stg.*
  -> transação única -> gold.* -> views
```

### Regras de negócio (pressupostos sintéticos, documentar)
- Indisponibilidade: união das janelas `unplanned_outage` por equipamento, cortadas por dia.
- Minutos elegíveis: período menos manutenção planeada não sobreposta a falha.
- Disponibilidade = (elegíveis - indisponíveis) / elegíveis.
- Site: soma de minutos dos equipamentos, não média de percentagens.
- MTTR = soma das durações / falhas resolvidas, no mês do fim.
- MTBF = (elegíveis - indisponíveis) / falhas; NULL sem falhas.
- Cobertura = medições `ok` / horas esperadas. Mostrar ao lado do SLA.
- `degraded` reportado à parte.
- Dados de 09/11 a 08/12: ambos os meses parciais (`is_partial_month`).

### Penalidades (não existem na fonte: criar seed)
| Disponibilidade mensal | Penalidade sobre mensalidade |
|---|---|
| >= meta (99,5%) | 0% |
| >= 99,0% e < meta | 5% |
| >= 98,0% e < 99,0% | 10% |
| < 98,0% | 25% |

- Por site e mês; mensalidade fictícia por contrato.
- `Decimal`/`DECIMAL(12,2)`, `ROUND_HALF_UP`; testar cada fronteira.
- Meses parciais: marcar como simulação, sem pro-rata.

### Modelo (schema `gold`)
| Tabela | Grão | Colunas principais |
|---|---|---|
| dim_date | dia | date_key, date, month, year |
| dim_site | site | site_key, site_id, region, criticality |
| dim_device | equipamento | device_key, device_id, site_key, device_type |
| dim_sla_contract | contrato/site | contract_key, site_key, target_pct DECIMAL(5,2), monthly_fee_eur |
| dim_penalty_tier | contrato/escalão | min_pct, max_pct, penalty_pct |
| fact_incident | incidente | chaves, start_ts, end_ts, duration_min, class, severity |
| fact_sla_device_daily | equipamento/dia | eligible_min, downtime_min, maintenance_min, degraded_hours, ok_hours, expected_hours |
| fact_sla_site_monthly | site/mês | minutos, failures, repair_min, availability_pct DECIMAL(9,6), penalty_eur, is_partial_month |

- Guardar numeradores e denominadores; não somar percentagens.
- `DATETIME2(0)` em UTC; PK, FK, UNIQUE no grão, CHECK.

### Views
`vw_sla_site_daily`, `vw_sla_site_monthly`, `vw_sla_device_monthly` (com MTTR/MTBF), `vw_sla_breaches`, `vw_penalties`, `vw_data_coverage`. Divisões com `NULLIF`.

### Carga
- `sql/ddl/`: base `infra_sla`, schemas `stg` e `gold`, login próprio sem `sa`; scripts reexecutáveis.
- Driver `mssql-jdbc` via `extra_packages` em `configure_spark_with_delta_pip`.
- Carregar `stg`; promover com `XACT_ABORT ON`: apagar factos, depois dimensões; inserir pela ordem inversa; rollback total.
- Execução da transação por `pymssql`.
- Credenciais só por `.env`; `trustServerCertificate` apenas local.
- Tabela `gold.load_audit`: batch_id, linhas, estado.

### Aceitação
- fact_incident = 116; dim_site = 20; dim_device = 200.
- fact_sla_device_daily = 6000 (200 x 30).
- eligible_min + maintenance_min = 1440 por equipamento/dia.
- downtime_min Gold = minutos das janelas Silver.
- Toda a hora `offline` tem incidente.
- Contagens e somas iguais entre Delta e SQL Server.
- Duas cargas: resultado igual.
- README: incidentes rejeitados podem alterar o SLA.

## C. Commits para o OpenBot
1. `fix(silver): schema tipado e obrigatórios`
2. `fix(silver): reconciliação, referências, dq_runs`
3. `docs: corrigir limitações` e CI verde -> **enviar para auditoria**
4. `feat(gold): contratos e penalidades + testes`
5. `feat(gold): factos diários, mensais, MTTR/MTBF`
6. `feat(sql): DDL e views`
7. `feat(load): staging e promoção transacional`
8. `ci: job com SQL Server` e README
