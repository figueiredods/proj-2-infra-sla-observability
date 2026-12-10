# Relatório — M3 Fase 2 (Commits 4 a 7)

## 1. Objetivo

Executar os Commits 4 a 7 do plano M3 do projeto
`infra-sla-observability`: integração com SQL Server (DDL, schemas e views),
carga transacional a partir da Gold em Delta, CI com contentor SQL Server e
documentação final da camada Gold.

## 2. Resultado

| Commit | Estado | Entrega |
| --- | --- | --- |
| 4 — `feat(sql)` | concluído | base `infra_sla`, schemas `stg`/`gold`, login de aplicação, DDL das 9 tabelas, 6 views |
| 5 — `feat(load)` | concluído | staging JDBC, promoção atómica `pymssql`, auditoria, verificação de paridade |
| 6 — `ci: SQL Server` | concluído (não executado localmente) | job com contentor SQL Server e testes de integração |
| 7 — `docs` | concluído | README com arquitetura Gold, penalidades, MTTR/MTBF, janelas e limites |

Suite local: **84 passed, 4 skipped** (94 s). Os 4 testes ignorados são os de
integração com SQL Server, porque esta máquina não tem Docker nem um servidor
SQL Server. Não foram executados localmente; ficam para o GitHub Actions ou
para `make test-sql` numa máquina com Docker.

## 3. Artefactos criados/alterados

### SQL

| Ficheiro | Conteúdo |
| --- | --- |
| `sql/ddl/00_database.sql` | base `infra_sla`, schemas `stg` e `gold` |
| `sql/ddl/01_login.sql` | login de aplicação sem `sa`, `db_datareader`/`db_datawriter`, `ALTER` em `stg` |
| `sql/ddl/10_dimensions.sql` | `dim_date`, `dim_site`, `dim_device`, `dim_sla_contract`, `dim_penalty_tier` |
| `sql/ddl/20_facts.sql` | `fact_incident`, `fact_outage_episode`, `fact_sla_device_daily`, `fact_sla_site_monthly` |
| `sql/ddl/30_audit.sql` | `gold.load_audit` + índice por `run_id` |
| `sql/ddl/90_staging.sql` | espelho das 9 tabelas em `stg`, sem chaves |
| `sql/views/10_vw_sla_site_daily.sql` | disponibilidade e cobertura por site/dia |
| `sql/views/20_vw_sla_site_monthly.sql` | SLA vs meta, MTTR, MTBF, penalidade |
| `sql/views/30_vw_sla_device_monthly.sql` | as mesmas métricas por equipamento |
| `sql/views/40_vw_sla_breaches.sql` | site/mês abaixo da meta |
| `sql/views/50_vw_penalties.sql` | penalidade, faixa recalculada e `penalty_eur_calc` |
| `sql/views/60_vw_data_coverage.sql` | horas sem medição válida |
| `sql/load/promote.sql` | transação `XACT_ABORT`, ordem segura, reconciliação e falha forçada |

Detalhes do DDL:

- `DATETIME2(0)` em todos os timestamps de negócio.
- Chaves primárias, estrangeiras e `CHECK` explícitos, incluindo
  `downtime_min <= eligible_min`, `eligible_min + maintenance_min = 1440`,
  `end_ts > start_ts` e percentagens em `[0, 100]`.
- Scripts reexecutáveis (`IF OBJECT_ID ... IS NULL`, `CREATE OR ALTER VIEW`),
  sem `DROP TABLE`.
- `promote.sql` apaga factos antes das dimensões e insere dimensões antes dos
  factos; aborta se o staging estiver vazio, valida contagens e faz rollback
  em qualquer erro (ou com `$(ForceFailure) = 1`).

### Carga (Python)

| Ficheiro | Responsabilidade |
| --- | --- |
| `src/load/config.py` | leitura de `.env`/ambiente, URL JDBC, validação de credenciais |
| `src/load/sqlserver.py` | lotes `GO`, substituição de variáveis, ligações `pymssql` |
| `src/load/sqlserver_load.py` | DDL, staging JDBC, promoção, auditoria e CLI |
| `src/load/verify.py` | paridade de contagens/somas Delta vs SQL Server |
| `src/transform/spark_session.py` | `extra_packages` para fixar `mssql-jdbc` no arranque |
| `requirements.txt` | `pymssql>=2.3` |

Decisões técnicas:

- Driver fixado: `com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11`, passado em
  `extra_packages` a `configure_spark_with_delta_pip`.
- `trustServerCertificate=true` só é aceite em `127.0.0.1`, `localhost` ou
  `::1`; qualquer outro host força `false`.
- O staging é truncado e reescrito por JDBC; a promoção corre numa única
  transação com `SET XACT_ABORT ON`.
- `gold.load_audit` grava `run_id` Silver, tabela, linhas, estado, timestamp
  UTC e erro. Sucesso: 9 linhas + resumo `*`. Falha: resumo `failed`.
- `gold_job` continua a ser a única fonte dos dados; a carga não recalcula SLA.

### CI

`.github/workflows/ci.yml` ganhou o job `sqlserver`:

- contentor `mcr.microsoft.com/mssql/server:2022-latest`, healthcheck com
  `sqlcmd` e porta `1433`;
- geração Bronze → Silver → Gold e testes de integração;
- variáveis `MSSQL_*` fixadas no job, com login de aplicação sem `sa`.

### Documentação

`README.md` inclui agora a secção **Camada Gold** com arquitetura, modelo e
grão, regras de SLA, tabela de penalidades, views, fluxo de carga, critérios de
aceitação e limites. Foram atualizados stack, estrutura e comandos.

## 4. Testes

| Grupo | Resultado |
| --- | --- |
| Gerador, reader, regras, dedup, Silver | 56 passed (inalterado) |
| DDL/views/promoção (`test_sql_assets.py`) | 15 passed |
| Configuração/geração SQL (`test_sql_generation.py`) | 10 passed |
| Orquestração da carga (`test_load_orchestration.py`) | 3 passed |
| Integração SQL Server (`test_sqlserver_integration.py`) | 4 skipped |

Total: **84 passed, 4 skipped**.

Os testes estáticos verificam, entre outros: existência das 9 tabelas e 6
views, `DATETIME2(0)`, presença de PK/FK/CHECK, ausência de privilégios de
`sa`, ordem de `DELETE`/`INSERT` na promoção, `XACT_ABORT`, reconciliação de
contagens e bloqueio de staging vazio. Os testes de orquestração provam que
uma falha na promoção escreve auditoria `failed` e propaga o erro, sem chamar
a auditoria de sucesso.

## 5. Limitações desta execução

- **Sem Docker nesta máquina**, pelo que o contentor SQL Server não subiu e os
  4 testes de integração não correram. Não há resultado real de paridade nem
  de rollback nesta máquina; o código e o workflow estão prontos.
- Os scripts T-SQL foram revistos manualmente e por testes estáticos, não por
  um motor SQL Server. A validação sintática real acontece no CI.
- A auditoria de fase 2 ainda não foi pedida nem recebida.

## 6. Próximos passos

1. Numa máquina com Docker: `make up`, `make sql`, `make load` e
   `make test-sql` para validar paridade e rollback localmente.
2. Publicar o repositório e confirmar o job `Integração com SQL Server` no
   GitHub Actions.
3. Enviar o pacote da fase 2 para auditoria, incluindo este relatório e o
   `checkpoint.md` atualizado.
4. Só depois avançar para a fase seguinte (dashboard ou novas views), sem
   alterar as regras de negócio já validadas na Gold.
