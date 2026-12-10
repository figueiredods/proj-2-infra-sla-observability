# infra-sla-observability: auditoria M1.1 e instruções M2

## A. Auditoria M1.1: APROVADA com correções

Verificado: 6/6 testes; manifest anexado igual ao gerado com seed 42; seed 7 registada; coerência incidente/telemetria coberta por teste.
Não verificado: Docker, healthcheck, Makefile, CI, Git.

### Antes de publicar no GitHub (bloqueante)
- Password `sa` escrita em `docker-compose.yml`. Usar `${MSSQL_SA_PASSWORD:?}`, `.env` no `.gitignore`, `.env.example`. Se já houve commit: trocar a password e limpar o histórico.
- Porta: `127.0.0.1:1433:1433`.

### Corrigir no início da M2
| Problema | Correção |
|---|---|
| `total_dirty_rows`=1864 inclui 1440 medições em falta válidas; erros reais: 424 | `total_injected_errors`=424; `missing` fora de `dirty_data_counts` |
| Teste de tipos usa `// 2` e ignora `latency_ms` | Verificar "ERR" e "N/A" |
| Sem teste para duplicados e nulos de incidentes | Acrescentar |

### Débito (não bloqueia)
- `n_sites=0` dá `KeyError`; `n_incidents=50` só falha na injeção: validar em `__post_init__`.
- Categoria e classe incoerentes: `maintenance` em 15 `unplanned_outage`; 17 manutenções planeadas com outra categoria.
- `is_sla_breach` e `sla_breached` continuam na Bronze.
- Sem hash de referência; `sys.path.insert`; `integers(0, 3)`.
- Imagem `2022-latest`: fixar versão. Base `infra_sla` não é criada pelo compose.

## B. M2: Silver

### Estrutura
```
src/transform/{spark_session,schemas,reader,rules,dedup,writer,silver_job}.py
tests/{conftest,test_rules,test_dedup,test_silver_job}.py
```

### Fluxo
1. Ler CSV com todas as colunas como string. Cabeçalho diferente do esperado: falhar o job.
2. Guardar valores originais; adicionar `source_file`, `batch_id` (hash do manifest), `ingest_ts`.
3. Converter com `try_cast`; sessão em UTC; sem `inferSchema`.
4. Processar dimensões primeiro, factos depois.
5. Validar, separar quarentena, deduplicar válidos, escrever Delta.

### Schemas (obrigatório salvo indicação)
| Tabela | Colunas |
|---|---|
| dim_site | site_id, site_name, city, region, country, site_type, criticality: string; latitude, longitude: decimal(9,6); sla_target_availability_pct: decimal(5,2) |
| dim_device | device_id, site_id, device_type, vendor, model, firmware_version: string; install_date: date; is_critical: boolean |
| fact_telemetry_hourly | telemetry_id, device_id, site_id, availability_state, measurement_status: string; event_ts, emitted_ts: timestamp; cpu_pct, mem_pct, packet_loss_pct: decimal(6,3); latency_ms: decimal(10,3); is_sla_breach: boolean. Métricas nulas só se `missing` |
| fact_incident | incident_id, device_id, site_id, severity, category, availability_class, root_cause_note: string; start_ts, end_ts: timestamp; duration_minutes: int; sla_breached: boolean |

### Quarentena
| Código | Regra |
|---|---|
| NULL_REQUIRED | obrigatório vazio |
| SCHEMA_CAST | texto não vazio que não converte |
| OUT_OF_RANGE | percentagem fora de 0-100; latência negativa |
| ORPHAN_KEY | site ou equipamento inexistente |
| SITE_MISMATCH | ambos existem mas não correspondem |
| BAD_ENUM | valor não vazio fora da lista |
| STATUS_CONFLICT | pelo texto original: `missing` com métricas, `ok` sem elas |
| BAD_WINDOW | fim <= início, ou duração diferente da janela |
| BAD_TIMESTAMP | emitted_ts < event_ts |

- Uma linha rejeitada aparece uma vez, com array `reasons`.
- Guardar colunas originais como string.

### Deduplicação (depois da validação)
- Telemetria: chave (`device_id`, `event_ts`); ordenar `emitted_ts` desc, depois hash da linha.
- Incidentes: sem `emitted_ts`; chave `incident_id`, só cópias idênticas. Cópias divergentes: quarentena.
- Dimensões: chave primária única; conflito: quarentena.

### Escrita
```
data/silver/<tabela>/
data/silver/quarantine/<tabela>/
data/silver/_dq_runs/
```
- Delta com `overwrite` (snapshot completo, idempotente; `MERGE` só quando houver carga incremental).
- Telemetria particionada por `event_date`.
- Sem `mergeSchema`/`overwriteSchema`; constraints NOT NULL e CHECK.

### Critérios de aceitação (seed 42)
| Tabela | Bronze | Quarentena | Duplicados | Silver |
|---|---|---|---|---|
| dim_site | 20 | 0 | 0 | 20 |
| dim_device | 200 | 0 | 0 | 200 |
| fact_telemetry_hourly | 144120 | 270 | 120 | 143730 |
| fact_incident | 150 | 24 | 10 | 116 |

- Telemetria: OUT_OF_RANGE 90, ORPHAN_KEY 60, NULL_REQUIRED 60, SCHEMA_CAST 60.
- Incidentes: ORPHAN_KEY 8, NULL_REQUIRED 8, SCHEMA_CAST 8.
- Silver mantém 1440 `missing`.
- Cada duplicado de telemetria: fica o `emitted_ts` mais recente.
- Duas execuções: mesmos dados (ignorar `ingest_ts`).
- Um teste por regra, incluindo as sem erros no gerador (fixtures pequenas).

### Limites a documentar
- Quarentena deixa 270 horas-equipamento sem medição.
- Incidentes rejeitados deixam estados `degraded`/`maintenance` sem incidente associado.

### Ambiente
- JDK; `pyspark` e `delta-spark` em versões compatíveis e fixadas.
- `make silver`; CI com Java.

## C. Ordem para o OpenBot (um passo por commit)
1. Password e correções da secção A.
2. `spark_session`, `schemas`, `reader` + teste de cabeçalho.
3. `rules` + testes.
4. `dedup` + testes.
5. `writer`, `silver_job` + teste de contagens.
6. README e CI.
