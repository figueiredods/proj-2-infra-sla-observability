# infra-sla-observability: auditoria M1 e plano M2

**Veredicto: M1 não aprovada para avançar. Corrigir os P0.**

Verificado: 3/3 testes passam (pandas 3.0.5, numpy 2.5.3); 20 sites, 200 equipamentos, 144.000 medições, 140 incidentes.
Não verificado: Git, Makefile, docker-compose, CI (não anexados).

## 1. Bugs e débito (seed 42)

### P0
| # | Problema | Evidência | Correção |
|---|---|---|---|
| 1 | Bronze sem erros para Silver tratar | 0 duplicados; valores limitados por `clip`; chaves íntegras | Injetar duplicados, valores fora de intervalo, chaves órfãs, nulos, tipos inválidos |
| 2 | Anomalias sobrepõem-se | 1.440 `missing`: 21 com CPU, 31 com latência, 10 com estado diferente de `unknown` | Amostrar índices disjuntos |
| 3 | Telemetria e incidentes independentes | 1.243 horas `offline`, só 10 dentro de um incidente do equipamento | Gerar incidentes primeiro; derivar `offline` deles |
| 4 | Falta de medição conta como quebra de SLA | 1.440/1.440 com `is_sla_breach=True` | `unknown` = nulo, não quebra |
| 5 | Manifest grava seed errada | `seed=7` produz manifest com 42 | Passar `config` a `write_bronze` |

### P1
- `degraded` conta como quebra: 2.943 linhas sem exceder latência nem perda. Decidir regra.
- `is_sla_breach` e `sla_breached` são regras de negócio na Bronze: mover para Silver/Gold.
- `maintenance` classificada como `unplanned_outage` em 14 de 22 casos.
- 1 par de incidentes sobrepostos no mesmo equipamento: duplica indisponibilidade.
- `n_sites=0` dá `KeyError`: validar em `GeneratorConfig.__post_init__`.
- Coordenadas aleatórias, sem relação com a cidade.
- README gerado diz PostgreSQL e pandas; plano era SQL Server, PySpark, Delta. Voltar a SQL Server (cobre T-SQL).
- README sem estado real: `make up` e docker-compose por confirmar.
- Repo dentro de `~/.agents/skills/`: mover para `~/projects/`.

### Performance
- Geração em 0,16 s: sem problema nesta escala.
- `iloc` em ciclo e lista de IDs só pesam com volumes muito maiores.
- CSV perde tipos: Silver exige schema explícito.

## 2. Qualidade de código

| Ponto | Ação |
|---|---|
| Tipagem presente; `dict[str, object]` genérico | `mypy` + `ruff` no CI |
| Docstrings em falta: `n_hours`, `parse_args`, `main`, funções internas | Completar |
| `generate_telemetry` longa, closures que mutam arrays | Separar baseline, anomalias, montagem |
| Números mágicos (probabilidades, limites); `integers(0, 3)` | Mover para config; usar `len()` |
| `sla_breach = np.zeros(...)` sem uso | Remover |
| `START_TS` fora da config | Incluir |
| `print` | `logging` |
| Dependências por confirmar | Fixar versões (afetam reprodutibilidade) |

## 3. Testes

- `sys.path.insert`: usar pacote com `pyproject.toml`.
- Reprodutibilidade só no mesmo processo: acrescentar hash de referência.
- Sem testes de manifest, seed diferente, CLI, config inválida.
- Faltam testes das contagens exatas de cada anomalia.
- Faltam testes de coerência incidente/telemetria.
- Com erros injetados, o teste de intervalos passa a excluir só as linhas marcadas como inválidas.

## 4. Milestone 1.1 (antes da M2)

1. Corrigir P0.
2. `emitted_ts` na telemetria (desempate de duplicados).
3. Função `inject_dirty_data`, com RNG próprio.
4. Manifest: seed real e contagem por tipo de erro.

## 5. Milestone 2: Silver

### Arquitetura
```
data/bronze/*.csv
  -> leitura como string (+ source_file, ingest_ts, batch_id)
  -> try_cast para schema alvo
  -> validação -> silver/quarantine/<tabela> (Delta)
  -> deduplicação dos válidos
  -> silver/<tabela> (Delta) + silver/_dq_runs
```

### Estrutura
```
src/transform/{spark_session,schemas,rules,dedup,silver_job}.py
tests/{conftest,test_rules,test_dedup,test_silver_job}.py
```

### Schema (telemetria)
| Coluna | Tipo | Nulo |
|---|---|---|
| telemetry_id, device_id, site_id | string | não |
| event_ts, emitted_ts | timestamp UTC | não |
| cpu_pct, mem_pct, packet_loss_pct | decimal(6,3) | só se `missing` |
| latency_ms | decimal(10,3) | só se `missing` |
| availability_state, measurement_status | string | não |

Aplicar o mesmo critério às outras 3 tabelas. Sessão com timezone UTC. `StructType` explícito, sem `inferSchema`. Constraints Delta como segunda barreira; sem `mergeSchema`.

### Quarentena
| Código | Regra |
|---|---|
| SCHEMA_CAST | valor não nulo que falha a conversão |
| NULL_KEY | chave ou timestamp nulo |
| ORPHAN_KEY | equipamento/site inexistente |
| SITE_MISMATCH | site diferente do da dimensão |
| OUT_OF_RANGE | percentagem fora de 0-100; latência negativa |
| BAD_ENUM | estado desconhecido |
| STATUS_CONFLICT | `missing` com métricas, ou `ok` sem elas |
| BAD_WINDOW | incidente com fim <= início |

- Guardar linha original, lista de motivos, batch_id.
- `missing` coerente é válido: fica em Silver.

### Deduplicação
- Chave: `device_id` + `event_ts`; incidentes: `incident_id`.
- Vence o maior `emitted_ts`; desempate por hash da linha.
- Depois da validação. Contar removidos.

### Escrita
- Idempotente: `MERGE` pela chave; quarentena sem duplicar por batch.
- Partição da telemetria por `event_date`.

### Ambiente
- JDK + versões compatíveis e fixadas de `pyspark` e `delta-spark` (ver matriz do Delta).
- Execução local; `make silver`; CI com Java.

### Critérios de aceitação
- bronze = silver + quarentena + duplicados removidos.
- Contagem por motivo igual ao manifest (definir erros sem sobreposição).
- Duas execuções dão o mesmo resultado.
- Zero duplicados por chave em Silver.
- Um teste por regra; CI verde.
