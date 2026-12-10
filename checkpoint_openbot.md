# CHECKPOINT (2026-12-09)

## 1. OBJETIVO DO PROJETO
- Daniel (Junior Data Analyst, Porto, transição de carreira) constrói o projeto #2 de portfólio GitHub (`figueiredods`): `infra-sla-observability`.
- Pipeline sintético de telemetria e SLA para serviços geridos de infraestrutura/telecom, alinhado com a Axians Portugal.
- Fluxo: gerador Python -> Bronze (CSV) -> Silver (PySpark + Delta) -> Gold (Delta) -> SQL Server 2022 (T-SQL) -> Power BI Web.
- Código escrito pelo OpenBot; eu audito e defino instruções por milestone ([ESTUDO]).
- Fontes de verdade: `perfil_mestre.md`, `radar_gaps.md`, `vagas_claude.md` (Project "Carreira e Vagas").

## 2. DECISÕES E REGRAS VALIDADAS
- Estudo Axians: vagas júnior de dados abertas não confirmadas; Graduate Program exige curso concluído há <= 12 meses (não elegível). Gaps: PySpark/Azure/Fabric, CI/CD/Docker, domínio infra/SLA, inglês B2.
- Dados 100% sintéticos, sem ligação à Axians; README sem afirmações não medidas.
- Gerador: seed 42, 20 sites, 200 equipamentos, 30 dias (2026-11-09 a 2026-12-08 UTC), 144.000 medições base, 140 incidentes base.
- Erros injetados: 424 (`total_injected_errors`), à parte das 1.440 medições `missing` válidas (não são erro nem quebra de SLA).
- Quarentena (9 regras, `reasons` em array): NULL_REQUIRED, SCHEMA_CAST, OUT_OF_RANGE, ORPHAN_KEY, SITE_MISMATCH, BAD_ENUM, STATUS_CONFLICT, BAD_WINDOW, BAD_TIMESTAMP, mais DUPLICATE_CONFLICT na dedup.
- Dedup telemetria: (`device_id`, `event_ts`), maior `emitted_ts`, desempate SHA-256. Incidentes e dimensões: idênticos colapsam; divergentes vão para quarentena.
- Silver: Delta, UTC, tipos de `SILVER_SCHEMAS`, `_dq_runs` em append, telemetria particionada por `event_date`.
- Contagens seed 42 (Bronze/Quarentena/Duplicados/Silver): dim_site 20/0/0/20; dim_device 200/0/0/200; telemetria 144.120/270/120/143.730; incidentes 150/24/10/116. Quarentena telemetria: 90 OUT_OF_RANGE, 60 ORPHAN_KEY, 60 NULL_REQUIRED, 60 SCHEMA_CAST.
- Regras Gold (documentar como sintéticas):
  - Janela semiaberta [2026-11-09, 2026-12-09) UTC; falha = união de `unplanned_outage` por equipamento.
  - `eligible_min` = 1440 menos manutenção planeada; disponibilidade = (eligible - downtime) / eligible; site por soma de minutos.
  - MTTR por falhas terminadas no mês; falhas cortadas no limite são `is_censored`; MTBF = (eligible - downtime) / falhas.
  - Meses parciais marcados; sem pro-rata.
- Penalidades (seed em `config/`): mensalidade tier1 5000, tier2 3000, tier3 1500 EUR; >= meta 0%, >= 99,0 5%, >= 98,0 10%, < 98,0 25%; `Decimal`/`DECIMAL(12,2)`, HALF_UP.
- SQL Server: base `infra_sla`, schemas `stg`/`gold`, carga por staging + transação, credenciais em `.env`, login sem `sa`.

## 3. ESTADO ATUAL & ARTEFACTOS
- M1, M1.1 (gerador, 6 testes, manifest, docker-compose com `.env`): aprovadas.
- M2.1 (Silver: reader, rules, dedup, writer, silver_job, CI com Java 17, 33/33 testes segundo o OpenBot): aprovada condicionalmente. Análise estática; testes não reproduzidos por mim (sem PySpark aqui).
- Ficheiros entregues por mim (em `/mnt/user-data/outputs/`):
  - `auditoria_M1_plano_M2.md`
  - `M2_instrucoes_silver.md`
  - `auditoria_M2_instrucoes_M3.md`
  - `M2_1_reauditoria_e_plano_M3.md` (plano M3 vigente, secções A, B, C)
- Memória do projeto atualizada (`areas/job-search.md`).

## 4. PENDÊNCIAS & PRÓXIMO PASSO EXATO
Commit 0 (obrigatório antes da Gold):
1. Dimensões: duplicados idênticos saem em `_dedup_dimension` sem contagem e a reconciliação falha; deduplicar uma só vez e contar. Testar com 2 linhas iguais em `dim_site` e `dim_device`.
2. Tornar obrigatórios `availability_class`, `severity`, `category` e `sla_target_availability_pct` (validar 0-100).
3. Log de falha: reutilizar `run_log_rows`, não gravar `success` com contagens a 0.
- As contagens da seed 42 não podem mudar.

Depois: commits 1 a 3 (config e penalidades, episódios de falha, factos diários/mensais + `gold_job`) e **enviar para auditoria** antes do SQL Server. Seguem DDL e views, carga transacional, CI com SQL Server, README.

Débito: constraints Delta, CSV com campos a mais ou a menos, testes com `skip`, README ("flags de SLA", "linha a linha").

**Primeira ação no novo chat:** pedir ao OpenBot o commit 0 e enviar o código atualizado (`dedup.py`, `rules.py`, `silver_job.py`, testes) com [ESTUDO].
