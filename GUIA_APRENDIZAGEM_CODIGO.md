# Guia de aprendizagem do código: infra-sla-observability

Guia para ler o projeto do princípio ao fim e perceber **porquê** cada decisão
foi tomada. Complementa o `README.md` (o que o projeto faz e os resultados) com
um roteiro de leitura e um glossário.

---

## 1. Fluxo Medallion

```
 ┌──────────────────────┐
 │ src/generator        │  Dados sintéticos: 20 sites, 200 equipamentos, 30 dias
 │ generate_data.py     │  (seed 42) + 424 erros injetados de propósito
 └──────────┬───────────┘
            │ CSV + _manifest.json
            ▼
 ┌──────────────────────┐
 │ 🥉 BRONZE            │  data/bronze/*.csv
 │ (dados brutos)       │  Tudo em texto, exatamente como chegou
 └──────────┬───────────┘
            │ make silver
            ▼
 ┌──────────────────────┐   reader.py   → lê sem inferir schema, valida cabeçalho
 │ 🥈 SILVER (PySpark)  │   rules.py    → 9 regras de qualidade
 │ Delta Lake           │   dedup.py    → deduplica só registos válidos
 │                      │   writer.py   → Delta tipado em UTC + quarentena + run log
 └───────┬──────┬───────┘
         │      └──────────► data/silver/quarantine/<tabela>  (linhas rejeitadas + motivos)
         │ make gold
         ▼
 ┌──────────────────────┐   periods.py      → janela [2026-11-09, 2026-12-09) UTC
 │ 🥇 GOLD (PySpark)    │   availability.py → intervalos, episódios, 1440 min/dia
 │ Delta Lake           │   penalties.py    → Decimal, HALF_UP
 │ Star Schema          │   dimensions.py   → dim_* e fact_* com schema explícito
 └───────┬──────┬───────┘
         │      │ make export-pbi
         │      └──────────► powerbi_export.py → 5 CSV + manifesto (invariantes verificadas)
         │ make sql / make load
         ▼
 ┌──────────────────────┐   sql/ddl     → base, login sem sa, tabelas com PK/FK/CHECK
 │ 🗄 SQL SERVER (T-SQL)│   stg.*       → staging escrito por JDBC
 │ gold.* + 6 views     │   promote.sql → stg → gold numa transação (XACT_ABORT ON)
 └──────────┬───────────┘   verify.py   → paridade Delta = SQL Server
            ▼
 ┌──────────────────────┐
 │ 📈 POWER BI          │  Views de reporting ou CSV exportados
 └──────────────────────┘
```

**Ideia central:** cada camada só acrescenta garantias. A Bronze guarda o que
chegou, a Silver garante que cada linha é válida e única, a Gold garante as
regras de negócio (1440 min/dia, uma só verdade para o downtime) e o SQL Server
volta a impor essas regras com `CHECK` para que nenhum consumidor as quebre.

---

## 2. Roteiro de leitura passo a passo

Lê pela ordem abaixo. Em cada passo, abre o teste indicado ao lado do módulo:
os testes são a especificação executável do comportamento.

### Passo 0: orientação (10 min)
1. `README.md`: o problema e os números finais.
2. `Makefile`: os comandos `generate → silver → gold → sql → load → export-pbi`
   são o pipeline inteiro, pela ordem de execução.
3. `tests/conftest.py`: como os testes encontram `src/` e criam uma única
   `SparkSession` com Delta Lake.

### Passo 1: Bronze, de onde vêm os dados
- `src/generator/generate_data.py` (teste: `test_generator.py`)
  - Começa por `GeneratorConfig` e `generate_dataset`.
  - Repara em `inject_dirty_data`: os erros são injetados de forma
    **determinística** (seed), para que a quarentena tenha contagens conhecidas.

### Passo 2: Silver, qualidade antes de tudo
Ordem recomendada:
1. `transform/schemas.py`: cabeçalhos Bronze esperados e tipos Silver.
2. `transform/spark_session.py`: sessão Spark com Delta e timezone UTC.
3. `transform/reader.py` (`test_reader.py`): leitura **sem inferência de
   schema**, tudo em texto, com colunas de linhagem (`source_file`,
   `batch_id`, `ingest_ts`).
4. `transform/rules.py` (`test_rules.py`): o motor de regras. Lê
   `split_table` e repara que **cada linha recolhe todos os motivos** antes de
   decidir se vai para a quarentena (uma linha aparece uma só vez, com a lista
   completa em `reasons`).
5. `transform/dedup.py` (`test_dedup.py`): deduplica **só depois** de validar.
   Cópias idênticas contam como duplicados; chaves iguais com payload
   diferente vão para quarentena como `DUPLICATE_CONFLICT`.
6. `transform/writer.py`: aplica o schema Silver, escreve Delta e o run log.
7. `transform/silver_job.py` (`test_silver_job.py`): o orquestrador. Verifica
   a reconciliação `bronze = silver + quarentena + duplicados`.

### Passo 3: Gold, as regras de SLA
1. `gold/periods.py`: janela semiaberta `[início, fim)` derivada do manifesto.
2. `gold/availability.py` (`test_episodes.py`): **o ficheiro mais importante**.
   - `merge_intervals`: funde falhas sobrepostas **ou contíguas** num único
     episódio (sem isto, o mesmo minuto contava duas vezes).
   - `subtract_intervals`: manutenção = manutenção planeada **menos** minutos
     em falha.
   - `build_device_daily_metrics`: mede cada intervalo dentro da janela de
     1440 min de cada dia e calcula `eligible_min = 1440 - maintenance_min`.
3. `gold/penalties.py` (`test_penalties.py`): `Decimal` com `ROUND_HALF_UP`;
   faixas semiabertas.
4. `gold/dimensions.py`: dimensões e factos com schemas explícitos.
5. `gold/gold_job.py` (`test_gold_job.py`): orquestrador; recusa correr se o
   último run Silver falhou.

### Passo 4: SQL Server, o Star Schema
1. `sql/ddl/00_database.sql` → `01_login.sql` → `10_dimensions.sql` →
   `20_facts.sql` → `30_audit.sql` → `90_staging.sql`. Procura os `CHECK`: são
   as mesmas invariantes da Gold, agora impostas pela base de dados.
2. `sql/views/*.sql` (`test_sql_assets.py`): seis views de reporting. Repara nas
   CTE agregadas ao grão final antes de cada join (sem fan-out).
3. `sql/load/promote.sql`: a promoção atómica.
4. `src/load/config.py` → `sqlserver.py` → `sqlserver_load.py` → `verify.py`
   (`test_sql_generation.py`, `test_load_orchestration.py`,
   `test_sqlserver_integration.py`).

### Passo 5: consumo
- `src/export/powerbi_export.py` (`test_powerbi_export.py`): volta a validar as
  invariantes **antes** de escrever qualquer CSV; se falharem, não exporta nada.

---

## 3. Decisões técnicas explicadas

### 3.1 A janela de 1440 minutos
Cada equipamento tem exatamente 1440 minutos por dia. Os intervalos de falha e
de manutenção são primeiro cortados à janela do relatório (`clip_intervals`) e
fundidos; depois, para cada dia, `overlap_minutes` mede apenas a parte que cai
em `[00:00, 24:00)` desse dia (`day_bounds`). Um incidente que atravessa a meia-noite é
dividido pelos dois dias. Resultado: `eligible_min + maintenance_min = 1440`
sempre, validado em Python, num `CHECK` em SQL e antes do export.

### 3.2 Fusão de episódios de falha
Dois incidentes `[10:00, 11:00)` e `[10:30, 12:00)` sobrepõem-se. Somar as
durações dá 150 min; a indisponibilidade real é 120 min. `merge_intervals`
ordena por início e só abre um episódio novo quando o próximo começa **depois**
do fim do atual (`start > end`); por isso sobrepostos e contíguos fundem. Os episódios fundidos são a única
fonte de downtime: diário, mensal e episódios dão o mesmo total.

### 3.3 Erros em bytes no pymssql (`src/load/sqlserver.py`)
Quando o SQL Server lança `THROW`, o pymssql devolve a exceção com
`args = (código, b"mensagem em UTF-8")`. Fazer `str(erro)` produzia
`b'Falha for\xc3\xa7ada...'`, ilegível na tabela de auditoria. `describe_error`
descodifica os bytes em UTF-8 (com `errors="replace"` para nunca falhar) e
junta código e texto, por exemplo `50003 Falha forçada: rollback da promoção.`

### 3.4 CTE sem fan-out nas views
Fazer `JOIN` de uma tabela mensal com uma tabela de episódios (N linhas por mês)
multiplicaria os minutos por N. Por isso cada CTE (`mttr`, `failures`) agrega
primeiro ao mesmo grão (site, mês) e só depois é feita a junção 1:1. Em
`vw_penalties`, `OUTER APPLY ... TOP (1) ORDER BY min_pct DESC` garante no
máximo uma faixa por mês, com desempate determinístico.

### 3.5 Quarentena no Delta Lake
Apagar linhas inválidas esconde problemas na origem. Aqui elas são escritas em
`silver/quarantine/<tabela>` com todos os motivos. Assim é possível auditar
cada rejeição e provar que nada se perdeu (`bronze = silver + quarentena +
duplicados`).

---

## 4. Glossário pedagógico

| Conceito | Explicação simples | Onde ver no código |
| --- | --- | --- |
| **Arquitetura Medallion** | Organizar os dados em camadas de qualidade crescente: Bronze (bruto), Silver (limpo), Gold (pronto para negócio). | `src/generator`, `src/transform`, `src/gold` |
| **Idempotência** | Correr o mesmo passo duas vezes dá o mesmo resultado que correr uma vez. Permite repetir uma carga falhada sem duplicar dados. | `test_silver_job_is_idempotent`, `test_gold_job_is_idempotent`, `test_second_load_is_idempotent` |
| **Star Schema** | Um facto central (medições numéricas, como minutos e euros) ligado a dimensões (quem, onde, quando). Simples de consultar em BI. | `sql/ddl/10_dimensions.sql`, `sql/ddl/20_facts.sql` |
| **Grão** | O que uma linha representa (ex.: equipamento/dia). Juntar tabelas de grãos diferentes sem agregar provoca fan-out. | Tabela "Grão" no `README.md` |
| **Fan-out** | Um join que multiplica linhas e infla somas. Evita-se agregando antes de juntar. | `sql/views/20_vw_sla_site_monthly.sql` |
| **Transação com XACT_ABORT ON** | Grupo de instruções que entra todo ou não entra nada. Com `XACT_ABORT ON`, qualquer erro anula a transação inteira em vez de deixar metade aplicada. | `sql/load/promote.sql` |
| **Staging** | Área intermédia (`stg.*`) onde os dados chegam antes de serem promovidos para produção (`gold.*`). | `sql/ddl/90_staging.sql` |
| **Quarentena Delta** | Tabela Delta onde ficam as linhas rejeitadas e os motivos, em vez de serem apagadas. | `src/transform/rules.py`, `writer.py` |
| **Delta Lake** | Formato de tabela sobre Parquet com transações ACID, histórico de versões e escrita segura. | `src/transform/writer.py` |
| **Intervalo semiaberto `[a, b)`** | Inclui o início e exclui o fim. Dois dias seguidos não partilham o minuto da meia-noite. | `src/gold/availability.py`, `periods.py` |
| **SLA** | Acordo de nível de serviço: a disponibilidade mínima prometida ao cliente (ex.: 99,5 % por mês). | `config/contracts.csv` |
| **Disponibilidade** | `(minutos elegíveis - minutos em falha) / minutos elegíveis`. Manutenção planeada não conta contra o SLA. | `build_site_monthly_metrics` |
| **MTTR** | *Mean Time To Repair*: duração média de uma falha. Conta no mês em que a falha termina. | `vw_sla_site_monthly` (CTE `mttr`) |
| **MTBF** | *Mean Time Between Failures*: tempo médio a funcionar entre falhas. Conta episódios iniciados no mês. | `vw_sla_site_monthly` (CTE `failures`) |
| **Episódio censurado** | Falha ainda aberta no fim da janela: a duração real é desconhecida, por isso fica fora do MTTR. | `is_censored` |
| **Decimal / HALF_UP** | Aritmética exata para dinheiro; 0,005 arredonda para cima (regra comercial), ao contrário do float e do arredondamento bancário. | `src/gold/penalties.py` |
| **Paridade** | Comparar contagens e somas entre Delta e SQL Server para provar que a carga não perdeu nem alterou nada. | `src/load/verify.py` |

---

## 5. Exercícios sugeridos

1. Corre `make generate silver` e abre `data/silver/quarantine/fact_incident`:
   identifica três motivos diferentes de rejeição.
2. Em `test_episodes.py`, acrescenta um caso com três incidentes encadeados e
   confirma que dão um único episódio.
3. Numa cópia local de `vw_sla_site_monthly`, troca a CTE `failures` por um
   `JOIN` direto a `gold.fact_outage_episode` e compara `SUM(downtime_min)`
   com a versão original (fan-out).
4. Força uma falha (`force_failure_table`) e confirma em `gold.load_audit` que
   nada mudou nas tabelas `gold.*`.
