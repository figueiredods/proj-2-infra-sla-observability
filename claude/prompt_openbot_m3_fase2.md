# Prompt OpenBot - M3 Fase 2: Integração SQL Server, Carga Transacional, CI e Documentação (Commits 4 a 7)

## CONTEXTO & SUCESSO DA FASE 1
A Fase 1 (Commits 0 a 3) foi aprovada com sucesso na auditoria:
- 56/56 testes validados com sucesso.
- Invariantes verificadas: `eligible_min + maintenance_min = 1440`, downtime acumulado diário = mensal = 18.960 min (316h).
- 6.000 factos diários e 40 factos mensais gerados com idempotência comprovada.

---

## EXECUÇÃO SEQUENCIAL: COMMITS 4 A 7

Execute os Commits 4 a 7 da Secção C do plano M3 para concluir a integração com o SQL Server e a publicação do projeto.

### Commit 4: `feat(sql): base, schemas, DDL, views`
1. **Estrutura de Base de Dados & Schemas**:
   - Criar scripts reexecutáveis em `sql/ddl/` para a base `infra_sla` e schemas `stg` e `gold`.
   - Garantir criação de login sem permissões de `sa`.
2. **Tabelas do Modelo Gold (`sql/ddl/`)**:
   - Definir DDLs com tipos `DATETIME2(0)` UTC, Chaves Primárias, Chaves Estrangeiras e restrições `CHECK` (ex: `downtime_min <= eligible_min`).
   - Tabelas: `dim_date`, `dim_site`, `dim_device`, `dim_sla_contract`, `dim_penalty_tier`, `fact_incident`, `fact_outage_episode`, `fact_sla_device_daily`, `fact_sla_site_monthly`.
3. **Views de Reporting (`sql/views/`)**:
   - Criar views com `NULLIF` e `CAST` decimal explícito (evitando divisão inteira):
     - `vw_sla_site_daily`: Disponibilidade diária e cobertura por site.
     - `vw_sla_site_monthly`: SLA vs Meta, MTTR e MTBF mensal.
     - `vw_sla_device_monthly`: SLA e métricas por equipamento.
     - `vw_sla_breaches`: Identificação de violações de SLA por site/mês.
     - `vw_penalties`: Apuração de penalidades monetárias por contrato e mês.
     - `vw_data_coverage`: Mapeamento de horas sem medição válida.

### Commit 5: `feat(load): staging e promoção transacional`
1. **Conexão Spark-SQL Server**:
   - Fixar o pacote `mssql-jdbc` via `extra_packages` em `configure_spark_with_delta_pip` (garantindo a inicialização da sessão com o driver JDBC).
   - Ler credenciais a partir de variáveis de ambiente (`.env`), utilizando `trustServerCertificate=true` apenas para ambiente local.
2. **Carga em Staging & Promoção Transacional (`src/load/`)**:
   - Implementar `sqlserver_load.py` para escrita inicial das tabelas em `stg.*`.
   - Implementar `promote.sql` e execução via `pymssql` com `SET XACT_ABORT ON` para garantir atomicidade total da transação.
   - Ordem de promoção/limpeza: apagar factos antes das dimensões; inserir dimensões antes dos factos.
   - Registar auditoria de carga na tabela `gold.load_audit` (`run_id` Silver, quantidade de linhas, estado e timestamp).

### Commit 6: `ci: integração com SQL Server`
1. **Pipeline de CI (GitHub Actions)**:
   - Configurar contentor SQL Server no workflow de CI.
   - Executar testes de integração ponta a ponta (verificando se as somas e contagens em Delta são idênticas às gravadas no SQL Server e testando o rollback em caso de falha forçada).

### Commit 7: `docs: README Gold e limites`
1. **Documentação Final (`README.md`)**:
   - Documentar a arquitetura da camada Gold, esquema de penalidades, métricas MTTR/MTBF, regras de janelas temporalmente cortadas e os limites da solução.

---

## REGRAS DE RESPOSTA DO OPENBOT
- Corra a suite de testes após a conclusão dos commits.
- Responda em no máximo 2 linhas confirmando a execução dos Commits 4 a 7 e o resultado dos testes de integração com o SQL Server.
