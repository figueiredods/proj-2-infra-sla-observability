/* Promoção transacional stg -> gold.
   - SET XACT_ABORT ON garante que qualquer erro aborta a transação.
   - Apagar factos antes das dimensões (FK); inserir dimensões antes dos factos.
   - Cada tabela é reconciliada com o staging antes do COMMIT.
   - $(ForceFailure) = 1 força um erro no fim, para testar o rollback.

   Variáveis substituídas pelo carregador:
     $(ForceFailure)  0 ou 1
*/

-- NOCOUNT: sem mensagens "n rows affected" a poluir o pymssql.
SET NOCOUNT ON;
-- XACT_ABORT: qualquer erro de execução (FK, CHECK, THROW) anula a transação
-- inteira, em vez de deixar instruções parciais aplicadas.
SET XACT_ABORT ON;

BEGIN TRY
    BEGIN TRANSACTION;

    /* Guardas: nunca esvaziar gold a partir de um staging vazio. */
    IF NOT EXISTS (SELECT 1 FROM stg.dim_date)
        THROW 50001, N'Staging vazio: stg.dim_date.', 1;
    IF NOT EXISTS (SELECT 1 FROM stg.dim_site)
        THROW 50001, N'Staging vazio: stg.dim_site.', 1;
    IF NOT EXISTS (SELECT 1 FROM stg.dim_device)
        THROW 50001, N'Staging vazio: stg.dim_device.', 1;
    IF NOT EXISTS (SELECT 1 FROM stg.fact_sla_device_daily)
        THROW 50001, N'Staging vazio: stg.fact_sla_device_daily.', 1;
    IF NOT EXISTS (SELECT 1 FROM stg.fact_sla_site_monthly)
        THROW 50001, N'Staging vazio: stg.fact_sla_site_monthly.', 1;

    /* 1. Limpeza: factos primeiro, dimensões por último. */
    DELETE FROM gold.fact_sla_site_monthly;
    DELETE FROM gold.fact_sla_device_daily;
    DELETE FROM gold.fact_outage_episode;
    DELETE FROM gold.fact_incident;
    DELETE FROM gold.dim_penalty_tier;
    DELETE FROM gold.dim_sla_contract;
    DELETE FROM gold.dim_device;
    DELETE FROM gold.dim_site;
    DELETE FROM gold.dim_date;

    /* 2. Dimensões pela ordem das chaves estrangeiras. */
    INSERT INTO gold.dim_date (date_key, [year], [month], is_partial_month)
    SELECT date_key, [year], [month], is_partial_month
    FROM stg.dim_date;

    INSERT INTO gold.dim_site (site_id, site_name, city, region, criticality)
    SELECT site_id, site_name, city, region, criticality
    FROM stg.dim_site;

    INSERT INTO gold.dim_device (device_id, site_id, device_type, vendor, is_critical)
    SELECT device_id, site_id, device_type, vendor, is_critical
    FROM stg.dim_device;

    INSERT INTO gold.dim_sla_contract (site_id, target_pct, monthly_fee_eur)
    SELECT site_id, target_pct, monthly_fee_eur
    FROM stg.dim_sla_contract;

    INSERT INTO gold.dim_penalty_tier (tier_id, min_pct, max_pct, penalty_pct)
    SELECT tier_id, min_pct, max_pct, penalty_pct
    FROM stg.dim_penalty_tier;

    /* 3. Factos depois das dimensões. */
    INSERT INTO gold.fact_incident (
        incident_id, device_id, site_id, start_ts, end_ts,
        duration_min, availability_class, severity
    )
    SELECT
        incident_id, device_id, site_id, start_ts, end_ts,
        duration_min, availability_class, severity
    FROM stg.fact_incident;

    INSERT INTO gold.fact_outage_episode (
        device_id, start_ts, end_ts, duration_min, is_censored
    )
    SELECT device_id, start_ts, end_ts, duration_min, is_censored
    FROM stg.fact_outage_episode;

    INSERT INTO gold.fact_sla_device_daily (
        device_id, date_key, eligible_min, downtime_min,
        maintenance_min, degraded_hours, ok_hours
    )
    SELECT
        device_id, date_key, eligible_min, downtime_min,
        maintenance_min, degraded_hours, ok_hours
    FROM stg.fact_sla_device_daily;

    INSERT INTO gold.fact_sla_site_monthly (
        site_id, month_start, eligible_min, downtime_min,
        availability_pct, penalty_pct, penalty_eur
    )
    SELECT
        site_id, month_start, eligible_min, downtime_min,
        availability_pct, penalty_pct, penalty_eur
    FROM stg.fact_sla_site_monthly;

    /* 4. Reconciliação staging <-> gold, tabela a tabela. */
    -- Variável de tabela: contagens stg vs gold lidas DENTRO da transação.
    DECLARE @counts TABLE (
        table_name  varchar(64) NOT NULL,
        stg_rows    bigint      NOT NULL,
        gold_rows   bigint      NOT NULL
    );

    INSERT INTO @counts (table_name, stg_rows, gold_rows)
    SELECT 'dim_date', (SELECT COUNT_BIG(*) FROM stg.dim_date),
           (SELECT COUNT_BIG(*) FROM gold.dim_date)
    UNION ALL
    SELECT 'dim_site', (SELECT COUNT_BIG(*) FROM stg.dim_site),
           (SELECT COUNT_BIG(*) FROM gold.dim_site)
    UNION ALL
    SELECT 'dim_device', (SELECT COUNT_BIG(*) FROM stg.dim_device),
           (SELECT COUNT_BIG(*) FROM gold.dim_device)
    UNION ALL
    SELECT 'dim_sla_contract', (SELECT COUNT_BIG(*) FROM stg.dim_sla_contract),
           (SELECT COUNT_BIG(*) FROM gold.dim_sla_contract)
    UNION ALL
    SELECT 'dim_penalty_tier', (SELECT COUNT_BIG(*) FROM stg.dim_penalty_tier),
           (SELECT COUNT_BIG(*) FROM gold.dim_penalty_tier)
    UNION ALL
    SELECT 'fact_incident', (SELECT COUNT_BIG(*) FROM stg.fact_incident),
           (SELECT COUNT_BIG(*) FROM gold.fact_incident)
    UNION ALL
    SELECT 'fact_outage_episode', (SELECT COUNT_BIG(*) FROM stg.fact_outage_episode),
           (SELECT COUNT_BIG(*) FROM gold.fact_outage_episode)
    UNION ALL
    SELECT 'fact_sla_device_daily', (SELECT COUNT_BIG(*) FROM stg.fact_sla_device_daily),
           (SELECT COUNT_BIG(*) FROM gold.fact_sla_device_daily)
    UNION ALL
    SELECT 'fact_sla_site_monthly', (SELECT COUNT_BIG(*) FROM stg.fact_sla_site_monthly),
           (SELECT COUNT_BIG(*) FROM gold.fact_sla_site_monthly);

    IF EXISTS (SELECT 1 FROM @counts WHERE stg_rows <> gold_rows)
    BEGIN
        DECLARE @divergent varchar(64) = (
            SELECT TOP (1) table_name
            FROM @counts
            WHERE stg_rows <> gold_rows
            ORDER BY table_name
        );
        DECLARE @message nvarchar(500) =
            N'Contagem divergente: ' + @divergent + N'.';
        THROW 50002, @message, 1;
    END

    /* 5. Falha forçada para provar o rollback nos testes de integração. */
    IF $(ForceFailure) = 1
        THROW 50003, N'Falha forçada: rollback da promoção.', 1;

    COMMIT TRANSACTION;
END TRY
BEGIN CATCH
    -- Desfaz tudo e relança o erro original para o carregador o auditar.
    IF @@TRANCOUNT > 0
        ROLLBACK TRANSACTION;
    THROW;
END CATCH;
GO
