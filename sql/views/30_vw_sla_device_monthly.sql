/* SLA mensal por equipamento: disponibilidade, cobertura, MTTR e MTBF.
   A meta e a mensalidade vêm do contrato do site do equipamento.
   MTBF conta episódios consolidados (fact_outage_episode) iniciados no mês. */

USE infra_sla;
GO

CREATE OR ALTER VIEW gold.vw_sla_device_monthly
AS
WITH device_month AS (
    SELECT
        f.device_id,
        CAST(DATEFROMPARTS(YEAR(f.date_key), MONTH(f.date_key), 1) AS date) AS month_start,
        SUM(f.eligible_min)    AS eligible_min,
        SUM(f.downtime_min)    AS downtime_min,
        SUM(f.maintenance_min) AS maintenance_min,
        SUM(f.degraded_hours)  AS degraded_hours,
        SUM(f.ok_hours)        AS ok_hours,
        COUNT_BIG(*)           AS days
    FROM gold.fact_sla_device_daily AS f
    GROUP BY
        f.device_id,
        DATEFROMPARTS(YEAR(f.date_key), MONTH(f.date_key), 1)
),
mttr AS (
    SELECT
        e.device_id,
        -- Mês do FIM do episódio. O -1 segundo faz um fim às 00:00 de dia 1
        -- contar no mês anterior (o episódio terminou nesse mês, à meia-noite).
        CAST(
            DATEADD(month, DATEDIFF(month, 0, DATEADD(second, -1, e.end_ts)), 0)
            AS date
        ) AS month_start,
        CAST(
            SUM(CAST(e.duration_min AS decimal(18, 2))) / NULLIF(COUNT_BIG(*), 0)
            AS decimal(12, 2)
        ) AS mttr_min
    FROM gold.fact_outage_episode AS e
    -- Episódios censurados (ainda abertos no fim da janela) não têm duração
    -- real conhecida: entrariam no MTTR com um valor artificialmente baixo.
    WHERE e.is_censored = 0
    GROUP BY
        e.device_id,
        CAST(
            DATEADD(month, DATEDIFF(month, 0, DATEADD(second, -1, e.end_ts)), 0)
            AS date
        )
),
failures AS (
    -- MTBF: uma falha = um episódio consolidado, contado no mês de INÍCIO.
    SELECT
        e.device_id,
        CAST(
            DATEADD(month, DATEDIFF(month, 0, e.start_ts), 0)
            AS date
        ) AS month_start,
        COUNT_BIG(*) AS failure_count
    FROM gold.fact_outage_episode AS e
    GROUP BY
        e.device_id,
        CAST(
            DATEADD(month, DATEDIFF(month, 0, e.start_ts), 0)
            AS date
        )
)
SELECT
    dm.device_id,
    dev.site_id,
    dev.device_type,
    dev.vendor,
    dev.is_critical,
    dm.month_start,
    dm.eligible_min,
    dm.downtime_min,
    dm.maintenance_min,
    dm.degraded_hours,
    dm.ok_hours,
    CAST(
        CASE
            WHEN dm.eligible_min = 0 THEN NULL
            ELSE 100.0 * (dm.eligible_min - dm.downtime_min)
                 / NULLIF(dm.eligible_min, 0)
        END AS decimal(9, 6)
    ) AS availability_pct,
    CAST(
        100.0 * dm.ok_hours / NULLIF(dm.days * 24, 0)
        AS decimal(9, 6)
    ) AS coverage_pct,
    c.target_pct,
    CAST(
        CASE
            WHEN dm.eligible_min = 0 THEN 0
            WHEN 100.0 * (dm.eligible_min - dm.downtime_min)
                 / NULLIF(dm.eligible_min, 0) >= c.target_pct THEN 0
            ELSE 1
        END AS bit
    ) AS is_breach,
    mt.mttr_min,
    CAST(
        CASE
            WHEN f.failure_count IS NULL OR f.failure_count = 0 THEN NULL
            ELSE (dm.eligible_min - dm.downtime_min)
                 / CAST(f.failure_count AS decimal(18, 6))
        END AS decimal(12, 2)
    ) AS mtbf_min
-- Todas as CTE estão ao grão (equipamento, mês): os joins são 1:1 (sem fan-out).
FROM device_month AS dm
INNER JOIN gold.dim_device AS dev
    ON dev.device_id = dm.device_id
INNER JOIN gold.dim_sla_contract AS c
    ON c.site_id = dev.site_id
LEFT JOIN mttr AS mt
    ON mt.device_id = dm.device_id
   AND mt.month_start = dm.month_start
LEFT JOIN failures AS f
    ON f.device_id = dm.device_id
   AND f.month_start = dm.month_start;
GO
