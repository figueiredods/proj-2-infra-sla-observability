/* SLA mensal por site: disponibilidade vs meta, MTTR, MTBF e penalidade.
   - MTTR: média das falhas terminadas no mês do fim; is_censored fica de fora.
   - Um fim exatamente à meia-noite pertence ao mês anterior (DATEADD(second,-1)).
   - MTBF: minutos elegíveis não indisponíveis por falha iniciada no mês.
     Falha = episódio consolidado (fact_outage_episode), não incidente bruto:
     incidentes sobrepostos ou contíguos contam uma única vez. */

USE infra_sla;
GO

CREATE OR ALTER VIEW gold.vw_sla_site_monthly
AS
WITH month_dim AS (
    SELECT
        [year],
        [month],
        -- SQL Server não aceita MAX sobre bit (erro 8117): converte para
        -- tinyint, agrega e volta a bit.
        CAST(MAX(CAST(is_partial_month AS tinyint)) AS bit) AS is_partial_month
    FROM gold.dim_date
    GROUP BY [year], [month]
),
mttr AS (
    SELECT
        dev.site_id,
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
    INNER JOIN gold.dim_device AS dev
        ON dev.device_id = e.device_id
    -- Episódios censurados (ainda abertos no fim da janela) não têm duração
    -- real conhecida: entrariam no MTTR com um valor artificialmente baixo.
    WHERE e.is_censored = 0
    GROUP BY
        dev.site_id,
        CAST(
            DATEADD(month, DATEDIFF(month, 0, DATEADD(second, -1, e.end_ts)), 0)
            AS date
        )
),
failures AS (
    -- MTBF: uma falha = um episódio consolidado, contado no mês de INÍCIO.
    SELECT
        dev.site_id,
        CAST(
            DATEADD(month, DATEDIFF(month, 0, e.start_ts), 0)
            AS date
        ) AS month_start,
        COUNT_BIG(*) AS failure_count
    FROM gold.fact_outage_episode AS e
    INNER JOIN gold.dim_device AS dev
        ON dev.device_id = e.device_id
    GROUP BY
        dev.site_id,
        CAST(
            DATEADD(month, DATEDIFF(month, 0, e.start_ts), 0)
            AS date
        )
)
SELECT
    m.site_id,
    s.site_name,
    s.criticality,
    m.month_start,
    COALESCE(month_dim.is_partial_month, 1) AS is_partial_month,
    m.eligible_min,
    m.downtime_min,
    m.availability_pct,
    c.target_pct,
    c.monthly_fee_eur,
    CAST(
        CASE
            WHEN m.availability_pct IS NULL THEN 0
            WHEN m.availability_pct >= c.target_pct THEN 0
            ELSE 1
        END AS bit
    ) AS is_breach,
    mt.mttr_min,
    CAST(
        CASE
            WHEN f.failure_count IS NULL OR f.failure_count = 0 THEN NULL
            ELSE (m.eligible_min - m.downtime_min)
                 / CAST(f.failure_count AS decimal(18, 6))
        END AS decimal(12, 2)
    ) AS mtbf_min,
    m.penalty_pct,
    m.penalty_eur
-- Cada CTE já vem agregada ao grão (site, mês): os LEFT JOIN abaixo são 1:1
-- e não multiplicam linhas (sem fan-out nas somas de minutos e euros).
FROM gold.fact_sla_site_monthly AS m
INNER JOIN gold.dim_site AS s
    ON s.site_id = m.site_id
INNER JOIN gold.dim_sla_contract AS c
    ON c.site_id = m.site_id
LEFT JOIN month_dim
    ON month_dim.[year] = YEAR(m.month_start)
   AND month_dim.[month] = MONTH(m.month_start)
LEFT JOIN mttr AS mt
    ON mt.site_id = m.site_id
   AND mt.month_start = m.month_start
LEFT JOIN failures AS f
    ON f.site_id = m.site_id
   AND f.month_start = m.month_start;
GO
