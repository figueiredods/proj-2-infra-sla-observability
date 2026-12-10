/* Disponibilidade diária por site, somando minutos de todos os equipamentos.
   `coverage_pct` = horas com medição `ok` / (24 * equipamentos-dia).
   Divisão sempre decimal e protegida por NULLIF para evitar divisão inteira. */

USE infra_sla;
GO

CREATE OR ALTER VIEW gold.vw_sla_site_daily
AS
-- Primeiro agrega equipamento -> site/dia; só depois junta dim_site (1:1).
WITH site_daily AS (
    SELECT
        dev.site_id,
        f.date_key,
        SUM(f.eligible_min)    AS eligible_min,
        SUM(f.downtime_min)    AS downtime_min,
        SUM(f.maintenance_min) AS maintenance_min,
        SUM(f.degraded_hours)  AS degraded_hours,
        SUM(f.ok_hours)        AS ok_hours,
        COUNT_BIG(*)           AS device_days
    FROM gold.fact_sla_device_daily AS f
    INNER JOIN gold.dim_device AS dev
        ON dev.device_id = f.device_id
    GROUP BY dev.site_id, f.date_key
)
SELECT
    sd.site_id,
    s.site_name,
    s.city,
    s.region,
    s.criticality,
    sd.date_key,
    sd.eligible_min,
    sd.downtime_min,
    sd.maintenance_min,
    sd.degraded_hours,
    sd.ok_hours,
    CAST(
        CASE
            -- Dia inteiro em manutenção: disponibilidade indefinida (NULL),
            -- não 0 % nem 100 %.
            WHEN sd.eligible_min = 0 THEN NULL
            ELSE 100.0 * (sd.eligible_min - sd.downtime_min)
                 / NULLIF(sd.eligible_min, 0)
        END AS decimal(9, 6)
    ) AS availability_pct,
    CAST(
        100.0 * sd.ok_hours / NULLIF(sd.device_days * 24, 0)
        AS decimal(9, 6)
    ) AS coverage_pct
FROM site_daily AS sd
INNER JOIN gold.dim_site AS s
    ON s.site_id = sd.site_id;
GO
