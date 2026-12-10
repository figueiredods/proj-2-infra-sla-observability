/* Cobertura de medição: horas sem medição válida por equipamento e dia.
   `ok_hours` conta linhas com measurement_status = 'ok'; as restantes horas
   do dia ficam como ausência de medição, mesmo quando há estado reportado. */

USE infra_sla;
GO

CREATE OR ALTER VIEW gold.vw_data_coverage
AS
SELECT
    f.device_id,
    dev.site_id,
    dev.device_type,
    f.date_key,
    f.ok_hours,
    CAST(24 - f.ok_hours AS int) AS missing_hours,
    f.degraded_hours,
    CAST(
        100.0 * f.ok_hours / NULLIF(24, 0)
        AS decimal(9, 6)
    ) AS coverage_pct
FROM gold.fact_sla_device_daily AS f
INNER JOIN gold.dim_device AS dev
    ON dev.device_id = f.device_id;
GO
