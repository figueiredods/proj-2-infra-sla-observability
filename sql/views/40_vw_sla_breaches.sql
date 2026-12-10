/* Violações de SLA por site e mês: disponibilidade abaixo da meta contratada.
   Valores nulos (sem minutos elegíveis) não são violações. */

USE infra_sla;
GO

CREATE OR ALTER VIEW gold.vw_sla_breaches
AS
SELECT
    m.site_id,
    m.site_name,
    m.criticality,
    m.month_start,
    m.is_partial_month,
    m.availability_pct,
    m.target_pct,
    CAST(m.target_pct - m.availability_pct AS decimal(9, 6)) AS gap_pct,
    m.downtime_min,
    m.eligible_min,
    m.penalty_pct,
    m.penalty_eur
FROM gold.vw_sla_site_monthly AS m
WHERE m.is_breach = 1;
GO
