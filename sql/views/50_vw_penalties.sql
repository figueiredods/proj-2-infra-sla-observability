/* Penalidades monetárias por contrato (site) e mês.
   A faixa aplicável é recalculada a partir de dim_penalty_tier, com as mesmas
   regras de `gold/penalties.py`:
     - disponibilidade nula (sem minutos elegíveis): sem faixa, sem penalidade;
     - disponibilidade >= meta: faixa com min_pct e max_pct nulos (0%);
     - abaixo da meta: limites semiabertos min <= disp < max, em que um
       limite nulo significa a meta do site.
   `penalty_eur_calc` e `is_penalty_consistent` permitem comparar com o valor
   materializado em gold. A view compara a disponibilidade arredondada a 6
   casas; a Gold compara o valor exato (diferença só possível no limite). */

USE infra_sla;
GO

CREATE OR ALTER VIEW gold.vw_penalties
AS
SELECT
    m.site_id,
    m.site_name,
    m.criticality,
    m.month_start,
    m.is_partial_month,
    c.target_pct,
    m.availability_pct,
    m.is_breach,
    m.penalty_pct,
    m.penalty_eur,
    c.monthly_fee_eur,
    -- 100.0 (e não 100) força aritmética decimal: evita a divisão inteira.
    CAST(
        c.monthly_fee_eur * m.penalty_pct / 100.0
        AS decimal(12, 2)
    ) AS penalty_eur_calc,
    tier.tier_id,
    tier.penalty_pct AS tier_penalty_pct,
    CAST(
        CASE
            WHEN COALESCE(tier.penalty_pct, 0) = m.penalty_pct THEN 1
            ELSE 0
        END AS bit
    ) AS is_penalty_consistent
FROM gold.vw_sla_site_monthly AS m
INNER JOIN gold.dim_sla_contract AS c
    ON c.site_id = m.site_id
-- OUTER APPLY + TOP (1): no máximo uma faixa por linha mensal, logo o join
-- nunca duplica meses (sem fan-out). OUTER mantém os meses sem faixa
-- (disponibilidade nula), que ficam com tier_id NULL.
OUTER APPLY (
    SELECT TOP (1)
        t.tier_id,
        t.penalty_pct
    FROM gold.dim_penalty_tier AS t
    WHERE m.availability_pct IS NOT NULL
      AND (
            (
                m.availability_pct >= c.target_pct
                AND t.min_pct IS NULL
                AND t.max_pct IS NULL
            )
         OR (
                m.availability_pct < c.target_pct
                AND NOT (t.min_pct IS NULL AND t.max_pct IS NULL)
                AND m.availability_pct >= COALESCE(t.min_pct, c.target_pct)
                AND m.availability_pct <  COALESCE(t.max_pct, c.target_pct)
            )
          )
    -- Desempate determinístico: se duas faixas servissem, ganha a de limite
    -- inferior mais alto (a mais favorável ao cliente).
    ORDER BY t.min_pct DESC
) AS tier;
GO
