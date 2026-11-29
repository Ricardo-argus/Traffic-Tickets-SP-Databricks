-- Municipalities where fines of infraction code 5010 varied >= 30%
-- month over month. Change the literals below to analyze another code,
-- threshold (e.g. '5010-0' with = instead of LIKE for one exact code).
-- Only PAID fines (g.STATUS = 'PAGA'); change or remove it to analyze others.
WITH monthly_fines AS (
    SELECT
        g.ID_MUNICIPIO,
        m.MUNICIPIO,
        DATE_TRUNC('MONTH', g.DATA) AS MES,
        SUM(g.QUANTIDADE) AS TOTAL_MULTAS
    FROM workspace.multas_analytics.gold_multas g
    LEFT JOIN workspace.multas_analytics.municipios m
        ON g.ID_MUNICIPIO = m.ID_MUNICIPIO
    WHERE g.CODIGO_INFRACAO LIKE '5010-%'
      AND g.STATUS = 'PAGA'
    GROUP BY g.ID_MUNICIPIO, m.MUNICIPIO, DATE_TRUNC('MONTH', g.DATA)
),
with_previous_month AS (
    SELECT
        *,
        LAG(TOTAL_MULTAS) OVER (
            PARTITION BY ID_MUNICIPIO
            ORDER BY MES
        ) AS TOTAL_MES_ANTERIOR
    FROM monthly_fines
)
SELECT
    ID_MUNICIPIO,
    MUNICIPIO,
    DATE_FORMAT(MES, 'yyyy-MM') AS MES,
    TOTAL_MES_ANTERIOR,
    TOTAL_MULTAS,
    ROUND(
        100 * (TOTAL_MULTAS - TOTAL_MES_ANTERIOR) / TOTAL_MES_ANTERIOR,
        2
    ) AS VARIACAO_PCT
FROM with_previous_month
WHERE TOTAL_MES_ANTERIOR >= 1
  AND ABS(100 * (TOTAL_MULTAS - TOTAL_MES_ANTERIOR) / TOTAL_MES_ANTERIOR)
      >= 30
ORDER BY VARIACAO_PCT DESC