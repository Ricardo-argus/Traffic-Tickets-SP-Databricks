-- FINES_PCT_VARIATION.SQL
--
-- Standalone SQL version of the former dbt macro fines_pct_variation:
-- month-over-month percentage variation of fines per municipality for one
-- infraction code, keeping only the municipalities where the ABSOLUTE
-- variation reached a minimum threshold.
--
-- Change the literals in the query to adjust:
--   '5010-%'  -> '5010' matches every desdobramento (5010-0, 5010-1, ...);
--               '5010-0' matches exactly one code (use = instead of LIKE)
--   30        -> keeps variations >= 30% in absolute value (rise OR fall)
--   50        -> minimum number of fines in the PREVIOUS month for the
--               comparison to count (ignores small-base noise: a municipality
--               going 1 -> 2 fines reads as +100%)
--   STATUS    -> optional: add "AND g.STATUS = 'PAGA'/'VENCIDA'" (none = both)
--
-- Notes: a municipality with no fines in a month has no row for that month, so
-- LAG compares against the LAST month with data, not the previous calendar month.
-- TOTAL_MES_ANTERIOR >= 50 also protects the division
-- (0 would mean infinite variation).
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
WHERE TOTAL_MES_ANTERIOR >= 50
  AND ABS(100 * (TOTAL_MULTAS - TOTAL_MES_ANTERIOR) / TOTAL_MES_ANTERIOR)
      >= 30
ORDER BY VARIACAO_PCT DESC