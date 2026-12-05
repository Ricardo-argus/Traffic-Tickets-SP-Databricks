-- Top 15 infraction codes by number of month-over-month variations >= 30%
-- (minimum base of 50 fines in the comparison month, ignoring small-base
-- noise like 1 -> 2 fines). For each code the PEAK month is shown: the month
-- with the most municipalities crossing the threshold, plus the month it is
-- compared against. Only PAID fines (STATUS = 'PAGA').
WITH monthly_fines AS (
    SELECT
        g.CODIGO_INFRACAO,
        g.ID_MUNICIPIO,
        DATE_TRUNC('MONTH', g.DATA) AS MES,
        SUM(g.QUANTIDADE) AS TOTAL_MULTAS
    FROM workspace.multas_analytics.gold_multas g
    WHERE g.STATUS = 'PAGA'
    GROUP BY g.CODIGO_INFRACAO, g.ID_MUNICIPIO, DATE_TRUNC('MONTH', g.DATA)
),
with_previous_month AS (
    SELECT
        *,
        LAG(TOTAL_MULTAS) OVER (
            PARTITION BY ID_MUNICIPIO, CODIGO_INFRACAO ORDER BY MES
        ) AS TOTAL_MES_ANTERIOR,
        LAG(MES) OVER (
            PARTITION BY ID_MUNICIPIO, CODIGO_INFRACAO ORDER BY MES
        ) AS MES_ANTERIOR
    FROM monthly_fines
),
variacoes AS (
    SELECT
        CODIGO_INFRACAO,
        MES,
        MES_ANTERIOR,
        100 * (TOTAL_MULTAS - TOTAL_MES_ANTERIOR) / TOTAL_MES_ANTERIOR AS VARIACAO_PCT
    FROM with_previous_month
    WHERE TOTAL_MES_ANTERIOR >= 50
      AND ABS(100 * (TOTAL_MULTAS - TOTAL_MES_ANTERIOR) / TOTAL_MES_ANTERIOR) >= 30
),
casos_por_codigo_mes AS (
    SELECT
        CODIGO_INFRACAO,
        MES,
        MES_ANTERIOR,
        COUNT(*) AS MUNICIPIOS_AFETADOS,
        ROUND(AVG(VARIACAO_PCT), 2) AS VARIACAO_MEDIA_PCT,
        ROUND(MAX(ABS(VARIACAO_PCT)), 2) AS VARIACAO_MAXIMA_ABS_PCT
    FROM variacoes
    GROUP BY CODIGO_INFRACAO, MES, MES_ANTERIOR
),
pico_por_codigo AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY CODIGO_INFRACAO
            ORDER BY MUNICIPIOS_AFETADOS DESC, MES DESC
        ) AS RN
    FROM casos_por_codigo_mes
),
totais_por_codigo AS (
    SELECT
        CODIGO_INFRACAO,
        SUM(MUNICIPIOS_AFETADOS) AS CASOS_TOTAIS
    FROM casos_por_codigo_mes
    GROUP BY CODIGO_INFRACAO
)
SELECT
    p.CODIGO_INFRACAO,
    DATE_FORMAT(p.MES, 'yyyy-MM') AS MES_ALTERACAO,
    DATE_FORMAT(p.MES_ANTERIOR, 'yyyy-MM') AS MES_COMPARACAO,
    p.MUNICIPIOS_AFETADOS,
    p.VARIACAO_MEDIA_PCT,
    p.VARIACAO_MAXIMA_ABS_PCT,
    t.CASOS_TOTAIS
FROM pico_por_codigo p
JOIN totais_por_codigo t
    ON p.CODIGO_INFRACAO = t.CODIGO_INFRACAO
WHERE p.RN = 1
ORDER BY t.CASOS_TOTAIS DESC, p.MUNICIPIOS_AFETADOS DESC
LIMIT 15