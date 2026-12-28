# Gold layer: gold_multas build from silver, metrics and parquet export.

import io
import os
import sys
import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col
from pathlib import Path
try:
    SRC = str(Path(__file__).resolve().parent.parent)
except NameError:
    _repo = Path.cwd().parents[1]
    _env = _repo / ".env"
    if _env.is_file():
        for _line in _env.read_text().splitlines():
            _k, _, _v = _line.partition("=")
            if _k.strip().startswith("MULTAS_"):
                os.environ.setdefault(_k.strip(), _v.strip())
    SRC = os.getenv("MULTAS_SRC", str(_repo / "src"))
sys.path.insert(0, SRC)

from common.io_delta import (
    GOLD_KEY_CONSTRAINTS,
    apply_key_constraints,
    write_delta_table,
    write_metric_from_sql,
)
from common.logging_utils import setup_logging
from common.spark_utils import get_spark_session

from common.config import (
    PARQUET_SEVERITY_MUNICIPALITIES,
    TBL_GOLD_FINES,
    TBL_INFRACOES,
    TBL_MUNICIPALITIES,
    TBL_METRICS_SEVERITY,
    TBL_METRICS_MUNICIPALITIES,
    TBL_METRICS_PAID_BY_VEHICLE,
    TBL_METRICS_TOP_INFRACOES_PAID,
    TBL_METRICS_TOP_INFRACOES_OVERDUE,
    TBL_METRICS_VEHICLE,
    TBL_SILVER_OVERDUE,
    TBL_SILVER_PAID,
    TBL_VEHICLE_CATEGORIES,
    TBL_VEHICLE_TYPES,
)

log = setup_logging("gold_lake")

# Value used to fill vehicle columns that were not reported (matches the silver dims)
UNIDENTIFIED_VEHICLE = "Nao Identificado"

# Columns carried from the silver tables into the gold grain
GOLD_COLUMNS = [
    "ID_MUNICIPIO", "CODIGO_INFRACAO", "UF_PLACA_VEICULO",
    "TIPO_VEICULO", "CATEGORIA_VEICULO", "QUANTIDADE", "DATA", "STATUS",
]

# Final column order: each surrogate key sits exactly where the description used to be
GOLD_ORDER = [
    "ID_MUNICIPIO", "CODIGO_INFRACAO", "UF_PLACA_VEICULO",
    "ID_TIPO_VEICULO", "ID_CATEGORIA_VEICULO", "QUANTIDADE", "VALOR_TOTAL", "DATA", "STATUS",
]

#Build the gold table by unioning the two silver fine sources, swapping the vehicle description columns for their surrogate keys and pricing each row
def build_gold_fines(paid: DataFrame, overdue: DataFrame, vehicle_types: DataFrame, vehicle_categories: DataFrame, infracoes: DataFrame) -> DataFrame:
    fines = (
        paid.select(*GOLD_COLUMNS)
            .unionByName(overdue.select(*GOLD_COLUMNS))
            .fillna({
                "TIPO_VEICULO": UNIDENTIFIED_VEHICLE,
                "CATEGORIA_VEICULO": UNIDENTIFIED_VEHICLE,
            })
    )
    return (
        fines.join(vehicle_types, on="TIPO_VEICULO", how="left")
            .join(vehicle_categories, on="CATEGORIA_VEICULO", how="left")
            .join(infracoes.select("CODIGO_INFRACAO", "VALOR_ESTIMADO"), on="CODIGO_INFRACAO", how="left")
            .withColumn("VALOR_TOTAL", (col("QUANTIDADE") * col("VALOR_ESTIMADO")).cast("DECIMAL(18,2)"))
            .select(*GOLD_ORDER)
    )

# METRICS BY MUNICIPALITY
SQL_METRICS_MUNICIPALITIES = f"""
SELECT
    SUM(g.quantidade) AS total_multas,
    CASE 
        WHEN m.MUNICIPIO IS NULL THEN 'OUTROS'
        ELSE m.MUNICIPIO
    END AS municipio,
    CASE 
        WHEN SUM(g.quantidade) > 250 THEN 'ALTO'
        WHEN SUM(g.quantidade) > 100 THEN 'MEDIO'
        ELSE 'BAIXA'
    END AS impacto_regional
FROM gold g
LEFT JOIN {TBL_MUNICIPALITIES} m 
    ON m.ID_MUNICIPIO = g.ID_MUNICIPIO
WHERE g.STATUS = 'VENCIDA'
GROUP BY m.MUNICIPIO
ORDER BY total_multas DESC
"""

# METRICS BY VEHICLE TYPE
# gold_multas stores only the surrogate key; the description comes from the dim.
SQL_METRICS_VEHICLE = f"""
SELECT 
    t.TIPO_VEICULO AS tipo_veiculo,
    SUM(g.quantidade) AS total_multas
FROM gold g
LEFT JOIN {TBL_VEHICLE_TYPES} t
    ON t.ID_TIPO_VEICULO = g.ID_TIPO_VEICULO
WHERE g.STATUS = 'VENCIDA'
GROUP BY t.TIPO_VEICULO
ORDER BY total_multas DESC
"""

# METRICS BY SEVERITY (MONTH/YEAR)
SQL_METRICS_SEVERITY = f"""
SELECT 
    CASE WHEN i.NATUREZA IS NULL THEN 'DESCONHECIDA' ELSE i.NATUREZA END AS gravidade,
    SUM(g.quantidade) AS total_multas,
    EXTRACT(MONTH FROM g.DATA) AS mes,
    EXTRACT(YEAR FROM g.DATA) AS ano
FROM gold g
LEFT JOIN {TBL_INFRACOES} i 
    ON i.CODIGO_INFRACAO = g.CODIGO_INFRACAO
WHERE g.STATUS = 'VENCIDA'
GROUP BY gravidade, mes, ano
ORDER BY total_multas DESC
"""

# Metric for the quantity of paid fines per date and vehicle type since 2025
SQL_METRICS_PAID_BY_VEHICLE = f"""
WITH paid_per_vehicle AS (
    SELECT
        g.DATA,
        SUM(g.QUANTIDADE) AS quantidade_multas_pagas,
        t.TIPO_VEICULO
    FROM gold g
    LEFT JOIN {TBL_VEHICLE_TYPES} t
        ON t.ID_TIPO_VEICULO = g.ID_TIPO_VEICULO
    WHERE g.STATUS = 'PAGA'
    GROUP BY g.DATA, t.TIPO_VEICULO
)

SELECT
quantidade_multas_pagas, 
CASE
    WHEN quantidade_multas_pagas > 50000 THEN 'HIGH QUANTITY'
    WHEN quantidade_multas_pagas > 20000 THEN 'MEDIUM QUANTITY'
ELSE 'LOW QUANTITY'
END AS Status_quantidade, 
TIPO_VEICULO, 
DATA 
FROM paid_per_vehicle
WHERE to_date(DATA) >= '2025-10-30'
AND DATA <= '2026-09-01'
ORDER BY quantidade_multas_pagas DESC;"""

# TOP 20 INFRACTIONS BY PAID QUANTITY PER VEHICLE TYPE
# For each vehicle type, the 20 infractions with the most paid fines.
SQL_METRICS_TOP_INFRACOES_PAID = f"""
WITH pagamentos AS (
    SELECT
        t.TIPO_VEICULO AS tipo_veiculo,
        g.CODIGO_INFRACAO,
        SUM(g.QUANTIDADE) AS total_pagamentos
    FROM gold g
    LEFT JOIN {TBL_VEHICLE_TYPES} t
        ON t.ID_TIPO_VEICULO = g.ID_TIPO_VEICULO
    WHERE g.STATUS = 'PAGA'
    GROUP BY t.TIPO_VEICULO, g.CODIGO_INFRACAO
),
ranked AS (
    SELECT
        tipo_veiculo,
        CODIGO_INFRACAO,
        total_pagamentos,
        ROW_NUMBER() OVER (
            PARTITION BY tipo_veiculo
            ORDER BY total_pagamentos DESC, CODIGO_INFRACAO
        ) AS ranking
    FROM pagamentos
)
SELECT
    r.tipo_veiculo,
    r.ranking,
    r.CODIGO_INFRACAO,
    CASE
        WHEN i.DESCRICAO_INFRACAO IS NULL THEN 'DESCONHECIDA'
        ELSE i.DESCRICAO_INFRACAO
    END AS descricao_infracao,
    r.total_pagamentos
FROM ranked r
LEFT JOIN {TBL_INFRACOES} i
    ON i.CODIGO_INFRACAO = r.CODIGO_INFRACAO
WHERE r.ranking <= 20
ORDER BY r.tipo_veiculo, r.ranking"""

# TOP 20 INFRACTIONS BY OVERDUE QUANTITY PER VEHICLE TYPE
# For each vehicle type, the 20 infractions with the most overdue fines.
SQL_METRICS_TOP_INFRACOES_OVERDUE = f"""
WITH vencidas AS (
    SELECT
        t.TIPO_VEICULO AS tipo_veiculo,
        g.CODIGO_INFRACAO,
        SUM(g.QUANTIDADE) AS total_vencidas
    FROM gold g
    LEFT JOIN {TBL_VEHICLE_TYPES} t
        ON t.ID_TIPO_VEICULO = g.ID_TIPO_VEICULO
    WHERE g.STATUS = 'VENCIDA'
    GROUP BY t.TIPO_VEICULO, g.CODIGO_INFRACAO
),
ranked AS (
    SELECT
        tipo_veiculo,
        CODIGO_INFRACAO,
        total_vencidas,
        ROW_NUMBER() OVER (
            PARTITION BY tipo_veiculo
            ORDER BY total_vencidas DESC, CODIGO_INFRACAO
        ) AS ranking
    FROM vencidas
)
SELECT
    r.tipo_veiculo,
    r.ranking,
    r.CODIGO_INFRACAO,
    CASE
        WHEN i.DESCRICAO_INFRACAO IS NULL THEN 'DESCONHECIDA'
        ELSE i.DESCRICAO_INFRACAO
    END AS descricao_infracao,
    r.total_vencidas
FROM ranked r
LEFT JOIN {TBL_INFRACOES} i
    ON i.CODIGO_INFRACAO = r.CODIGO_INFRACAO
WHERE r.ranking <= 20
ORDER BY r.tipo_veiculo, r.ranking"""

# SEVERE INFRACTIONS BY MUNICIPALITY metrics (parquet export)
SQL_SEVERITY_BY_MUNICIPALITY = f"""
SELECT 
    g.ID_MUNICIPIO,
    m.MUNICIPIO,
    SUM(g.quantidade) AS total_multas
FROM {TBL_GOLD_FINES} g 
LEFT JOIN {TBL_INFRACOES} i 
    ON i.CODIGO_INFRACAO = g.codigo_infracao
LEFT JOIN {TBL_MUNICIPALITIES} m 
    ON m.ID_MUNICIPIO = g.ID_MUNICIPIO
WHERE g.STATUS = 'VENCIDA'
AND i.NATUREZA = 'GRAVISSIMA'
GROUP BY g.ID_MUNICIPIO, m.MUNICIPIO
ORDER BY total_multas DESC"""

# Gold metrics registry: target table -> {sql, description}.
METRICS = {
    TBL_METRICS_MUNICIPALITIES: {"sql": SQL_METRICS_MUNICIPALITIES, "description": "overdue fines by municipality"},
    TBL_METRICS_VEHICLE: {"sql": SQL_METRICS_VEHICLE, "description": "overdue fines by vehicle type"},
    TBL_METRICS_SEVERITY: {"sql": SQL_METRICS_SEVERITY, "description": "overdue fines by severity, month and year"},
    TBL_METRICS_PAID_BY_VEHICLE: {"sql": SQL_METRICS_PAID_BY_VEHICLE, "description": "paid fines by date and vehicle type"},
    TBL_METRICS_TOP_INFRACOES_PAID: {"sql": SQL_METRICS_TOP_INFRACOES_PAID, "description": "top 20 infractions by paid quantity per vehicle type"},
    TBL_METRICS_TOP_INFRACOES_OVERDUE: {"sql": SQL_METRICS_TOP_INFRACOES_OVERDUE, "description": "top 20 infractions by overdue quantity per vehicle type"},
}

# Exports one of the metrics to parquet
def export_severity_by_municipality(results) -> None:
    df = pd.DataFrame([r.asDict() for r in results])
    try:
        df.to_parquet(PARQUET_SEVERITY_MUNICIPALITIES, index=False)
    except PermissionError:
        buf = io.BytesIO()
        df.to_parquet(buf, index=False)
        with open(PARQUET_SEVERITY_MUNICIPALITIES, "wb") as f:
            f.write(buf.getbuffer())

#Runs the function that creates the Delta metrics using the gold layer
def main(spark: SparkSession = None) -> None:
    spark = spark or get_spark_session()

    # Build and write the fines table from the silver layer
    silver_paid = spark.table(TBL_SILVER_PAID)
    silver_overdue = spark.table(TBL_SILVER_OVERDUE)
    gold_fines = build_gold_fines(
        silver_paid, silver_overdue,
        spark.table(TBL_VEHICLE_TYPES), spark.table(TBL_VEHICLE_CATEGORIES),
        spark.table(TBL_INFRACOES),
    )
    write_delta_table(spark, gold_fines, TBL_GOLD_FINES)

    # Register the fact primary key + star-schema foreign keys in Unity
    # Catalog (idempotent: re-applies anything a table overwrite may have dropped)
    apply_key_constraints(spark, GOLD_KEY_CONSTRAINTS)
    log.info("[gold] gold_multas built from silver and written (keys registered)")

    # Read the fines table
    gold = spark.table(TBL_GOLD_FINES)
    log.info("[gold] gold_multas read: %d rows", gold.count())
    gold.createOrReplaceTempView("gold")

    for step, (table, metric) in enumerate(METRICS.items(), start=1):
        log.info("[gold] STEP %d: writing %s (%s)...", step, table, metric["description"])
        write_metric_from_sql(spark, metric["sql"], table)

    results = spark.sql(SQL_SEVERITY_BY_MUNICIPALITY).collect()
    log.info("[gold] STEP 5: exporting parquet with %d municipalities...", len(results))
    try:
        export_severity_by_municipality(results)
    except Exception:
        log.warning("[gold] STEP 5 skipped: cannot write %s (read-only filesystem "
                    "on this compute). Delta tables above were written successfully.",
                    PARQUET_SEVERITY_MUNICIPALITIES, exc_info=True)
    log.info("[gold] GOLD PIPELINE FINISHED")

if __name__ == "__main__":
    main()
