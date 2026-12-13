#Shared constants for the pipeline: catalog, paths and table names.


import os
from pathlib import Path

CATALOG = os.getenv("MULTAS_CATALOG", "workspace")
SCHEMA = os.getenv("MULTAS_SCHEMA", "multas_analytics")

# File paths (source CSVs and exported parquet) 
DATA_DIR = os.getenv("MULTAS_DATA_DIR", str(Path(__file__).resolve().parents[2] / "data"))
CSV_PAID = f"{DATA_DIR}/multas_pagas_*.csv"
CSV_OVERDUE = f"{DATA_DIR}/multas_vencidas_*.csv"
CSV_INFRACTIONS = f"{DATA_DIR}/tabela-codigo-infracoes-renainf.csv"
PARQUET_SEVERITY_MUNICIPALITIES = f"{DATA_DIR}/multas_gravidade_per_municipality.parquet"

# Delta tables — fully qualified (catalog.schema.table):
TBL_BRONZE_PAID = f"{CATALOG}.{SCHEMA}.multas_pagas"
TBL_BRONZE_OVERDUE = f"{CATALOG}.{SCHEMA}.multas_vencidas"
TBL_BRONZE_INFRACTIONS = f"{CATALOG}.{SCHEMA}.infracoes_codes"
# Stipulated infractions snapshot (all fines codes with gravidade/fator/valor) —
TBL_BRONZE_INFRACTIONS_UPDATED = f"{CATALOG}.{SCHEMA}.infracoes_atualizadas"

TBL_MUNICIPALITIES = f"{CATALOG}.{SCHEMA}.municipios"
TBL_VEHICLE_TYPES = f"{CATALOG}.{SCHEMA}.tipos_veiculo"
TBL_VEHICLE_CATEGORIES = f"{CATALOG}.{SCHEMA}.categorias_veiculo"
TBL_INFRACOES = f"{CATALOG}.{SCHEMA}.infracoes"
TBL_SILVER_PAID = f"{CATALOG}.{SCHEMA}.silver_pagas"
TBL_SILVER_OVERDUE = f"{CATALOG}.{SCHEMA}.silver_vencidas"
TBL_GOLD_FINES = f"{CATALOG}.{SCHEMA}.gold_multas"

# Gold metrics — same schema as every other table (multas_analytics)
TBL_METRICS_MUNICIPALITIES = f"{CATALOG}.{SCHEMA}.multas_metricas_municipios"
TBL_METRICS_VEHICLE = f"{CATALOG}.{SCHEMA}.multas_metricas_veiculo"
TBL_METRICS_SEVERITY = f"{CATALOG}.{SCHEMA}.multas_metricas_gravidade"
TBL_METRICS_PAID_BY_VEHICLE = f"{CATALOG}.{SCHEMA}.quantidade_multas_pagas_por_veiculo"
