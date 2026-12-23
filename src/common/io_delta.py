# Reading and writing Delta tables.
import logging
import traceback
from pyspark.sql import DataFrame, SparkSession

from common.config import (
    CATALOG,
    SCHEMA,
    TBL_GOLD_FINES,
    TBL_INFRACOES,
    TBL_MUNICIPALITIES,
    TBL_SILVER_OVERDUE,
    TBL_SILVER_PAID,
    TBL_VEHICLE_CATEGORIES,
    TBL_VEHICLE_TYPES,
)
from common.logging_utils import setup_logging

log = setup_logging("io_delta")

# Writes `df` as a Delta table in overwrite mode.
def write_delta_table(spark: SparkSession, df: DataFrame, table: str) -> int:

    n = df.count()
    try:
        writer = df.write.format("delta").mode("overwrite")
        if spark.catalog.tableExists(table):
            writer = writer.option("overwriteSchema", "true")
        writer.saveAsTable(table)
    except Exception:
        log.error("[io_delta] FAILED to write %s:\n%s", table, traceback.format_exc())
        raise
    log.info("[io_delta] %s written: %d rows", table, n)
    return n

# Runs a SQL query and writes its result as a Delta table.
def write_metric_from_sql(spark: SparkSession, sql: str, table: str) -> int:
    return write_delta_table(spark, spark.sql(sql), table)

# silver fact table.
SILVER_KEY_CONSTRAINTS = [
    (TBL_MUNICIPALITIES, "pk_municipios", "PRIMARY KEY (ID_MUNICIPIO)", ["ID_MUNICIPIO"]),
    (TBL_VEHICLE_TYPES, "pk_tipos_veiculo", "PRIMARY KEY (ID_TIPO_VEICULO)", ["ID_TIPO_VEICULO"]),
    (TBL_VEHICLE_CATEGORIES, "pk_categorias_veiculo", "PRIMARY KEY (ID_CATEGORIA_VEICULO)", ["ID_CATEGORIA_VEICULO"]),
    (TBL_INFRACOES, "pk_infracoes", "PRIMARY KEY (CODIGO_INFRACAO)", ["CODIGO_INFRACAO"]),
    (TBL_SILVER_PAID, "pk_silver_pagas", "PRIMARY KEY (ID_MULTA)", ["ID_MULTA"]),
    (TBL_SILVER_OVERDUE, "pk_silver_vencidas", "PRIMARY KEY (ID_MULTA)", ["ID_MULTA"]),
]

# Gold: composite primary key of the fact grain + the four star-schema
# foreign keys from the fact to its dimensions.
GOLD_KEY_CONSTRAINTS = [
    (TBL_GOLD_FINES, "pk_gold_multas",
     "PRIMARY KEY (ID_MUNICIPIO, CODIGO_INFRACAO, UF_PLACA_VEICULO, "
     "ID_TIPO_VEICULO, ID_CATEGORIA_VEICULO, DATA, STATUS)",
     ["ID_MUNICIPIO", "CODIGO_INFRACAO", "UF_PLACA_VEICULO",
      "ID_TIPO_VEICULO", "ID_CATEGORIA_VEICULO", "DATA", "STATUS"]),
    (TBL_GOLD_FINES, "fk_gold_multas_municipios",
     f"FOREIGN KEY (ID_MUNICIPIO) REFERENCES {TBL_MUNICIPALITIES} (ID_MUNICIPIO)", []),
    (TBL_GOLD_FINES, "fk_gold_multas_tipos_veiculo",
     f"FOREIGN KEY (ID_TIPO_VEICULO) REFERENCES {TBL_VEHICLE_TYPES} (ID_TIPO_VEICULO)", []),
    (TBL_GOLD_FINES, "fk_gold_multas_categorias_veiculo",
     f"FOREIGN KEY (ID_CATEGORIA_VEICULO) REFERENCES {TBL_VEHICLE_CATEGORIES} (ID_CATEGORIA_VEICULO)", []),
    (TBL_GOLD_FINES, "fk_gold_multas_infracoes",
     f"FOREIGN KEY (CODIGO_INFRACAO) REFERENCES {TBL_INFRACOES} (CODIGO_INFRACAO)", []),
]


# Constraint names already registered for the schema in Unity Catalog.
def _existing_key_constraints(spark: SparkSession) -> set:
    rows = spark.sql(
        f"SELECT constraint_name FROM {CATALOG}.information_schema.table_constraints "
        f"WHERE table_schema = '{SCHEMA}'"
    ).collect()
    return {row["constraint_name"] for row in rows}


# Columns of `table` still declared nullable in Unity Catalog.
def _nullable_columns(spark: SparkSession, table: str) -> set:
    catalog, schema, name = table.split(".")
    rows = spark.sql(
        f"SELECT column_name FROM {catalog}.information_schema.columns "
        f"WHERE table_schema = '{schema}' AND table_name = '{name}' AND is_nullable = 'YES'"
    ).collect()
    return {row["column_name"] for row in rows}


# Idempotently registers the (table, constraint_name, ddl, not_null_columns)
def apply_key_constraints(spark: SparkSession, constraints: list) -> int:
    try:
        existing = _existing_key_constraints(spark)
    except Exception:
        log.warning("[io_delta] constraint catalog unavailable (local run?) — "
                    "PK/FK registration skipped")
        return 0

    added = 0
    for table, name, ddl, not_null_columns in constraints:
        if not_null_columns:
            for column in sorted(_nullable_columns(spark, table) & set(not_null_columns)):
                spark.sql(f"ALTER TABLE {table} ALTER COLUMN {column} SET NOT NULL")
                log.info("[io_delta] column %s on %s set NOT NULL", column, table)
        if name in existing:
            continue
        try:
            spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT {name} {ddl}")
        except Exception:
            log.error("[io_delta] FAILED to add constraint %s on %s:\n%s",
                      name, table, traceback.format_exc())
            raise
        log.info("[io_delta] constraint %s added on %s", name, table)
        added += 1

    log.info("[io_delta] key constraints: %d added, %d already present",
             added, len(constraints) - added)
    return added
