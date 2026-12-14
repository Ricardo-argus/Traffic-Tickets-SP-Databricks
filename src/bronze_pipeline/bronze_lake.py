import fnmatch
import os
import re
import sys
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
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

from common.config import (
    CHECKPOINT_DIR,
    CSV_INFRACTIONS,
    DATA_DIR,
    RAW_DIR_OVERDUE,
    RAW_DIR_PAID,
    TBL_BRONZE_INFRACTIONS,
    TBL_BRONZE_PAID,
    TBL_BRONZE_OVERDUE,
)
from common.io_delta import write_delta_table
from common.logging_utils import setup_logging
from common.spark_utils import get_spark_session

try:
    from databricks.sdk.runtime import dbutils  # available on Databricks compute only
except ImportError:
    dbutils = None

log = setup_logging("bronze_lake")

# Column schema for the paid fines source (multas_pagas)
SCHEMA_PAID = StructType([
    StructField("ID_MUNICIPIO", IntegerType(), True),
    StructField("MUNICIPIO", StringType(), True),
    StructField("CODIGO_INFRACAO", StringType(), True),
    StructField("DESCRICAO_INFRACAO", StringType(), True),
    StructField("UF_PLACA_VEICULO", StringType(), True),
    StructField("TIPO_VEICULO", StringType(), True),
    StructField("CATEGORIA_VEICULO", StringType(), True),
    StructField("QTDE", IntegerType(), True),
    StructField("MES", IntegerType(), True),
    StructField("ANO", IntegerType(), True),
])

# Column schema for the overdue fines source (multas_vencidas). Explicit types:
# streaming reads (Auto Loader) do not infer schemas from CSVs.
SCHEMA_OVERDUE = StructType([
    StructField("ID_MUNICIPIO", IntegerType(), True),
    StructField("NOME_MUNICIPIO", StringType(), True),
    StructField("CODIGO_INFRACAO", StringType(), True),
    StructField("DESCRICAO_INFRACAO", StringType(), True),
    StructField("UF_PLACA_VEICULO", StringType(), True),
    StructField("TIPO_VEICULO", StringType(), True),
    StructField("CATEGORIA_VEICULO", StringType(), True),
    StructField("QTDE", IntegerType(), True),
    StructField("MES", IntegerType(), True),
    StructField("ANO", IntegerType(), True),
])

# Sanitize column names for Delta compatibility.
def sanitize_column_names(df: DataFrame) -> DataFrame:
    for col_name in df.columns:
        new_name = re.sub(r"[ ,;{}()\n\t=]", "_", col_name)
        if new_name != col_name:
            df = df.withColumnRenamed(col_name, new_name)
    return df


def read_csv_source(spark: SparkSession, path: str, schema: StructType = None) -> DataFrame:
    if schema is not None:
        return spark.read.csv(path, header=True, schema=schema)
    return spark.read.csv(path, header=True, inferSchema=True)


# Fines sources: incremental Auto Loader ingestion from the raw UC volume.
FINES_SOURCES = {
    "paid": {
        "path": RAW_DIR_PAID,
        "schema": SCHEMA_PAID,
        "table": TBL_BRONZE_PAID,
        "checkpoint": f"{CHECKPOINT_DIR}/pagas",
        "rename": {"QTDE": "QUANTIDADE"},
    },
    "overdue": {
        "path": RAW_DIR_OVERDUE,
        "schema": SCHEMA_OVERDUE,
        "table": TBL_BRONZE_OVERDUE,
        "checkpoint": f"{CHECKPOINT_DIR}/vencidas",
    },
}

# Reference sources: small static files from the bundle data/ folder (batch overwrite).
REFERENCE_SOURCES = {
    "infraction_codes": {
        "path": CSV_INFRACTIONS,
        "schema": None,
        "table": TBL_BRONZE_INFRACTIONS,
        "sanitize": True,
    },
}

# Monthly fines CSVs also arrive in the bundle data/ folder. SYNC_RULES maps each
# fines source to the filename pattern it owns and the volume folder it lands in;
# main() copies anything still missing there before the Auto Loader runs, so the
# raw volume stays the single ingestion path (drop a file in data/, run the job).
SYNC_RULES = {
    "paid": {"pattern": "multas_pagas_*.csv", "target": RAW_DIR_PAID},
    "overdue": {"pattern": "multas_vencidas_*.csv", "target": RAW_DIR_OVERDUE},
}


# Pure decision logic (testable without dbutils): data/ entries whose name is
# not present at the target folder yet.
def files_to_copy(source_entries, target_names):
    return [entry for entry in source_entries if entry["name"] not in target_names]


# Copies new monthly CSVs from the bundle data/ folder into the raw volume
# landing zone. Files already in the volume are never re-copied (nor overwritten):
# republishing a corrected month requires a new filename or a manual fix.
def sync_monthly_csvs(dbutils, data_dir=DATA_DIR, rules=SYNC_RULES) -> int:
    copied = 0
    for name, rule in rules.items():
        source_entries = [
            {"name": entry.name, "size": entry.size, "path": entry.path}
            for entry in dbutils.fs.ls(data_dir)
            if fnmatch.fnmatchcase(entry.name, rule["pattern"])
        ]
        target_names = {entry.name for entry in dbutils.fs.ls(rule["target"])}
        for entry in files_to_copy(source_entries, target_names):
            dbutils.fs.cp(entry["path"], f"{rule['target']}/{entry['name']}")
            log.info("[bronze] sync '%s': copied %s (%d bytes) to %s",
                     name, entry["name"], entry["size"], rule["target"])
            copied += 1
    return copied


# Reads one registered reference source; sanitizes column names when the source requires it.
def read_source(spark: SparkSession, source: dict) -> DataFrame:
    df = read_csv_source(spark, source["path"], schema=source["schema"])
    if source.get("sanitize"):
        df = sanitize_column_names(df)
    return df

# Incremental Auto Loader ingestion for one fines source.
def ingest_incremental(spark: SparkSession, name: str, source: dict) -> int:
    exists = spark.catalog.tableExists(source["table"])
    before = spark.table(source["table"]).count() if exists else 0

    raw = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .schema(source["schema"])
        .load(source["path"])
        .select(
            "*",
            col("_metadata.file_name").alias("ARQUIVO_ORIGEM"),
            col("_metadata.file_modification_time").alias("DATA_MODIFICACAO_ARQUIVO"),
        )
    )
    # Auto Loader (rescue mode) matches CSV columns BY NAME, unlike the old
    # batch read that matched BY POSITION — header names are kept literal in the
    # schemas and standardized here so downstream layers keep their contracts.
    for old_name, new_name in source.get("rename", {}).items():
        raw = raw.withColumnRenamed(old_name, new_name)
    query = (
        raw.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", source["checkpoint"])
        .trigger(availableNow=True)
        .toTable(source["table"])
    )
    query.awaitTermination()

    after = spark.table(source["table"]).count()
    log.info("[bronze] Auto Loader '%s': %d new rows (table %d -> %d)",
             name, after - before, before, after)
    return after - before


def main(spark: SparkSession = None) -> None:
    spark = spark or get_spark_session()

    # STEP 0: copy new monthly CSVs from data/ into the raw volume landing zone
    if dbutils is not None:
        copied = sync_monthly_csvs(dbutils)
        log.info("[bronze] STEP 0: synced %d new CSV(s) from data/ to the raw volume", copied)
    else:
        log.warning("[bronze] STEP 0 skipped: dbutils unavailable — drop new CSVs "
                    "directly in the raw volume to have them ingested")

    # STEP 1: fines CSVs — incremental Auto Loader ingestion (only new files)
    log.info("[bronze] STEP 1: Auto Loader incremental ingestion...")
    for name, source in FINES_SOURCES.items():
        ingest_incremental(spark, name, source)

    # STEP 2: reference sources (RENAINF) — batch overwrite, small static file
    log.info("[bronze] STEP 2: reference sources (batch overwrite)...")
    for name, source in REFERENCE_SOURCES.items():
        df = read_source(spark, source)
        write_delta_table(spark, df, source["table"])
    log.info("[bronze] BRONZE PIPELINE FINISHED")


if __name__ == "__main__":
    main()
