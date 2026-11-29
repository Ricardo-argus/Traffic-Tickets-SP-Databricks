# Data quality gate with Great Expectations (GX 1.x) for the traffic-tickets lakehouse.
import os
import sys
from pathlib import Path

try:
    SRC = str(Path(__file__).resolve().parents[1])
except NameError:
    SRC = os.getenv("MULTAS_SRC", str(Path.cwd().parents[1] / "src"))
sys.path.insert(0, SRC)

from pyspark.sql import SparkSession

from common.config import (
    TBL_BRONZE_INFRACTIONS,
    TBL_BRONZE_OVERDUE,
    TBL_BRONZE_PAID,
    TBL_GOLD_FINES,
    TBL_MUNICIPALITIES,
    TBL_SILVER_OVERDUE,
    TBL_SILVER_PAID,
    TBL_VEHICLE_CATEGORIES,
    TBL_VEHICLE_TYPES,
)
from common.logging_utils import setup_logging
from common.spark_utils import get_spark_session

log = setup_logging("gx_validation")

exp = gx.expectations

# Infraction codes are "<code>-<desdobramento>" strings, e.g. "5010-0"
REGEX_CODIGO_INFRACAO = r"^[0-9]+-[0-9]+$"

# Guardrail range: the data currently covers 2025-2026; widen here when new data arrives
ANO_MIN, ANO_MAX = 2024, 2030

STATUS_VALUES = ("PAGA", "VENCIDA")

# Silver grain: one row per municipality x infraction x plate UF x vehicle type x vehicle category x month x year (after the groupBy in silver_lake).
SILVER_GRAIN = (
    "ID_MUNICIPIO",
    "MUNICIPIO",
    "CODIGO_INFRACAO",
    "UF_PLACA_VEICULO",
    "TIPO_VEICULO",
    "CATEGORIA_VEICULO",
    "MES",
    "ANO",
)

# Gold grain: silver grain with the vehicle strings replaced by their surrogate keys and MES/ANO collapsed into DATA.
GOLD_GRAIN = (
    "ID_MUNICIPIO",
    "CODIGO_INFRACAO",
    "UF_PLACA_VEICULO",
    "ID_TIPO_VEICULO",
    "ID_CATEGORIA_VEICULO",
    "DATA",
    "STATUS",
)


# Bronze: raw landing checks. MUNICIPIO nulls are a KNOWN source issue identified in CSV data
def bronze_expectations():    return [
        exp.ExpectTableRowCountToBeBetween(min_value=1),
        exp.ExpectColumnValuesToNotBeNull(column="ID_MUNICIPIO"),
        exp.ExpectColumnValuesToNotBeNull(column="CODIGO_INFRACAO"),
        exp.ExpectColumnValuesToMatchRegex(
            column="CODIGO_INFRACAO", regex=REGEX_CODIGO_INFRACAO
        ),
        exp.ExpectColumnValuesToNotBeNull(column="UF_PLACA_VEICULO"),
        exp.ExpectColumnValuesToNotBeNull(column="ANO"),
        exp.ExpectColumnValuesToBeBetween(
            column="ANO", min_value=ANO_MIN, max_value=ANO_MAX
        ),
    ]


# Silver: cleaned layer checks.
def silver_expectations(status: str):    return [
        exp.ExpectTableRowCountToBeBetween(min_value=1),
        exp.ExpectColumnValuesToNotBeNull(column="ID_MUNICIPIO"),
        exp.ExpectColumnValuesToNotBeNull(column="MUNICIPIO"),
        exp.ExpectCompoundColumnsToBeUnique(column_list=list(SILVER_GRAIN)),
        exp.ExpectColumnValuesToMatchRegex(
            column="CODIGO_INFRACAO", regex=REGEX_CODIGO_INFRACAO
        ),
        exp.ExpectColumnValuesToNotBeNull(column="UF_PLACA_VEICULO"),
        exp.ExpectColumnValuesToBeBetween(column="QUANTIDADE", min_value=0),
        exp.ExpectColumnValuesToBeBetween(column="MES", min_value=1, max_value=12),
        exp.ExpectColumnValuesToBeBetween(
            column="ANO", min_value=ANO_MIN, max_value=ANO_MAX
        ),
        exp.ExpectColumnValuesToBeInSet(column="STATUS", value_set=[status]),
    ]


# Gold: final fact table checks, including referential integrity to the vehicle dimensions
def gold_expectations(tipo_ids, categoria_ids):    return [
        exp.ExpectTableRowCountToBeBetween(min_value=1),
        exp.ExpectCompoundColumnsToBeUnique(column_list=list(GOLD_GRAIN)),
        exp.ExpectColumnValuesToNotBeNull(column="ID_MUNICIPIO"),
        exp.ExpectColumnValuesToNotBeNull(column="CODIGO_INFRACAO"),
        exp.ExpectColumnValuesToMatchRegex(
            column="CODIGO_INFRACAO", regex=REGEX_CODIGO_INFRACAO
        ),
        exp.ExpectColumnValuesToNotBeNull(column="UF_PLACA_VEICULO"),
        exp.ExpectColumnValuesToNotBeNull(column="ID_TIPO_VEICULO"),
        exp.ExpectColumnValuesToBeInSet(column="ID_TIPO_VEICULO", value_set=tipo_ids),
        exp.ExpectColumnValuesToNotBeNull(column="ID_CATEGORIA_VEICULO"),
        exp.ExpectColumnValuesToBeInSet(
            column="ID_CATEGORIA_VEICULO", value_set=categoria_ids
        ),
        exp.ExpectColumnValuesToNotBeNull(column="DATA"),
        exp.ExpectColumnValuesToNotBeNull(column="STATUS"),
        exp.ExpectColumnValuesToBeInSet(column="STATUS", value_set=list(STATUS_VALUES)),
        exp.ExpectColumnValuesToNotBeNull(column="QUANTIDADE"),
        exp.ExpectColumnValuesToBeBetween(column="QUANTIDADE", min_value=0),
    ]


# Dimension tables: unique, non-null keys and non-null descriptions.
def dim_expectations(id_column: str, value_column: str):
    return [
        exp.ExpectTableRowCountToBeBetween(min_value=1),
        exp.ExpectColumnValuesToNotBeNull(column=id_column),
        exp.ExpectColumnValuesToBeUnique(column=id_column),
        exp.ExpectColumnValuesToNotBeNull(column=value_column),
    ]


# Validate one table against its expectations and log a report; returns True
def run_suite(
    spark: SparkSession,
    ctx,
    datasource,
    *,
    label: str,
    table: str,
    expectations,
) -> bool:
    try:
        df = spark.table(table)
        asset = datasource.add_dataframe_asset(name=f"asset_{label}")
        batch_definition = asset.add_batch_definition_whole_dataframe(
            name=f"batch_{label}"
        )
        suite = gx.ExpectationSuite(name=f"suite_{label}")
        for expectation in expectations:
            suite.add_expectation(expectation)
        suite = ctx.suites.add(suite)
        validation = ctx.validation_definitions.add(
            gx.ValidationDefinition(
                name=f"vd_{label}", data=batch_definition, suite=suite
            )
        )
        checkpoint = ctx.checkpoints.add(
            gx.Checkpoint(
                name=f"cp_{label}",
                validation_definitions=[validation],
                result_format="SUMMARY",
            )
        )
        result = checkpoint.run(batch_parameters={"dataframe": df})
    except Exception:
        log.exception("[gx] %s (%s): validation could not run", label, table)
        return False

    outcome = "PASS" if result.success else "FAIL"
    log.info("[gx] %-24s %s", label, outcome)
    for run_result in result.run_results.values():
        for r in run_result.results:
            unexpected = r.result.get("unexpected_count")
            log.info(
                "      %-4s %-45s unexpected_count=%s",
                "PASS" if r.success else "FAIL",
                r.expectation_config.type,
                unexpected,
            )
    return bool(result.success)


def main(spark: SparkSession = None) -> int:
    spark = spark or get_spark_session()
    ctx = gx.get_context()
    datasource = ctx.data_sources.add_spark(name="multas_gx_spark")

    # Referential-integrity value sets straight from the live dimensions.
    tipo_ids = [
        row[0] for row in spark.table(TBL_VEHICLE_TYPES).select("ID_TIPO_VEICULO").collect()
    ]
    categoria_ids = [
        row[0]
        for row in spark.table(TBL_VEHICLE_CATEGORIES)
        .select("ID_CATEGORIA_VEICULO")
        .collect()
    ]
    log.info(
        "[gx] reference sets loaded: %d vehicle types, %d vehicle categories",
        len(tipo_ids),
        len(categoria_ids),
    )

    targets = [
        ("bronze_multas_pagas", TBL_BRONZE_PAID, bronze_expectations()),
        ("bronze_multas_vencidas", TBL_BRONZE_OVERDUE, bronze_expectations()),
        ("silver_pagas", TBL_SILVER_PAID, silver_expectations("PAGA")),
        ("silver_vencidas", TBL_SILVER_OVERDUE, silver_expectations("VENCIDA")),
        ("gold_multas", TBL_GOLD_FINES, gold_expectations(tipo_ids, categoria_ids)),
        ("dim_municipios", TBL_MUNICIPALITIES, dim_expectations("ID_MUNICIPIO", "MUNICIPIO")),
        ("dim_tipos_veiculo", TBL_VEHICLE_TYPES, dim_expectations("ID_TIPO_VEICULO", "TIPO_VEICULO")),
        (
            "dim_categorias_veiculo",
            TBL_VEHICLE_CATEGORIES,
            dim_expectations("ID_CATEGORIA_VEICULO", "CATEGORIA_VEICULO"),
        ),
        (
            "ref_infracoes_codes",
            TBL_BRONZE_INFRACTIONS,
            [exp.ExpectTableRowCountToBeBetween(min_value=1)],
        ),
    ]

    results = {}
    for label, table, expectations in targets:
        results[label] = run_suite(
            spark, ctx, datasource, label=label, table=table, expectations=expectations
        )

    failed = sorted(label for label, ok in results.items() if not ok)
    log.info(
        "[gx] SUMMARY: %d/%d tables passed",
        len(results) - len(failed),
        len(results),
    )
    if not failed:
        log.info("[gx] ALL CHECKS PASSED")
        return 0

    log.error("[gx] FAILED tables: %s", ", ".join(failed))
    if os.getenv("MULTAS_GX_SOFT_FAIL"):
        log.warning("[gx] MULTAS_GX_SOFT_FAIL is set — exiting 0 anyway")
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
