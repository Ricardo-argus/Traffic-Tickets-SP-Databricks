#Unit tests for the gold layer: SQL business rules and the parquet export.

from types import SimpleNamespace

import pandas as pd

from decimal import Decimal

from gold_pipeline.gold_lake import (
    GOLD_ORDER,
    METRICS,
    SQL_METRICS_MUNICIPALITIES,
    SQL_METRICS_PAID_BY_VEHICLE,
    SQL_METRICS_SEVERITY,
    SQL_SEVERITY_BY_MUNICIPALITY,
    SQL_METRICS_VEHICLE,
    build_gold_fines,
    export_severity_by_municipality,
)
from common.config import (
    TBL_METRICS_MUNICIPALITIES,
    TBL_METRICS_PAID_BY_VEHICLE,
    TBL_METRICS_SEVERITY,
    TBL_METRICS_VEHICLE,
)
import gold_pipeline.gold_lake as gl

GOLD_COLUMNS = (
    "ID_MUNICIPIO INT, CODIGO_INFRACAO STRING, UF_PLACA_VEICULO STRING, "
    "TIPO_VEICULO STRING, CATEGORIA_VEICULO STRING, QUANTIDADE INT, "
    "DATA STRING, STATUS STRING"
)


def _gold_view(spark, rows):
    spark.createDataFrame(rows, GOLD_COLUMNS).createOrReplaceTempView("gold")


def test_metrics_registry_covers_all_metric_tables():
    assert set(METRICS) == {
        TBL_METRICS_MUNICIPALITIES,
        TBL_METRICS_VEHICLE,
        TBL_METRICS_SEVERITY,
        TBL_METRICS_PAID_BY_VEHICLE,
    }
    assert METRICS[TBL_METRICS_VEHICLE]["sql"] is SQL_METRICS_VEHICLE
    assert METRICS[TBL_METRICS_MUNICIPALITIES]["sql"] is SQL_METRICS_MUNICIPALITIES
    assert all(metric["description"] for metric in METRICS.values())


# This metric joins the real tipos_veiculo Delta table, so CI pins the SQL rules
# instead of executing the query against Unity Catalog.
def test_metrics_vehicle_sql_counts_only_overdue():
    for rule in (
        "FROM gold g",
        "LEFT JOIN multas_analytics.tipos_veiculo t",
        "ON t.ID_TIPO_VEICULO = g.ID_TIPO_VEICULO",
        "WHERE g.STATUS = 'VENCIDA'",
        "SUM(g.quantidade) AS total_multas",
        "GROUP BY t.TIPO_VEICULO",
    ):
        assert rule in SQL_METRICS_VEHICLE


# This metric joins the real tipos_veiculo Delta table, so CI pins the SQL rules
# instead of executing the query against Unity Catalog.
def test_metrics_paid_by_vehicle_thresholds_and_window():
    for rule in (
        "FROM gold g",
        "LEFT JOIN multas_analytics.tipos_veiculo t",
        "ON t.ID_TIPO_VEICULO = g.ID_TIPO_VEICULO",
        "WHERE g.STATUS = 'PAGA'",
        "SUM(g.QUANTIDADE) AS quantidade_multas_pagas",
        "quantidade_multas_pagas > 50000 THEN 'HIGH QUANTITY'",
        "quantidade_multas_pagas > 20000 THEN 'MEDIUM QUANTITY'",
        "ELSE 'LOW QUANTITY'",
        "GROUP BY g.DATA, t.TIPO_VEICULO",
        "WHERE to_date(DATA) >= '2025-10-30'",
        "AND DATA <= '2026-09-01'",
    ):
        assert rule in SQL_METRICS_PAID_BY_VEHICLE


def test_municipality_sql_pins_business_rules():
    for rule in ("> 250", "'ALTO'", "> 100", "'MEDIO'", "'BAIXA'", "'OUTROS'", "'VENCIDA'"):
        assert rule in SQL_METRICS_MUNICIPALITIES


def test_severity_sql_pins_business_rules():
    for rule in ("multas_analytics.infracoes", "'GRAVISSIMA'", "'VENCIDA'"):
        assert rule in SQL_SEVERITY_BY_MUNICIPALITY


def test_metrics_severity_sql_pins_business_rules():
    for rule in (
        "multas_analytics.infracoes",
        "i.CODIGO_INFRACAO = g.CODIGO_INFRACAO",
        "'DESCONHECIDA'",
        "EXTRACT(MONTH",
        "EXTRACT(YEAR",
        "'VENCIDA'",
    ):
        assert rule in SQL_METRICS_SEVERITY


def test_build_gold_fines_unions_fills_prices_and_swaps_surrogate_keys(spark):
    silver_cols = (
        "ID_MUNICIPIO INT, CODIGO_INFRACAO STRING, UF_PLACA_VEICULO STRING, "
        "TIPO_VEICULO STRING, CATEGORIA_VEICULO STRING, QUANTIDADE INT, DATA STRING, STATUS STRING"
    )
    paid = spark.createDataFrame([(1, "5010-0", "SP", "AUTOMOVEL", "PARTICULAR", 2, "2025-12-01", "PAGA")], silver_cols)
    overdue = spark.createDataFrame([(2, "7455-1", "SP", None, None, 3, "2026-03-01", "VENCIDA")], silver_cols)
    types = spark.createDataFrame(
        [("AUTOMOVEL", 1), ("Nao Identificado", 22)], "TIPO_VEICULO STRING, ID_TIPO_VEICULO INT"
    )
    categories = spark.createDataFrame(
        [("PARTICULAR", 1), ("Nao Identificado", 11)], "CATEGORIA_VEICULO STRING, ID_CATEGORIA_VEICULO INT"
    )
    # infractions dim: estimated value per code (no value for 7455-1 yet)
    infracoes = spark.createDataFrame(
        [("5010-0", Decimal("880.41")), ("5185-1", Decimal("195.23"))],
        "CODIGO_INFRACAO STRING, VALOR_ESTIMADO DECIMAL(10,2)"
    )
    gold = build_gold_fines(paid, overdue, types, categories, infracoes)
    assert gold.columns == GOLD_ORDER  # VALOR_TOTAL sits right after QUANTIDADE
    rows = gold.orderBy("ID_MUNICIPIO").collect()
    assert [(r.ID_TIPO_VEICULO, r.ID_CATEGORIA_VEICULO, r.STATUS) for r in rows] == [
        (1, 1, "PAGA"),
        (22, 11, "VENCIDA"),  # nulls filled with 'Nao Identificado' and mapped to their surrogate keys
    ]
    # VALOR_TOTAL = QUANTIDADE * VALOR_ESTIMADO; no dim value -> NULL
    assert [str(r.VALOR_TOTAL) for r in rows] == ["1760.82", "None"]


def test_export_severity_by_municipality_writes_parquet(tmp_path, monkeypatch):
    out = tmp_path / "severity_by_municipality.parquet"
    monkeypatch.setattr(gl, "PARQUET_SEVERITY_MUNICIPALITIES", str(out))

    rows = [
        SimpleNamespace(asDict=lambda a=a, b=b, c=c: {"ID_MUNICIPIO": a, "MUNICIPIO": b, "total_multas": c})
        for a, b, c in [(1, "SAO PAULO", 25325), (2, "CAMPINAS", 40)]
    ]
    export_severity_by_municipality(rows)

    df = pd.read_parquet(out)
    assert list(df["MUNICIPIO"]) == ["SAO PAULO", "CAMPINAS"]
    assert int(df.loc[0, "total_multas"]) == 25325
