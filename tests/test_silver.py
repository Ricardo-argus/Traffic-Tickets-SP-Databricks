# Unit tests for the silver layer pure transformations.

from collections import Counter
import re

from conftest import FINE_COLUMNS
from decimal import Decimal
from pyspark.sql import functions as F
from pyspark.sql.functions import col
from pyspark.sql.types import IntegerType, StringType, StructField, StructType
from silver_pipeline.silver_lake import (
    CLASSIFICACAO_SQL,
    FINE_KEY_COLUMNS,
    _split_sql_statements,
    RENAME_MAP,
    SILVER_GRAIN,
    UNIDENTIFIED_VEHICLE,
    add_fine_date,
    add_fine_id,
    add_overdue_adjusted_quantity,
    add_status,
    aggregate_to_grain,
    build_infracoes_dim,
    build_municipality_dim,
    dedupe_monthly_snapshots,
    fill_paid_quantities,
    filter_null_municipalities,
    rename_overdue_columns,
)

#Toy fines DataFrame at the bronze grain plus QUANTIDADE
def make_fines(spark, rows):
    return spark.createDataFrame(rows, FINE_COLUMNS + ", QUANTIDADE INT")


def test_grain_definition():
    assert FINE_KEY_COLUMNS == [
        "ID_MUNICIPIO", "MUNICIPIO", "CODIGO_INFRACAO",
        "UF_PLACA_VEICULO", "TIPO_VEICULO", "CATEGORIA_VEICULO",
    ]
    assert SILVER_GRAIN == FINE_KEY_COLUMNS + ["MES", "ANO"]


def test_rename_map_and_unidentified_value_constants():
    assert RENAME_MAP == {"QTDE": "QUANTIDADE", "NOME_MUNICIPIO": "MUNICIPIO"}
    assert UNIDENTIFIED_VEHICLE == "Nao Identificado"


def test_rename_overdue_columns(spark):
    df = spark.createDataFrame([(1, 5, "SAO PAULO")], "ID_MUNICIPIO INT, QTDE INT, NOME_MUNICIPIO STRING")
    assert rename_overdue_columns(df).columns == ["ID_MUNICIPIO", "QUANTIDADE", "MUNICIPIO"]


def test_filter_null_municipalities(spark):
    df = spark.createDataFrame([(1, "SAO PAULO"), (2, None)], "ID_MUNICIPIO INT, MUNICIPIO STRING")
    kept = filter_null_municipalities(df).collect()
    assert [r.ID_MUNICIPIO for r in kept] == [1]


def test_fill_paid_quantities(spark):
    df = spark.createDataFrame([(None,), (7,)], "QUANTIDADE INT")
    values = sorted(r.QUANTIDADE for r in fill_paid_quantities(df).collect())
    assert values == [1, 7]


def test_add_overdue_adjusted_quantity_keeps_original(spark):
    df = spark.createDataFrame([(None,), (7,)], "QUANTIDADE INT")
    rows = add_overdue_adjusted_quantity(df).orderBy("QUANTIDADE_AJUSTADA").collect()
    assert [(r.QUANTIDADE, r.QUANTIDADE_AJUSTADA) for r in rows] == [(None, 1), (7, 7)]


def test_dedupe_monthly_snapshots_keeps_earliest(spark):
    df = make_fines(spark, [
        (1, "SAO PAULO", "5010-0", "SP", "AUTOMOVEL", "PARTICULAR", 12, 2025, 2),  # first snapshot: kept
        (1, "SAO PAULO", "5010-0", "SP", "AUTOMOVEL", "PARTICULAR", 1, 2026, 2),   # later duplicate: removed
        (2, "CAMPINAS", "7455-1", "SP", "CAMINHAO", None, 3, 2026, 4),              # different fine: kept
    ])
    rows = dedupe_monthly_snapshots(df).orderBy("ID_MUNICIPIO").select("ID_MUNICIPIO", "MES", "ANO").collect()
    assert [(r.ID_MUNICIPIO, r.MES, r.ANO) for r in rows] == [(1, 12, 2025), (2, 3, 2026)]


def test_aggregate_to_grain_sums_by_name(spark):
    df = (
        make_fines(spark, [
            (1, "SAO PAULO", "5010-0", "SP", "AUTOMOVEL", "PARTICULAR", 1, 2025, 3),
            (1, "SAO PAULO", "5010-0", "SP", "AUTOMOVEL", "PARTICULAR", 1, 2025, 4),
            (1, "SAO PAULO", "5010-0", "SP", "AUTOMOVEL", "PARTICULAR", 2, 2025, 9),
        ])
        .withColumnRenamed("QUANTIDADE", "QUANTIDADE_AJUSTADA")
    )
    rows = aggregate_to_grain(df, "QUANTIDADE_AJUSTADA").orderBy("MES").select("MES", "QUANTIDADE").collect()
    assert [(r.MES, r.QUANTIDADE) for r in rows] == [(1, 7), (2, 9)]


def test_aggregate_to_grain_accepts_expression(spark):
    df = make_fines(spark, [
        (1, "SAO PAULO", "5010-0", "SP", "AUTOMOVEL", "PARTICULAR", 1, 2025, 3),
        (1, "SAO PAULO", "5010-0", "SP", "AUTOMOVEL", "PARTICULAR", 1, 2025, None),  # null counts as 1 (coalesce)
    ])
    rows = aggregate_to_grain(df, F.coalesce(col("QUANTIDADE"), F.lit(1))).collect()
    assert [(r.MES, r.QUANTIDADE) for r in rows] == [(1, 4)]


def test_add_fine_id_is_unique_sequential(spark):
    df = make_fines(spark, [(i, "SAO PAULO", "5010-0", "SP", "AUTOMOVEL", "PARTICULAR", 1, 2025, 1) for i in range(1, 6)])
    ids = sorted(r.ID_MULTA for r in add_fine_id(df).collect())
    assert ids == [1, 2, 3, 4, 5]


def test_add_fine_date_zero_pads_month(spark):
    df = spark.createDataFrame([(1, 2025), (12, 2025)], "MES INT, ANO INT")
    rows = add_fine_date(df).orderBy("MES").collect()
    assert [str(r.DATA) for r in rows] == ["2025-01-01", "2025-12-01"]


def test_build_municipality_dim_distinct_union(spark):
    paid = spark.createDataFrame([(1, "SAO PAULO"), (2, "CAMPINAS")], "ID_MUNICIPIO INT, MUNICIPIO STRING")
    overdue = spark.createDataFrame([(2, "CAMPINAS")], "ID_MUNICIPIO INT, MUNICIPIO STRING")
    rows = sorted((r.ID_MUNICIPIO, r.MUNICIPIO) for r in build_municipality_dim(paid, overdue).collect())
    assert rows == [(1, "SAO PAULO"), (2, "CAMPINAS")]


def test_add_status(spark):
    df = spark.createDataFrame([(1,)], "ID_MUNICIPIO INT")
    assert [r.STATUS for r in add_status(df, "PAGA").collect()] == ["PAGA"]


# Bronze infractions reference: struct schema
INFRACTIONS_SCHEMA = StructType([
    StructField("Código_da_Infração", IntegerType(), True),
    StructField("Desdob.", IntegerType(), True),
    StructField("Descrição_da_Infração", StringType(), True),
    StructField("Amparo_Legal__CTB_", StringType(), True),
    StructField("Infrator", StringType(), True),
    StructField("Gravidade", StringType(), True),
    StructField("Órgão_Competente", StringType(), True),
])


def test_build_infracoes_dim_covers_fines_codes_with_renainf_detail(spark):
    fines_cols = "CODIGO_INFRACAO STRING, DESCRICAO_INFRACAO STRING"
    paid = spark.createDataFrame([
        ("5010-0", "Dirigir sob influência de álcool (da multa)"),
        ("7609-0", "Agressiva (da multa)"),
    ], fines_cols)
    overdue = spark.createDataFrame([
        ("5029-1", "Deveres após acidente"),
        ("7633-2", "Dirigir manuseando telefone celular"),  # absent from RENAINF
        ("5185-1", None),  # null description in the fines source
        ("5045-0", "d"), ("7617-0", "d"), ("7579-0", "d"),
        ("5223-1", "d"), ("5207-0", "d"), ("5240-1", "d"), ("5002-0", "d"),
    ], fines_cols)
    renainf = spark.createDataFrame([
        # gravíssima variants: prefix, en-dash, no prefix, leading spaces, spaced '30 X'
        (5010, 0, "Dirigir sob influência de álcool (RENAINF)", "162, I", "Condutor", "7 - Gravíss 3X", "ESTADUAL"),
        (5029, 1, "d", "162, II", "Condutor", "7 – Gravíss 5X", "ESTADUAL"),
        (7609, 0, "d", "218", "Condutor", "Gravíss 100X", "ESTADUAL"),
        (7617, 0, "d", "218", "Condutor", "Gravíss 30 X", "ESTADUAL"),
        (7579, 0, "d", "218", "Condutor", "       Gravíss 10X", "ESTADUAL"),
        (5045, 0, "d", "162, V", "Condutor", "7 - Gravíss", "ESTADUAL"),  # gravíssima, no factor
        (5185, 1, "Iluminação defeituosa (RENAINF)", None, "Condutor", "5 - Grave", "MUNICIPAL"),  # missing column
        (5223, 1, "d", "171", "Condutor", "4 – Média", "MUNICIPAL"),
        (5207, 0, "d", "169", "Condutor", "3 - Leve", "MUNICIPAL"),
        (5240, 1, "d", "173", "Condutor", "3 - Leve 50%", "MUNICIPAL"),  # percent discount: no factor
        (5002, 0, "d", "257", "Proprietário", "---", "MUNIC"),  # unknown nature
        (5555, 0, "só na RENAINF", "999", "Condutor", "5 - Grave", "MUNICIPAL"),  # never applied in fines
    ], INFRACTIONS_SCHEMA)
    # empty stipulated snapshot: exercises the pure build (pre-patch state)
    atualizadas = spark.createDataFrame([], (
        "CODIGO_INFRACAO STRING, CODIGO INT, DESDOBRAMENTO INT, DESCRICAO_INFRACAO STRING, "
        "AMPARO_LEGAL STRING, INFRATOR STRING, ORGAO_COMPETENTE STRING, GRAVIDADE_ORIGINAL STRING, "
        "NATUREZA STRING, FATOR_MULTIPLICADOR INT, VALOR_UNITARIO DECIMAL(10,2), VALOR_ESTIMADO DECIMAL(10,2)"))
    rows = {r.CODIGO_INFRACAO: r for r in build_infracoes_dim(paid, overdue, atualizadas, renainf).collect()}

    # code in both sources: full detail, RENAINF description/amparo/infrator win
    assert rows["5010-0"].NATUREZA == "GRAVISSIMA"
    assert rows["5010-0"].FATOR_MULTIPLICADOR == 3
    assert rows["5010-0"].VALOR_UNITARIO == Decimal("293.47")
    assert rows["5010-0"].VALOR_ESTIMADO == Decimal("880.41")  # 293.47 * 3
    assert rows["5010-0"].CODIGO == 5010 and rows["5010-0"].DESDOBRAMENTO == 0
    assert rows["5010-0"].DESCRICAO_INFRACAO == "Dirigir sob influência de álcool (RENAINF)"
    assert rows["5010-0"].AMPARO_LEGAL == "162, I"

    # factor variants still parse (en-dash, '30 X' with space, leading spaces)
    assert rows["5029-1"].FATOR_MULTIPLICADOR == 5
    assert rows["7609-0"].VALOR_ESTIMADO == Decimal("29347.00")  # 293.47 * 100
    assert rows["7617-0"].FATOR_MULTIPLICADOR == 30
    assert rows["7579-0"].FATOR_MULTIPLICADOR == 10

    # gravíssima without factor: base value
    assert rows["5045-0"].FATOR_MULTIPLICADOR is None
    assert rows["5045-0"].VALOR_ESTIMADO == Decimal("293.47")

    # RENAINF row with a missing column -> 'Não informado'; fines description null -> RENAINF wins
    assert rows["5185-1"].AMPARO_LEGAL == "Não informado"
    assert rows["5185-1"].VALOR_ESTIMADO == Decimal("195.23")
    assert rows["5185-1"].DESCRICAO_INFRACAO == "Iluminação defeituosa (RENAINF)"

    # other natures keep their base values
    assert rows["5223-1"].NATUREZA == "MEDIA" and rows["5223-1"].VALOR_ESTIMADO == Decimal("130.16")
    assert rows["5207-0"].NATUREZA == "LEVE" and rows["5207-0"].VALOR_ESTIMADO == Decimal("88.38")
    assert rows["5240-1"].FATOR_MULTIPLICADOR is None and rows["5240-1"].VALOR_ESTIMADO == Decimal("88.38")

    # '---' -> DESCONHECIDA with NULL values but filled reference columns
    # (fixed afterwards by the data/classificacao_infracoes.sql patch)
    assert rows["5002-0"].NATUREZA == "DESCONHECIDA"
    assert rows["5002-0"].FATOR_MULTIPLICADOR is None
    assert rows["5002-0"].VALOR_UNITARIO is None
    assert rows["5002-0"].VALOR_ESTIMADO is None
    assert rows["5002-0"].CODIGO == 5002 and rows["5002-0"].INFRATOR == "Proprietário"

    # code applied in the fines but absent from RENAINF -> enters with fallbacks
    # (classified afterwards by the data/classificacao_infracoes.sql patch)
    assert rows["7633-2"].NATUREZA == "DESCONHECIDA"
    assert rows["7633-2"].FATOR_MULTIPLICADOR is None
    assert rows["7633-2"].VALOR_UNITARIO is None and rows["7633-2"].VALOR_ESTIMADO is None
    assert rows["7633-2"].CODIGO is None and rows["7633-2"].DESDOBRAMENTO is None
    assert rows["7633-2"].GRAVIDADE_ORIGINAL is None
    assert rows["7633-2"].DESCRICAO_INFRACAO == "Dirigir manuseando telefone celular"
    assert rows["7633-2"].AMPARO_LEGAL == "Não informado"
    assert rows["7633-2"].INFRATOR == "Não informado"
    assert rows["7633-2"].ORGAO_COMPETENTE == "Não informado"

    # RENAINF-only code never applied in the fines -> excluded from the dim
    assert "5555-0" not in rows
    assert len(rows) == 12


def test_build_infracoes_dim_prefers_snapshot_over_renainf(spark):
    fines_cols = "CODIGO_INFRACAO STRING, DESCRICAO_INFRACAO STRING"
    paid = spark.createDataFrame([
        ("7633-2", "Dirigir manuseando telefone celular"),  # stipulated in the snapshot only
        ("5010-0", "d"),                                   # in both: snapshot wins
    ], fines_cols)
    overdue = spark.createDataFrame([
        ("5185-1", None),  # RENAINF fallback path
        ("9999-9", "Código novo sem referência"),  # in no reference at all
    ], fines_cols)
    atualizadas = spark.createDataFrame([
        # stipulated: absent from RENAINF, values come from the bronze snapshot
        ("7633-2", 7633, 2, "Dirigir manuseando telefone celular", "252", "Condutor", "ESTADUAL",
         "7 - Gravíss 10X", "GRAVISSIMA", 10, Decimal("293.47"), Decimal("2934.70")),
        # present in both references: snapshot value (900.00) must win over RENAINF (880.41)
        ("5010-0", 5010, 0, "Dirigir sob influência de álcool (estipulado)", "162, I", "Condutor", "ESTADUAL",
         "7 - Gravíss 3X", "GRAVISSIMA", 3, Decimal("293.47"), Decimal("900.00")),
        # snapshot-only code never applied in the fines -> excluded
        ("6666-0", 6666, 0, "só na atualizadas", "1", "Condutor", "ESTADUAL",
         "3 - Leve", "LEVE", None, Decimal("88.38"), Decimal("88.38")),
    ], (
        "CODIGO_INFRACAO STRING, CODIGO INT, DESDOBRAMENTO INT, DESCRICAO_INFRACAO STRING, "
        "AMPARO_LEGAL STRING, INFRATOR STRING, ORGAO_COMPETENTE STRING, GRAVIDADE_ORIGINAL STRING, "
        "NATUREZA STRING, FATOR_MULTIPLICADOR INT, VALOR_UNITARIO DECIMAL(10,2), VALOR_ESTIMADO DECIMAL(10,2)"))
    renainf = spark.createDataFrame([
        (5010, 0, "Dirigir sob influência de álcool (RENAINF)", "162, I", "Condutor", "7 - Gravíss 3X", "ESTADUAL"),
        (5185, 1, "Iluminação defeituosa (RENAINF)", None, "Condutor", "5 - Grave", "MUNICIPAL"),
        (5555, 0, "só na RENAINF", "999", "Condutor", "5 - Grave", "MUNICIPAL"),  # never in fines
    ], INFRACTIONS_SCHEMA)
    rows = {r.CODIGO_INFRACAO: r for r in build_infracoes_dim(paid, overdue, atualizadas, renainf).collect()}

    # stipulated code (absent from RENAINF): values from the bronze snapshot
    assert rows["7633-2"].NATUREZA == "GRAVISSIMA"
    assert rows["7633-2"].FATOR_MULTIPLICADOR == 10
    assert rows["7633-2"].VALOR_ESTIMADO == Decimal("2934.70")
    assert rows["7633-2"].CODIGO == 7633 and rows["7633-2"].AMPARO_LEGAL == "252"

    # in both references: the snapshot wins over the RENAINF derivation
    assert rows["5010-0"].VALOR_ESTIMADO == Decimal("900.00")
    assert rows["5010-0"].DESCRICAO_INFRACAO == "Dirigir sob influência de álcool (estipulado)"

    # RENAINF fallback: base value still applies; null RENAINF column -> 'Não informado'
    assert rows["5185-1"].NATUREZA == "GRAVE"
    assert rows["5185-1"].VALOR_ESTIMADO == Decimal("195.23")
    assert rows["5185-1"].AMPARO_LEGAL == "Não informado"
    assert rows["5185-1"].DESCRICAO_INFRACAO == "Iluminação defeituosa (RENAINF)"

    # in no reference: fines description kept, text fallbacks, NULL values
    assert rows["9999-9"].NATUREZA == "DESCONHECIDA"
    assert rows["9999-9"].CODIGO is None and rows["9999-9"].VALOR_ESTIMADO is None
    assert rows["9999-9"].DESCRICAO_INFRACAO == "Código novo sem referência"
    assert rows["9999-9"].INFRATOR == "Não informado"

    # reference codes never applied in the fines are excluded
    assert "5555-0" not in rows and "6666-0" not in rows
    assert len(rows) == 4


def test_classificacao_sql_patch_covers_all_170_codes():
    assert CLASSIFICACAO_SQL.is_file()
    statements = _split_sql_statements(CLASSIFICACAO_SQL.read_text(encoding="utf-8"))
    assert len(statements) == 1
    assert "MERGE INTO workspace.multas_analytics.infracoes" in statements[0]
    codes = re.findall(r"\('(\d+-\d+)',\s*'([A-Z]+)',\s*(\d+|NULL)\)", statements[0])
    assert len(codes) == 170
    assert len({codigo for codigo, _, _ in codes}) == 170  # no duplicates
    counts = Counter(natureza for _, natureza, _ in codes)
    assert dict(counts) == {"GRAVISSIMA": 93, "GRAVE": 51, "MEDIA": 21, "LEVE": 5}
    # fator only for gravíssima, and always greater than 1X
    for _, natureza, fator in codes:
        if natureza != "GRAVISSIMA":
            assert fator == "NULL"
        elif fator != "NULL":
            assert int(fator) > 1
