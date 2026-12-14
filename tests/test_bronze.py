#Unit tests for the bronze layer: column sanitization, strict schema, CSV read

from bronze_pipeline.bronze_lake import (
    SCHEMA_OVERDUE,
    SCHEMA_PAID,
    FINES_SOURCES,
    REFERENCE_SOURCES,
    SYNC_RULES,
    files_to_copy,
    read_csv_source,
    read_source,
    sanitize_column_names,
    sync_monthly_csvs,
)
from common.config import CSV_INFRACTIONS

def test_sanitize_replaces_special_characters(spark):
    df = spark.createDataFrame([("x",)], "`sobe; a (teste)=1` STRING")
    assert sanitize_column_names(df).columns == ["sobe__a__teste__1"]


def test_sanitize_keeps_clean_names(spark):
    df = spark.createDataFrame([("x",)], "codigo_infracao STRING")
    assert sanitize_column_names(df).columns == ["codigo_infracao"]


def test_sanitize_real_infraction_headers(spark):
    # Header names that actually come from the RENAINF reference CSV
    df = spark.createDataFrame([("x", "y")], "`Código da Infração` STRING, `Amparo Legal (CTB)` STRING")
    assert sanitize_column_names(df).columns == ["Código_da_Infração", "Amparo_Legal__CTB_"]


def test_schema_paid_matches_source_columns():
    # Header kept literal (QTDE): Auto Loader matches CSV columns BY NAME,
    # so the schema must mirror the file headers exactly.
    assert SCHEMA_PAID.names == [
        "ID_MUNICIPIO", "MUNICIPIO", "CODIGO_INFRACAO", "DESCRICAO_INFRACAO",
        "UF_PLACA_VEICULO", "TIPO_VEICULO", "CATEGORIA_VEICULO",
        "QTDE", "MES", "ANO",
    ]

def test_schema_overdue_matches_source_columns():
    assert SCHEMA_OVERDUE.names == [
        "ID_MUNICIPIO", "NOME_MUNICIPIO", "CODIGO_INFRACAO", "DESCRICAO_INFRACAO",
        "UF_PLACA_VEICULO", "TIPO_VEICULO", "CATEGORIA_VEICULO",
        "QTDE", "MES", "ANO",
    ]

def test_fines_sources_registry():
    # Incremental Auto Loader sources: schema, table and checkpoint are all required
    assert set(FINES_SOURCES) == {"paid", "overdue"}
    for source in FINES_SOURCES.values():
        assert source["schema"] is not None
        assert source["checkpoint"]
        assert source["table"]
    # The paid header names the quantity QTDE; standardized to QUANTIDADE downstream
    assert FINES_SOURCES["paid"]["schema"] is SCHEMA_PAID
    assert FINES_SOURCES["paid"]["rename"] == {"QTDE": "QUANTIDADE"}
    assert "rename" not in FINES_SOURCES["overdue"]

def test_read_csv_source_reads_reference_file(spark):
    # Light integration: reads the real RENAINF reference CSV shipped in the repo (read-only)
    df = read_csv_source(spark, CSV_INFRACTIONS)
    assert df.count() == 258
    assert len(df.columns) == 7


def test_reference_registry_and_read_source(spark):
    # Registry: only the RENAINF reference is a batch source, and only it requires sanitization
    assert set(REFERENCE_SOURCES) == {"infraction_codes"}
    assert REFERENCE_SOURCES["infraction_codes"]["sanitize"] is True

    # read_source applies the registry: sanitized headers on the RENAINF file
    df = read_source(spark, REFERENCE_SOURCES["infraction_codes"])
    assert df.count() == 258
    assert all(" " not in c and "(" not in c for c in df.columns)


class _FakeFileInfo:
    def __init__(self, name, size, path):
        self.name, self.size, self.path = name, size, path


class _FakeDbutils:
    """In-memory fs: ls reads a listing dict, cp records the copy and lands the file."""
    def __init__(self, listing):
        self.fs = self
        self._listing = listing
        self.copies = []

    def ls(self, path):
        return self._listing[path]

    def cp(self, src, dst):
        self.copies.append((src, dst))
        folder, name = dst.rsplit("/", 1)
        self._listing.setdefault(folder, []).append(_FakeFileInfo(name, 10, dst))


def test_sync_rules_align_with_fines_sources():
    # Every Auto Loader source owns exactly one sync rule (same keys, same folder)
    assert set(SYNC_RULES) == set(FINES_SOURCES)
    assert SYNC_RULES["paid"]["target"] == FINES_SOURCES["paid"]["path"]
    assert SYNC_RULES["overdue"]["target"] == FINES_SOURCES["overdue"]["path"]


def test_files_to_copy_returns_only_missing():
    source = [
        {"name": "multas_pagas_jan26.csv", "size": 10, "path": "/repo/data/multas_pagas_jan26.csv"},
        {"name": "multas_pagas_fev26.csv", "size": 10, "path": "/repo/data/multas_pagas_fev26.csv"},
    ]
    # fev26 already landed in the volume; only jan26 is new
    result = files_to_copy(source, {"multas_pagas_fev26.csv"})
    assert [entry["name"] for entry in result] == ["multas_pagas_jan26.csv"]


def test_sync_monthly_csvs_copies_only_missing():
    data_dir, target = "/repo/data", "/vol/pagas"
    fake = _FakeDbutils({
        data_dir: [
            _FakeFileInfo("multas_pagas_jan26.csv", 10, f"{data_dir}/multas_pagas_jan26.csv"),
            _FakeFileInfo("multas_pagas_fev26.csv", 10, f"{data_dir}/multas_pagas_fev26.csv"),
            _FakeFileInfo("tabela-codigo-infracoes-renainf.csv", 5, f"{data_dir}/tabela-codigo-infracoes-renainf.csv"),
        ],
        target: [_FakeFileInfo("multas_pagas_fev26.csv", 10, f"{target}/multas_pagas_fev26.csv")],
    })
    rules = {"paid": {"pattern": "multas_pagas_*.csv", "target": target}}

    copied = sync_monthly_csvs(fake, data_dir=data_dir, rules=rules)

    assert copied == 1  # only jan26; fev26 already there, RENAINF not matched
    assert fake.copies == [(f"{data_dir}/multas_pagas_jan26.csv", f"{target}/multas_pagas_jan26.csv")]

    # Idempotent: re-running the sync copies nothing
    assert sync_monthly_csvs(fake, data_dir=data_dir, rules=rules) == 0
    assert len(fake.copies) == 1
