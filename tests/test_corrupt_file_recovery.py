"""Pruebas de la Fase 3 (Byron): lectura segura, clasificacion, recuperacion, cuarentena y continuidad.
Casos obligatorios cubiertos: 1-8 y 19 (ver docs/fases/03_recuperacion_cuarentena.md)."""
import hashlib
import importlib.util
import os
import subprocess
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from src import corrupt_file_recovery as cfr
from src.corrupt_file_recovery import (CATEGORIES, QUARANTINE_CLASSES, REGISTER_COLUMNS, inspect_file,
                                       schema_classification, write_register)
from src.utils import IN_DATABRICKS, load_json

ROOT = Path(__file__).resolve().parent.parent
# Archivos danados de Apache parquet-testing (capa RAW del Volume lakehouse)
FIXTURES = Path(os.environ.get("ETL_FIXTURES", "/Volumes/workspace/nyc_taxi/lakehouse/raw/bad_parquet/apache_parquet_testing"))
_spec = importlib.util.spec_from_file_location("gcs", ROOT / "scripts" / "generar_controles_sinteticos.py")
gcs = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gcs)


def _sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def _write(tmp_path, name, content):
    p = tmp_path / name
    if isinstance(content, pa.Table):
        pq.write_table(content, p)
    else:
        p.write_bytes(content)
    return p


# ---------------------------------------------------------------- 1. archivo valido
def test_01_archivo_valido(spark, tmp_path):
    p = _write(tmp_path, "valido.parquet", pa.table({"a": list(range(10)), "b": [str(i) for i in range(10)]}))
    e, df = inspect_file(spark, p, "t")
    assert e["classification"] == cfr.READABLE_TEST_FILE and e["recovery_result"] == "READABLE"
    assert e["rows_recovered"] == 10 == e["rows_expected"] and df.count() == 10


# ---------------------------------------------------------------- 2. archivo vacio
def test_02_archivo_vacio_cero_bytes_y_sin_filas(spark, tmp_path):
    e, df = inspect_file(spark, _write(tmp_path, "vacio.parquet", b""), "t")
    assert e["classification"] == cfr.NOT_RECOVERABLE_EMPTY_FILE and df is None
    assert e["failure_stage"] == "FILE_CHECK"
    sin_filas = _write(tmp_path, "sin_filas.parquet", pa.table({"a": pa.array([], pa.int64())}))
    e2, _ = inspect_file(spark, sin_filas, "t")
    assert e2["classification"] == cfr.NOT_RECOVERABLE_EMPTY_FILE and e2["reason"] == "Parquet valido sin registros"


# ---------------------------------------------------------------- 3. archivo corrupto
@pytest.mark.parametrize("content,expected", [
    (b"PAR1broken", cfr.NOT_RECOVERABLE_CORRUPT_METADATA),                    # truncado: sin footer
    (b"PAR1" + b"\x00" * 64 + b"PAR1", cfr.NOT_RECOVERABLE_CORRUPT_METADATA),  # footer ilegible
    (b"col1,col2\n1,2\n", cfr.NOT_RECOVERABLE_UNSUPPORTED_FORMAT),             # CSV renombrado
])
def test_03_archivo_corrupto(spark, tmp_path, content, expected):
    e, df = inspect_file(spark, _write(tmp_path, "x.parquet", content), "t")
    assert e["classification"] == expected and df is None and e["recovery_result"] == "NOT_RECOVERED"
    assert e["exception"] or e["failure_stage"] == "FILE_CHECK"


def test_03b_footer_truncado_sintetico(spark, tmp_path):
    e, _ = inspect_file(spark, _write(tmp_path, "trunc.parquet", gcs.truncated_footer()), "t")
    assert e["classification"] == cfr.NOT_RECOVERABLE_CORRUPT_METADATA and "truncado" in e["reason"]


# ---------------------------------------------------------------- 4. metadatos incompatibles
@pytest.mark.skipif(not FIXTURES.exists(), reason="fixtures Apache no disponibles")
def test_04_metadatos_incompatibles(spark):
    e, _ = inspect_file(spark, FIXTURES / "PARQUET-1481.parquet", "t")   # tipo Thrift corrupto en el esquema
    assert e["classification"] == cfr.NOT_RECOVERABLE_CORRUPT_METADATA
    assert "TProtocolException" in e["exception"]
    # Spark "lee" DICTHEADER pero devuelve 0 de 25 filas: la perdida silenciosa debe detectarse
    e2, df2 = inspect_file(spark, FIXTURES / "ARROW-RS-GH-6229-DICTHEADER.parquet", "t")
    assert e2["classification"] == cfr.NOT_RECOVERABLE_CORRUPT_METADATA and df2 is None
    assert e2["rows_expected"] == 25 and "perdida silenciosa" in e2["exception"]


# ---------------------------------------------------------------- 5. recuperacion de informacion
def test_05_recuperacion_parcial_por_row_group(spark, tmp_path):
    p = _write(tmp_path, "parcial.parquet", gcs.partial_row_groups())
    e, df = inspect_file(spark, p, "t", stage_dir=tmp_path / "stage")
    assert e["classification"] == cfr.PARTIALLY_RECOVERABLE and e["recovery_result"] == "PARTIAL_ROW_GROUPS"
    assert e["rows_expected"] == 300 and e["rows_recovered"] == 200 and df.count() == 200
    ok = [rg["ok"] for rg in e["alternate_reader"]["row_groups"]]
    assert ok == [True, False, True]
    ids = sorted(r.id for r in df.select("id").collect())          # solo filas de los grupos completos
    assert ids == list(range(0, 100)) + list(range(200, 300))


@pytest.mark.skipif(not FIXTURES.exists(), reason="fixtures Apache no disponibles")
def test_05b_recuperacion_lector_alternativo(spark, tmp_path):
    e, df = inspect_file(spark, FIXTURES / "nation.dict-malformed.parquet", "t", stage_dir=tmp_path)
    if IN_DATABRICKS:
        # El lector de Databricks decodifica completo este archivo (25 filas) y PyArrow coincide: queda certificado
        assert e["spark"]["ok"] is True and df.count() == 25
        assert e["classification"] == cfr.READABLE_TEST_FILE
        return
    assert e["recovery_result"] == "RECOVERED_ALTERNATE_READER" and df.count() == 25
    assert e["spark"]["ok"] is False   # Spark falla; lo recupera solo el lector alternativo -> no certificable
    assert e["classification"] == cfr.PARTIALLY_RECOVERABLE


# ---------------------------------------------------------------- 6. clasificacion tecnica
EXPECTED = {
    "ARROW-GH-41317.parquet": cfr.PARTIALLY_RECOVERABLE,
    "ARROW-GH-41321.parquet": cfr.NOT_RECOVERABLE_CORRUPT_METADATA,
    "ARROW-GH-43605.parquet": cfr.READABLE_TEST_FILE,
    "ARROW-GH-45185.parquet": cfr.PARTIALLY_RECOVERABLE,
    "ARROW-GH-47662.parquet": cfr.NOT_RECOVERABLE_CORRUPT_METADATA,
    "ARROW-RS-GH-11261-FLBA-DICT.parquet": cfr.NOT_RECOVERABLE_UNSUPPORTED_FORMAT,
    "ARROW-RS-GH-6229-LEVELS.parquet": cfr.NOT_RECOVERABLE_CORRUPT_METADATA,
    "csv_disfrazado.parquet": cfr.NOT_RECOVERABLE_UNSUPPORTED_FORMAT,
    "empty_file.parquet": cfr.NOT_RECOVERABLE_EMPTY_FILE,
    "variants/out_of_range_element_count.parquet": cfr.NOT_RECOVERABLE_UNSUPPORTED_FORMAT,
}
if IN_DATABRICKS:
    # Diferencias de lector documentadas (docs/fases/03_recuperacion_cuarentena.md): con Spark de Databricks
    # 11261 se lee (52 filas) pero PyArrow lo rechaza, y en 6229-LEVELS PyArrow recupera la unica fila.
    EXPECTED.update({"ARROW-RS-GH-11261-FLBA-DICT.parquet": cfr.PARTIALLY_RECOVERABLE,
                     "ARROW-RS-GH-6229-LEVELS.parquet": cfr.PARTIALLY_RECOVERABLE})


@pytest.mark.skipif(not FIXTURES.exists(), reason="fixtures Apache no disponibles")
@pytest.mark.parametrize("name,expected", sorted(EXPECTED.items()))
def test_06_clasificacion_fixtures_reales(spark, tmp_path, name, expected):
    e, _ = inspect_file(spark, FIXTURES / name, "t", stage_dir=tmp_path)
    assert e["classification"] == expected, e


@pytest.mark.parametrize("builder,expected", [
    (gcs.missing_columns, cfr.RECUPERABLE_MISSING_COLUMNS),
    (gcs.renamed_columns, cfr.RECUPERABLE_SCHEMA_MISMATCH),
    (gcs.type_casting, "RECUPERABLE_TYPE_CASTING"),
])
def test_06b_clasificacion_de_esquema(spark, tmp_path, canonical, builder, expected):
    p = _write(tmp_path, "s.parquet", builder())
    df = spark.read.parquet(str(p))
    exp = load_json(ROOT / "metadata" / "expected_schema_yellow.json")
    cls, summ = schema_classification(df, "yellow", canonical, exp, "t", p.name)
    assert cls == cfr.SANTI_CATEGORY_MAP.get(expected, expected)


def test_06c_conversion_fallida_queda_registrada(spark, tmp_path, canonical):
    p = _write(tmp_path, "tc.parquet", gcs.type_casting())
    df = spark.read.parquet(str(p))
    lineage = dict(partition_year=None, partition_month=None, source_file=p.name, ingestion_timestamp=None,
                   quality_status="X", process_id="t", schema_hash="h", recovery_category="c")
    out, stats = cfr.homologate(df, "yellow", canonical, lineage, tmp_path / "cast")
    assert stats["fails"] == {"fare_amount": 3} and out.count() == 60          # no se pierden filas
    assert out.filter("fare_amount IS NULL").count() == 3                     # NULL controlado, no 0
    assert spark.read.parquet(str(tmp_path / "cast")).count() == 3            # evidencia de las filas origen


# ---------------------------------------------------------------- 7. cuarentena
def test_07_registro_de_cuarentena(spark, tmp_path):
    rows = []
    for name, content in [("vacio.parquet", b""), ("csv.parquet", b"a,b\n1,2\n"), ("rota.parquet", b"PAR1xx")]:
        e, _ = inspect_file(spark, _write(tmp_path, name, content), "pid_q", service_type=None)
        rows.append(e)
    assert all(r["classification"] in QUARANTINE_CLASSES for r in rows)
    df = write_register(rows, tmp_path / "q" / "quarantine_register")
    obligatorios = ["process_id", "file_name", "file_path", "service_type", "classification", "reason",
                    "exception", "processed_at", "failure_stage", "recommended_action", "recovery_result"]
    assert all(c in df.columns for c in obligatorios) and set(REGISTER_COLUMNS) == set(df.columns)
    leido = pd.read_parquet(tmp_path / "q" / "quarantine_register.parquet")
    assert len(leido) == 3 and set(leido.process_id) == {"pid_q"} and leido.reason.notna().all()
    assert leido.recommended_action.notna().all() and leido.processed_at.notna().all()
    assert (tmp_path / "q" / "quarantine_register.csv").exists()


# ---------------------------------------------------------------- 8. continuidad ante errores
def test_08_continuidad_lote_mixto(spark, tmp_path):
    files = [_write(tmp_path, "a_vacio.parquet", b""), _write(tmp_path, "b_csv.parquet", b"x,y\n"),
             _write(tmp_path, "c_rota.parquet", b"PAR1" + b"\x01" * 30 + b"PAR1"),
             _write(tmp_path, "d_parcial.parquet", gcs.partial_row_groups()),
             _write(tmp_path, "e_ok.parquet", pa.table({"v": [1, 2, 3]}))]
    resultados = [inspect_file(spark, f, "t", stage_dir=tmp_path / "st")[0] for f in files]
    assert len(resultados) == 5 and all(r["classification"] for r in resultados)
    assert resultados[-1]["classification"] == cfr.READABLE_TEST_FILE      # el ultimo se procesa igual


def test_08b_caida_del_lector_alternativo_no_detiene(spark, tmp_path, monkeypatch):
    """Simula un segfault (codigo -11) del subproceso PyArrow: se registra y el proceso continua."""
    real_run = subprocess.run

    def fake_run(cmd, *a, **k):
        if "src.arrow_reader" in cmd:
            return subprocess.CompletedProcess(cmd, -11, "", "Segmentation fault")
        return real_run(cmd, *a, **k)
    monkeypatch.setattr(cfr.subprocess, "run", fake_run)
    e, df = inspect_file(spark, _write(tmp_path, "r.parquet", b"PAR1" + b"\x00" * 40 + b"PAR1"), "t")
    assert e["alternate_reader"]["crashed"] and e["classification"] == cfr.NOT_RECOVERABLE_CORRUPT_METADATA


def test_08c_categorias_obligatorias_definidas():
    assert CATEGORIES == ["RECUPERABLE_SCHEMA_MISMATCH", "RECUPERABLE_MISSING_COLUMNS", "RECUPERABLE_TYPE_CASTING",
                          "PARTIALLY_RECOVERABLE", "NOT_RECOVERABLE_CORRUPT_METADATA", "NOT_RECOVERABLE_EMPTY_FILE",
                          "NOT_RECOVERABLE_UNSUPPORTED_FORMAT"]


def test_08d_spark_no_ignora_archivos_corruptos():
    texto = (ROOT / "src" / "utils.py").read_text(encoding="utf-8")
    assert '.config("spark.sql.files.ignoreCorruptFiles", "false")' in texto


# ---------------------------------------------------------------- 19. conservacion de RAW
@pytest.mark.skipif(not FIXTURES.exists(), reason="fixtures Apache no disponibles")
def test_19_raw_no_se_modifica(spark, tmp_path):
    files = sorted(FIXTURES.rglob("*.parquet"))
    antes = {f: (_sha(f), f.stat().st_mtime_ns) for f in files}
    for f in files:
        inspect_file(spark, f, "t", stage_dir=tmp_path / "stage")
    despues = {f: (_sha(f), f.stat().st_mtime_ns) for f in files}
    assert antes == despues
    assert not any(p.name.startswith(".recovery_stage") for p in FIXTURES.rglob("*"))
