"""Fase 3 (Byron) - Recuperacion de archivos Parquet problematicos, cuarentena tecnica y BRONZE consolidado.

Principios:
* RAW nunca se modifica: los archivos solo se abren en modo lectura y se registra su SHA-256.
* Cada archivo se procesa dentro de su propio try/except: un fallo nunca detiene el lote.
* Un archivo NO se considera recuperado por poder leer su esquema. Spark decodifica TODAS las columnas con
  una accion real (agregacion sobre cada columna) y las filas decodificadas se comparan con num_rows del footer.
* Lector alternativo independiente (PyArrow) en un SUBPROCESO aislado con timeout (src/arrow_reader.py):
  recupera unicamente row groups completos y validados.
* Regla de los dos lectores: si solo uno de los dos lectores acepta el archivo, los datos no se pueden
  certificar -> PARTIALLY_RECOVERABLE (requiere revision).
* Los archivos genericos de Apache Parquet Testing y los controles sinteticos NUNCA entran a BRONZE de taxis.
* No se usa spark.sql.files.ignoreCorruptFiles (queda en false en src/utils.get_spark).
"""
import hashlib
import json
import shutil
import subprocess
import sys
from collections import Counter
from functools import reduce
from pathlib import Path

from pyspark.sql import functions as F

from src.extract import _short_error
from src.schema_recovery import _find_column, _loss_stats, _rebuild, build_canonical_df, diagnose_file
from src.utils import PROJECT_ROOT, load_json, schema_hash, to_posix, utc_now

# ----------------------------------------------------------------------------- categorias obligatorias
RECUPERABLE_SCHEMA_MISMATCH = "RECUPERABLE_SCHEMA_MISMATCH"
RECUPERABLE_MISSING_COLUMNS = "RECUPERABLE_MISSING_COLUMNS"
RECUPERABLE_TYPE_CASTING = "RECUPERABLE_TYPE_CASTING"
PARTIALLY_RECOVERABLE = "PARTIALLY_RECOVERABLE"
NOT_RECOVERABLE_CORRUPT_METADATA = "NOT_RECOVERABLE_CORRUPT_METADATA"
NOT_RECOVERABLE_EMPTY_FILE = "NOT_RECOVERABLE_EMPTY_FILE"
NOT_RECOVERABLE_UNSUPPORTED_FORMAT = "NOT_RECOVERABLE_UNSUPPORTED_FORMAT"
CATEGORIES = [RECUPERABLE_SCHEMA_MISMATCH, RECUPERABLE_MISSING_COLUMNS, RECUPERABLE_TYPE_CASTING,
              PARTIALLY_RECOVERABLE, NOT_RECOVERABLE_CORRUPT_METADATA, NOT_RECOVERABLE_EMPTY_FILE,
              NOT_RECOVERABLE_UNSUPPORTED_FORMAT]
# Clasificaciones informativas (archivo sano): no son errores y no van a cuarentena
SCHEMA_OK = "SCHEMA_OK"
READABLE_TEST_FILE = "READABLE_TEST_FILE"

# La Fase 2 (Santi) usa el prefijo en espanol; se normaliza a las categorias obligatorias del caso
SANTI_CATEGORY_MAP = {"RECUPERABLE_SCHEMA_MISMATCH": RECUPERABLE_SCHEMA_MISMATCH,
                      "RECUPERABLE_MISSING_COLUMNS": RECUPERABLE_MISSING_COLUMNS,
                      "RECUPERABLE_TYPE_CASTING": RECUPERABLE_TYPE_CASTING,
                      "SCHEMA_OK": SCHEMA_OK}

ACTIONS = {
    RECUPERABLE_SCHEMA_MISMATCH: "Homologar al esquema canonico mediante alias documentados",
    RECUPERABLE_MISSING_COLUMNS: "Homologar completando las columnas ausentes con NULL tipado (nunca con cero)",
    RECUPERABLE_TYPE_CASTING: "Convertir con try_cast y revisar los valores no convertibles registrados",
    PARTIALLY_RECOVERABLE: "Revisar manualmente; usar solo los datos certificados y solicitar el original a la fuente",
    NOT_RECOVERABLE_CORRUPT_METADATA: "Solicitar reenvio del archivo original a la fuente; conservar evidencia",
    NOT_RECOVERABLE_EMPTY_FILE: "Solicitar reenvio a la fuente; el archivo no contiene registros",
    NOT_RECOVERABLE_UNSUPPORTED_FORMAT: "Verificar el formato real con la fuente o usar un lector compatible",
    SCHEMA_OK: "Sin accion",
    READABLE_TEST_FILE: "Conservar aislado como evidencia; no forma parte de los datos de taxis",
}
QUARANTINE_CLASSES = {PARTIALLY_RECOVERABLE, NOT_RECOVERABLE_CORRUPT_METADATA, NOT_RECOVERABLE_EMPTY_FILE,
                      NOT_RECOVERABLE_UNSUPPORTED_FORMAT}
SYNTHETIC_NAMES = {"empty_file.parquet", "csv_disfrazado.parquet"}
UNSUPPORTED_HINTS = ("illegal parquet type", "unsupported", "not supported", "does not support")
ALT_READER_TIMEOUT_S = 120

REGISTER_COLUMNS = ["process_id", "file_name", "file_path", "service_type", "source_system", "is_synthetic_control",
                    "classification", "reason", "exception", "processed_at", "failure_stage",
                    "recommended_action", "recovery_result", "recovery_method", "rows_expected",
                    "rows_recovered", "file_size_bytes", "sha256", "evidence_file"]


# ----------------------------------------------------------------------------- utilidades
def save_json(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    tmp.replace(path)


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _key(path):
    return hashlib.sha256(to_posix(path).encode()).hexdigest()[:20]


def _magic(path):
    size = path.stat().st_size
    with open(path, "rb") as fh:
        head = fh.read(4)
        fh.seek(max(size - 4, 0))
        tail = fh.read(4)
    return head, tail


def _looks_like_text(path):
    with open(path, "rb") as fh:
        sample = fh.read(512)
    return bool(sample) and all(b in b"\t\r\n" or 32 <= b < 127 for b in sample)


def _is_variant_layout(spark_schema):
    """Codificacion VARIANT sin anotar (par metadata/value binario). Spark 3.5 no tiene decodificador VARIANT."""
    fields = {f.name: f.dataType.simpleString() for f in spark_schema.fields}
    return fields == {"metadata": "binary", "value": "binary"}


def is_synthetic(path):
    p = Path(path)
    return p.name in SYNTHETIC_NAMES or p.name.startswith("SYNTH_") or "synthetic_controls" in p.parts


def synthetic_service_hint(name, services):
    """SYNTH_yellow_xxx.parquet -> 'yellow' (control con forma de un servicio TLC)."""
    parts = name.split("_")
    return parts[1] if len(parts) > 2 and parts[1] in services else None


# ----------------------------------------------------------------------------- lectores
def spark_decode(spark, path):
    """Lee con Spark y fuerza la decodificacion de TODAS las columnas con una accion real.
    Devuelve dict con stage, rows_decoded, schema, df y error."""
    out = {"ok": False, "stage": "SPARK_METADATA", "rows_decoded": None, "df": None, "schema": None,
           "error_type": None, "error": None}
    try:
        df = spark.read.parquet(to_posix(path))
        out["schema"] = df.schema
        out["stage"] = "SPARK_DATA"
        # count(col) por cada columna obliga a decodificar todas las paginas (no basta con el footer)
        aggs = [F.count(F.lit(1)).alias("__rows")] + [F.count(F.col(f"`{c}`")).alias(f"c{i}")
                                                      for i, c in enumerate(df.columns)]
        row = df.agg(*aggs).collect()[0]
        out.update(ok=True, rows_decoded=int(row["__rows"]), df=df)
    except Exception as exc:  # noqa: BLE001
        out["error_type"], out["error"] = _short_error(exc)
    return out


def run_alternate_reader(path, out_path=None, timeout=ALT_READER_TIMEOUT_S):
    """Ejecuta src/arrow_reader.py en un subproceso aislado. Una caida nativa o un timeout se registran."""
    cmd = [sys.executable, "-m", "src.arrow_reader", str(path), str(out_path) if out_path else "-"]
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, cwd=str(PROJECT_ROOT))
    except subprocess.TimeoutExpired:
        return {"footer_ok": False, "crashed": True, "footer_error": f"Timeout del lector alternativo ({timeout} s)",
                "row_groups": [], "rows_recovered": 0, "rows_expected": None}
    if r.returncode != 0:
        return {"footer_ok": False, "crashed": True, "returncode": r.returncode,
                "footer_error": f"El lector alternativo termino con codigo {r.returncode}: {r.stderr[-800:]}",
                "row_groups": [], "rows_recovered": 0, "rows_expected": None}
    return json.loads(r.stdout.strip().splitlines()[-1])


# ----------------------------------------------------------------------------- clasificacion fisica
def classify_physical(spark, path, stage_dir):
    """Clasificacion fisica de un archivo. Devuelve (evidencia, df_spark_certificado_o_None).

    El df devuelto es: el archivo original si Spark y el conteo del footer coinciden, o el Parquet
    reescrito por el lector alternativo (solo row groups completos), siempre verificado por Spark.
    """
    path = Path(path)
    ev = {"file_size_bytes": path.stat().st_size, "failure_stage": None, "exception": None,
          "rows_expected": None, "rows_recovered": 0, "recovery_method": "NONE", "recovery_result": "NOT_RECOVERED",
          "spark": None, "alternate_reader": None}

    def done(cls, reason, result="NOT_RECOVERED", stage=None, df=None):
        ev.update(classification=cls, reason=reason, recovery_result=result,
                  recommended_action=ACTIONS[cls])
        if stage:
            ev["failure_stage"] = stage
        return ev, df

    # 1. Verificaciones fisicas sin lector Parquet
    if ev["file_size_bytes"] == 0:
        ev["rows_expected"] = 0
        return done(NOT_RECOVERABLE_EMPTY_FILE, "Archivo de 0 bytes: sin footer ni datos", stage="FILE_CHECK")
    head, tail = _magic(path)
    if head != b"PAR1":
        kind = "texto plano (posible CSV renombrado)" if _looks_like_text(path) else "binario desconocido"
        return done(NOT_RECOVERABLE_UNSUPPORTED_FORMAT,
                    f"Sin bytes magicos PAR1 al inicio: el contenido es {kind}", stage="FILE_CHECK")

    # 2. Spark (lector de referencia) con decodificacion completa
    sp = spark_decode(spark, path)
    ev["spark"] = {k: sp[k] for k in ("ok", "stage", "rows_decoded", "error_type", "error")}
    # 3. Lector alternativo independiente (subproceso aislado)
    stage_dir = Path(stage_dir)
    stage_dir.mkdir(parents=True, exist_ok=True)
    staged = stage_dir / f"{_key(path)}.parquet"
    if staged.exists():
        staged.unlink()
    alt = run_alternate_reader(path, staged)
    ev["alternate_reader"] = alt
    ev["rows_expected"] = alt.get("rows_expected")

    if tail != b"PAR1":
        ev["exception"] = sp["error"] or alt.get("footer_error")
        return done(NOT_RECOVERABLE_CORRUPT_METADATA,
                    "Archivo truncado: falta el footer (sin bytes magicos PAR1 al final)", stage="FILE_CHECK")

    alt_full = alt.get("footer_ok") and alt["rows_recovered"] == alt["rows_expected"] and alt["rows_expected"]
    alt_errors = " ".join([alt.get("footer_error") or ""] + [rg["error"] or "" for rg in alt.get("row_groups", [])])

    if sp["ok"]:
        rows, expected = sp["rows_decoded"], alt.get("rows_expected")
        ev["rows_recovered"] = rows
        if expected is not None and rows != expected:
            ev["failure_stage"] = "SPARK_DATA"
            ev["exception"] = (f"Spark decodifico {rows} filas pero el footer declara {expected} "
                               f"(perdida silenciosa). Lector alternativo: {alt_errors.strip()[:600]}")
            if alt_full:
                return _from_alternate(spark, ev, staged, done,
                                       "Spark pierde filas en silencio; solo el lector alternativo decodifica todo")
            ev["rows_recovered"] = 0
            return done(NOT_RECOVERABLE_CORRUPT_METADATA,
                        f"Encabezados de pagina/diccionario inconsistentes: Spark devuelve {rows} de {expected} "
                        "filas y el lector alternativo rechaza el archivo")
        if rows == 0:
            return done(NOT_RECOVERABLE_EMPTY_FILE, "Parquet valido sin registros", stage="SPARK_DATA")
        if _is_variant_layout(sp["schema"]):
            ev["rows_recovered"] = 0
            return done(NOT_RECOVERABLE_UNSUPPORTED_FORMAT,
                        "Codificacion VARIANT (metadata/value binario): Spark 3.5 solo lee los bytes y no puede "
                        "decodificar ni validar la estructura", result="READ_AS_RAW_BINARY_NOT_VALIDATED",
                        stage="SEMANTIC_DECODE")
        if not alt.get("footer_ok") or not alt_full:
            ev["exception"] = alt_errors.strip()[:2000]
            return done(PARTIALLY_RECOVERABLE,
                        f"Spark decodifica {rows} filas pero el lector alternativo rechaza el archivo; "
                        "datos no certificables", result="READ_SINGLE_READER_SPARK", stage="CROSS_VALIDATION",
                        df=sp["df"])
        ev["recovery_method"] = "SPARK"
        return done(READABLE_TEST_FILE, "Spark y el lector alternativo decodifican todas las filas declaradas",
                    result="READABLE", df=sp["df"])

    # 4. Spark fallo
    ev["failure_stage"] = sp["stage"]
    ev["exception"] = f"{sp['error_type']}: {sp['error']}"
    spark_unsupported = any(h in (sp["error"] or "").lower() for h in UNSUPPORTED_HINTS)
    if alt.get("crashed") or not alt.get("footer_ok"):
        if "magic bytes" in (alt.get("footer_error") or "").lower():
            return done(NOT_RECOVERABLE_UNSUPPORTED_FORMAT, "Ningun lector reconoce el archivo como Parquet")
        return done(NOT_RECOVERABLE_CORRUPT_METADATA,
                    f"Footer/esquema ilegible para Spark ({sp['stage']}) y para el lector alternativo")
    if alt_full:
        if spark_unsupported:
            return _from_alternate(spark, ev, staged, done, "Tipo fisico no soportado por Spark; el lector "
                                   "alternativo decodifica todo y convierte el tipo", cls=RECUPERABLE_TYPE_CASTING)
        return _from_alternate(spark, ev, staged, done,
                               "Spark falla al decodificar; solo el lector alternativo acepta el archivo")
    if alt["rows_recovered"] > 0:
        ok = sum(1 for rg in alt["row_groups"] if rg["ok"])
        return _from_alternate(spark, ev, staged, done,
                               f"Recuperados {ok} de {alt['row_groups_total']} row groups completos "
                               f"({alt['rows_recovered']} de {alt['rows_expected']} filas)",
                               result="PARTIAL_ROW_GROUPS")
    if spark_unsupported and any(h in alt_errors.lower() for h in UNSUPPORTED_HINTS):
        return done(NOT_RECOVERABLE_UNSUPPORTED_FORMAT,
                    "Codificacion/tipo no soportado por ninguno de los dos lectores")
    return done(NOT_RECOVERABLE_CORRUPT_METADATA,
                "Footer legible pero encabezados de pagina, niveles o tamanos inconsistentes: "
                "0 row groups recuperables")


def _from_alternate(spark, ev, staged, done, reason, cls=PARTIALLY_RECOVERABLE, result="RECOVERED_ALTERNATE_READER"):
    """Verifica con Spark (decodificacion completa) el Parquet reescrito por el lector alternativo."""
    alt = ev["alternate_reader"]
    if not alt.get("recovered_path"):
        ev["rows_recovered"] = 0
        return done(cls, reason + " (sin archivo recuperado)")
    chk = spark_decode(spark, staged)
    ev["recovered_verification"] = {k: chk[k] for k in ("ok", "rows_decoded", "error")}
    if not chk["ok"] or chk["rows_decoded"] != alt["rows_recovered"]:
        ev["rows_recovered"] = 0
        return done(cls, reason + "; Spark no pudo verificar el archivo recuperado")
    ev["rows_recovered"] = chk["rows_decoded"]
    ev["recovery_method"] = "ALTERNATE_READER_ROW_GROUPS"
    ev["recovered_file"] = to_posix(staged)
    return done(cls, reason, result=result, df=chk["df"])


# ----------------------------------------------------------------------------- compatibilidad (API original)
def inspect_file(spark, path, process_id, source_system="apache_parquet_testing", service_type=None, stage_dir=None):
    """Inspecciona un archivo aislado. Devuelve (evidencia, DataFrame_o_None). Nunca lanza excepcion."""
    path = Path(path)
    if stage_dir is None:   # nunca junto al original: RAW no se modifica
        import tempfile
        stage_dir = Path(tempfile.mkdtemp(prefix=f"recovery_stage_{process_id}_"))
    base = dict(process_id=process_id, file_name=path.name, file_path=to_posix(path), source_system=source_system,
                service_type=service_type, processed_at=utc_now().isoformat())
    try:
        ev, df = classify_physical(spark, path, stage_dir)
    except Exception as exc:  # noqa: BLE001
        ev, df = dict(classification=PARTIALLY_RECOVERABLE, reason="Error inesperado durante la inspeccion",
                      exception=str(exc)[:2000], failure_stage="INSPECTION", recovery_result="NOT_RECOVERED",
                      recommended_action=ACTIONS[PARTIALLY_RECOVERABLE], rows_recovered=0), None
    return {**base, **ev}, df


# ----------------------------------------------------------------------------- clasificacion de esquema
def schema_classification(spark_df, svc, canonical, expected, process_id, file_name):
    """Diagnostico canonico reutilizando la Fase 2 (diagnose_file de Santi). Devuelve (categoria, resumen)."""
    inv = dict(service_type=svc, file_name=file_name, schema_hash=schema_hash(spark_df.schema),
               schema_json=spark_df.schema.json())
    _, summ = diagnose_file(inv, expected, canonical["column_aliases"], process_id)
    return SANTI_CATEGORY_MAP.get(summ["category"], summ["category"]), summ


def homologate(obj, svc, canonical, lineage, cast_dir):
    """Homologa al canonico, cuenta conversiones fallidas y guarda las filas origen afectadas."""
    out, checks = build_canonical_df(obj, svc, canonical, lineage)
    stats = _loss_stats(obj, svc, canonical, checks)
    if stats["fails"]:
        conds = [orig.isNotNull() & _rebuild(obj, svc, canonical, name).isNull() for name, orig in checks]
        (obj.filter(reduce(lambda a, b: a | b, conds)).withColumn("__failed_columns", F.lit(",".join(stats["fails"])))
            .coalesce(1).write.mode("overwrite").parquet(to_posix(cast_dir)))
    return out, stats


# ----------------------------------------------------------------------------- orquestacion de la Fase 3
def _pending_files(spark, cfg, process_id):
    """Archivos entregados por la Fase 2 (handoff) + archivos de bad_parquet no listados."""
    audit = Path(cfg["resolved"]["audit"])
    pending = []
    hand_path = audit / "handoff_fase3_archivos_pendientes"
    if hand_path.exists():
        hand = spark.read.parquet(to_posix(hand_path)).filter(F.col("process_id") == process_id)
        pending = [r.asDict() for r in hand.collect()]
    known = {d["file_path"] for d in pending}
    for p in sorted(Path(cfg["resolved"]["bad_parquet"]).rglob("*.parquet")):
        if to_posix(p) not in known:
            pending.append(dict(file_name=p.name, file_path=to_posix(p), service_type="bad_parquet",
                                source_system="apache_parquet_testing", preliminary_category=None))
    return pending


def _schema_ok_files(spark, cfg, process_id):
    """Archivos TLC homologados por la Fase 2, con su categoria (para el registro de recuperacion)."""
    p = Path(cfg["resolved"]["audit"]) / "schema_file_status"
    if not p.exists():
        return []
    return [r.asDict() for r in spark.read.parquet(to_posix(p)).filter(F.col("process_id") == process_id).collect()]


def _register_row(e):
    return {c: e.get(c) for c in REGISTER_COLUMNS}


def write_register(rows, path_base):
    """Escribe un registro pequeno como Parquet (un archivo) y CSV legible."""
    import pandas as pd
    df = pd.DataFrame([_register_row(r) for r in rows], columns=REGISTER_COLUMNS)
    for c in ("rows_expected", "rows_recovered", "file_size_bytes"):
        df[c] = pd.array(df[c], dtype="Int64")
    path_base = Path(path_base)
    path_base.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path_base.with_suffix(".parquet"), index=False)
    df.to_csv(path_base.with_suffix(".csv"), index=False, encoding="utf-8")
    return df


def run_recovery(spark, cfg, process_id, log=print):
    """Ejecuta la Fase 3 completa para un process_id. Devuelve la ruta del BRONZE consolidado."""
    r = cfg["resolved"]
    services = set(cfg["sources"]["services"])
    audit, bronze = Path(r["audit"]), Path(r["bronze"])
    byron = audit / "byron" / process_id
    qdir = Path(r["quarantine"]) / "files" / process_id
    # Idempotencia: las salidas de este process_id se regeneran completas (solo carpetas propias de la Fase 3)
    for d in (qdir, byron / "recovery_evidence", byron / "recovery_stage", byron / "cast_errors",
              byron / "synthetic_canonical", byron / "canonical_recovered"):
        shutil.rmtree(d, ignore_errors=True)
    canonical = load_json(Path(r["metadata"]) / "canonical_schema_trips.json")
    expected = {s: load_json(Path(r["metadata"]) / f"expected_schema_{s}.json") for s in services}

    base = spark.read.parquet(to_posix(bronze / "trips")).filter(F.col("process_id") == process_id)
    if not base.take(1):
        raise ValueError(f"No existe BRONZE de la Fase 2 para process_id={process_id}")

    reports, recovered_frames, replaced = [], [], set()

    # (a) Archivos TLC ya homologados por la Fase 2: se registran con la categoria normalizada
    for s in _schema_ok_files(spark, cfg, process_id):
        if s["homologation_status"] != "HOMOLOGATED":
            continue
        cls = SANTI_CATEGORY_MAP.get(s["recovery_category"], s["recovery_category"])
        detail = {k: s[k] for k in ("missing_columns", "extra_columns", "renamed_columns", "type_mismatch_columns",
                                    "cast_failures") if s.get(k)}
        reports.append(dict(process_id=process_id, file_name=s["file_name"], file_path=s["file_path"],
                            service_type=s["service_type"], is_synthetic_control=False,
                            source_system="nyc_tlc",
                            classification=cls, reason="Homologado por la Fase 2: " + json.dumps(detail),
                            exception=None, processed_at=utc_now().isoformat(), failure_stage=None,
                            recommended_action=ACTIONS.get(cls, ""), recovery_result="RECOVERED_TO_BRONZE",
                            recovery_method="SPARK_PHASE2", rows_expected=s["rows_in"], rows_recovered=s["rows_out"],
                            file_size_bytes=None, sha256=None, schema_detail=detail))

    # (b) Archivos pendientes: cada uno aislado en su propio try/except
    for d in _pending_files(spark, cfg, process_id):
        path = Path(d["file_path"])
        svc = d.get("service_type")
        real_taxi = svc in services
        synthetic = is_synthetic(path)
        source = "synthetic_control" if synthetic else d.get("source_system") or "apache_parquet_testing"
        try:
            digest = sha256_file(path)
            e, df = inspect_file(spark, path, process_id, source, svc if real_taxi else None,
                                 stage_dir=byron / "recovery_stage")
            e.update(sha256=digest, is_synthetic_control=synthetic, preliminary_category=d.get("preliminary_category"))
            hint = synthetic_service_hint(path.name, services) if synthetic else None
            target_svc = svc if real_taxi else hint
            if df is not None and target_svc and e["classification"] in (READABLE_TEST_FILE, RECUPERABLE_TYPE_CASTING,
                                                                         PARTIALLY_RECOVERABLE):
                # Archivo con forma de taxi: clasificacion de esquema contra el canonico (Fase 2)
                cls, summ = schema_classification(df, target_svc, canonical, expected[target_svc], process_id, path.name)
                m_year = m_month = None
                if real_taxi:   # yellow_tripdata_2023-01 -> 2023, 1
                    y, m = path.stem.rsplit("_", 1)[1].split("-")
                    m_year, m_month = int(y), int(m)
                lineage = dict(partition_year=m_year, partition_month=m_month, source_file=path.name,
                               ingestion_timestamp=utc_now(), quality_status="PENDING_VALIDATION",
                               process_id=process_id, schema_hash=schema_hash(df.schema), recovery_category=cls)
                if real_taxi and target_svc == "fhvhv":
                    needed = {"base_passenger_fare", "tolls", "bcf", "sales_tax", "congestion_surcharge", "airport_fee", "tips"}
                    if not needed.issubset(df.columns):
                        raise ValueError("Contrato total_amount FHVHV incompleto: requiere revision con Santi")
                out, stats = homologate(df, target_svc, canonical, lineage, byron / "cast_errors" / _key(path))
                if stats["fails"] and cls != PARTIALLY_RECOVERABLE:
                    cls = RECUPERABLE_TYPE_CASTING
                if e["classification"] == PARTIALLY_RECOVERABLE:
                    cls = PARTIALLY_RECOVERABLE   # la limitacion fisica prevalece sobre la de esquema
                out = out.withColumn("recovery_category", F.lit(cls))
                e.update(classification=cls, recommended_action=ACTIONS[cls], cast_failures=stats["fails"],
                         schema_detail={k: summ[k] for k in ("missing", "extra", "renamed", "mismatch")},
                         canonical_rows=stats["rows"])
                if real_taxi:
                    dest = byron / "canonical_recovered" / _key(path)
                    out.write.mode("overwrite").parquet(to_posix(dest))
                    recovered_frames.append(spark.read.parquet(to_posix(dest)))
                    replaced.add((svc, path.name))
                    e["recovery_result"] = "RECOVERED_TO_BRONZE"
                else:   # control sintetico: salida aislada, NUNCA en BRONZE de taxis
                    dest = byron / "synthetic_canonical" / path.stem
                    out.write.mode("overwrite").parquet(to_posix(dest))
                    e["recovery_result"] = "RECOVERED_ISOLATED_SYNTHETIC"
                    e["canonical_output"] = to_posix(dest)
                e["reason"] = (e.get("reason") or "") + f" | esquema: {summ['category']}"
        except Exception as exc:  # noqa: BLE001 - continuidad: el siguiente archivo se procesa igual
            e = dict(process_id=process_id, file_name=path.name, file_path=to_posix(path), service_type=svc,
                     source_system=source, is_synthetic_control=synthetic, classification=PARTIALLY_RECOVERABLE,
                     reason="Fallo durante la recuperacion o la integracion", exception=str(exc)[:2000],
                     processed_at=utc_now().isoformat(), failure_stage="INTEGRATION",
                     recommended_action=ACTIONS[PARTIALLY_RECOVERABLE], recovery_result="NOT_RECOVERED",
                     rows_recovered=0)
        evidence_dir = (qdir / "evidence") if e["classification"] in QUARANTINE_CLASSES else (byron / "recovery_evidence")
        e["evidence_file"] = to_posix(evidence_dir / f"{_key(path)}__{path.name}.json")
        save_json(e["evidence_file"], e)
        reports.append(e)
        log(f"  {e['classification']:<36} {e['recovery_result']:<32} filas={e.get('rows_recovered')!s:>6} {path.name}")

    # (c) BRONZE consolidado: BRONZE de la Fase 2 (+ archivos TLC recuperados en esta fase)
    for svc, name in replaced:
        base = base.filter(~((F.col("service_type") == svc) & (F.col("source_file") == name)))
    cat_map = F.create_map(*[F.lit(x) for kv in SANTI_CATEGORY_MAP.items() for x in kv])
    base = base.withColumn("recovery_category", F.coalesce(cat_map[F.col("recovery_category")], F.col("recovery_category")))
    result = reduce(lambda a, b: a.unionByName(b), recovered_frames, base)
    dest = bronze / "consolidated" / process_id
    from src.output_control import write_partitioned
    files_written = write_partitioned(result, dest, ["service_type", "year", "month"], cfg)

    # (d) Registros: recuperacion completa y cuarentena tecnica
    write_register(reports, byron / "recovery_register")
    quarantined = [e for e in reports if e["classification"] in QUARANTINE_CLASSES]
    write_register(quarantined, qdir / "quarantine_register")
    summary = dict(process_id=process_id, generated_at=utc_now().isoformat(), files_evaluated=len(reports),
                   by_classification=dict(Counter(e["classification"] for e in reports)),
                   by_result=dict(Counter(e["recovery_result"] for e in reports)),
                   quarantined_files=len(quarantined),
                   synthetic_controls=sum(1 for e in reports if e.get("is_synthetic_control")),
                   taxi_files_recovered_in_phase3=len(replaced), consolidated_output=to_posix(dest),
                   consolidated_files_written=files_written,
                   categories_represented={c: any(e["classification"] == c for e in reports) for c in CATEGORIES})
    save_json(byron / "recovery_summary.json", summary)
    save_json(byron / "recovery_details.json", reports)
    return dest
