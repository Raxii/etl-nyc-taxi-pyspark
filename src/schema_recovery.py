"""Fase 2 - Diagnostico de esquemas y reconstruccion bajo el esquema canonico (capa bronze).

1. Compara el esquema real de cada archivo legible contra su esquema esperado.
2. Detecta columnas faltantes, adicionales, renombradas (equivalentes) y con tipos incompatibles.
3. Homologa yellow, green y fhvhv al esquema canonico, completando columnas ausentes con NULL tipado
   y convirtiendo tipos con try_cast (un valor no convertible queda NULL, no rompe el proceso).
4. Escribe bronze/trips particionado por service_type/year/month (idempotente).
5. Entrega a la Fase 3 la lista de archivos no legibles con su categoria preliminar.
"""
import contextlib
import io
import json
import math
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import (IntegerType, LongType, StringType, StructField, StructType,
                               TimestampType, DataType)

from src.utils import load_json, to_posix, utc_now, write_small_table

NUMERIC_RANK = {"tinyint": 1, "smallint": 2, "int": 3, "bigint": 4, "float": 5, "double": 6}
TYPE_ALIASES = {"long": "bigint", "integer": "int", "short": "smallint", "byte": "tinyint",
                "timestamp_ntz": "timestamp"}

DIAG_SCHEMA = StructType([
    StructField("process_id", StringType()), StructField("service_type", StringType()),
    StructField("file_name", StringType()), StructField("schema_hash", StringType()),
    StructField("column_name", StringType()), StructField("expected_type", StringType()),
    StructField("actual_column", StringType()), StructField("actual_type", StringType()),
    StructField("diagnosis", StringType()), StructField("action", StringType()),
    StructField("diagnosed_at", TimestampType()),
])

FILE_STATUS_SCHEMA = StructType([
    StructField("process_id", StringType()), StructField("service_type", StringType()),
    StructField("file_name", StringType()), StructField("file_path", StringType()),
    StructField("schema_hash", StringType()), StructField("missing_columns", StringType()),
    StructField("extra_columns", StringType()), StructField("renamed_columns", StringType()),
    StructField("type_mismatch_columns", StringType()), StructField("recovery_category", StringType()),
    StructField("homologation_status", StringType()), StructField("rows_in", LongType()),
    StructField("rows_out", LongType()), StructField("cast_failures", StringType()),
    StructField("error_message", StringType()), StructField("processed_at", TimestampType()),
])

HANDOFF_SCHEMA = StructType([
    StructField("process_id", StringType()), StructField("source_system", StringType()),
    StructField("service_type", StringType()), StructField("file_name", StringType()),
    StructField("file_path", StringType()), StructField("read_status", StringType()),
    StructField("error_type", StringType()), StructField("error_stage", StringType()),
    StructField("error_message", StringType()), StructField("preliminary_category", StringType()),
    StructField("suggested_action", StringType()), StructField("handed_off_at", TimestampType()),
])

PRELIMINARY = {
    "EMPTY_FILE": ("NOT_RECOVERABLE_EMPTY_FILE", "Archivo de 0 bytes: solicitar reenvio a la fuente"),
    "READ_FAILED_NOT_PARQUET": ("NOT_RECOVERABLE_UNSUPPORTED_FORMAT", "No es Parquet (bytes PAR1 ausentes): verificar formato real"),
    "READ_FAILED_METADATA": ("NOT_RECOVERABLE_CORRUPT_METADATA", "Footer/metadatos ilegibles: intentar lectura con pyarrow o descartar con evidencia"),
    "READ_FAILED_DATA": ("PARTIALLY_RECOVERABLE", "Esquema legible pero paginas danadas: intentar recuperacion por row group o por columna"),
    "READ_OK_EMPTY": ("NOT_RECOVERABLE_EMPTY_FILE", "Parquet valido sin registros: no aporta datos"),
    "READ_OK": ("READABLE_TEST_FILE", "Archivo de prueba legible: evaluar si su contenido es util o se descarta"),
    "READ_OK_WARNING": ("READABLE_TEST_FILE", "Legible con advertencia de formato: revisar"),
}


def _norm_type(t):
    t = t.lower()
    return TYPE_ALIASES.get(t, t)


def _type_relation(expected, actual):
    """MATCH, COMPATIBLE (ensanchamiento sin perdida) o MISMATCH (requiere conversion explicita)."""
    e, a = _norm_type(expected), _norm_type(actual)
    if e == a:
        return "MATCH"
    if e in NUMERIC_RANK and a in NUMERIC_RANK:
        return "COMPATIBLE" if NUMERIC_RANK[a] <= NUMERIC_RANK[e] else "MISMATCH"
    return "MISMATCH"


def _find_column(actual_fields, name, aliases):
    """Busca una columna: primero nombre exacto, luego sin mayusculas y por alias documentado."""
    if name in actual_fields:
        return name, "EXACT"
    candidates = {name.lower()} | {a.lower() for a in aliases.get(name, [])}
    for col in actual_fields:
        if col.lower() in candidates:
            return col, "RENAMED"
    return None, None


def diagnose_file(inv_row, expected, aliases, process_id):
    actual = {f["name"]: f["type"] if isinstance(f["type"], str) else json.dumps(f["type"])
              for f in json.loads(inv_row["schema_json"])["fields"]}
    now = utc_now()
    rows, missing, renamed, mismatch, used = [], [], [], [], set()
    for col in expected["columns"]:
        name, etype = col["name"], col["type"]
        found, how = _find_column(actual, name, aliases)
        if not found:
            missing.append(name)
            rows.append((process_id, inv_row["service_type"], inv_row["file_name"], inv_row["schema_hash"], name,
                         etype, None, None, "MISSING", "Se agrega como NULL tipado en el esquema canonico", now))
            continue
        used.add(found)
        rel = _type_relation(etype, actual[found])
        if how == "RENAMED":
            renamed.append(f"{found}->{name}")
            diag, action = "RENAMED_EQUIVALENT", f"Se mapea {found} a {name}"
        elif rel == "MATCH":
            diag, action = "OK", "Sin accion"
        elif rel == "COMPATIBLE":
            diag, action = "TYPE_COMPATIBLE", f"Ensanchamiento {actual[found]} -> {etype} sin perdida"
        else:
            diag, action = "TYPE_MISMATCH", f"Conversion controlada try_cast {actual[found]} -> {etype}"
        if how == "RENAMED" and rel == "MISMATCH":
            diag = "RENAMED_AND_TYPE_MISMATCH"
        if rel == "MISMATCH":
            mismatch.append(f"{found}:{actual[found]}->{etype}")
        rows.append((process_id, inv_row["service_type"], inv_row["file_name"], inv_row["schema_hash"], name,
                     etype, found, actual[found], diag, action, now))
    extra = [c for c in actual if c not in used]
    for c in extra:
        rows.append((process_id, inv_row["service_type"], inv_row["file_name"], inv_row["schema_hash"], None, None,
                     c, actual[c], "EXTRA_UNDOCUMENTED", "Se conserva en raw; no forma parte del canonico", now))
    if missing:
        category = "RECUPERABLE_MISSING_COLUMNS"
    elif mismatch:
        category = "RECUPERABLE_TYPE_CASTING"
    elif renamed or extra:
        category = "RECUPERABLE_SCHEMA_MISMATCH"
    else:
        category = "SCHEMA_OK"
    summary = dict(missing=missing, extra=extra, renamed=renamed, mismatch=mismatch, category=category)
    return rows, summary


# ---------------------------------------------------------------- homologacion
def _timestamp_expr(colname, src_type):
    c = F.col(f"`{colname}`")
    t = _norm_type(src_type)
    if t == "timestamp":
        return c.cast("timestamp")
    if t in ("bigint", "int"):
        # INT64 sin anotacion: se detecta la unidad por magnitud (ns, us, ms o s)
        return (F.when(F.abs(c) >= 10**17, F.expr(f"timestamp_micros(`{colname}` div 1000)"))
                 .when(F.abs(c) >= 10**14, F.expr(f"timestamp_micros(`{colname}`)"))
                 .when(F.abs(c) >= 10**11, F.expr(f"timestamp_millis(`{colname}`)"))
                 .otherwise(F.expr(f"timestamp_seconds(`{colname}`)")))
    return F.expr(f"try_cast(`{colname}` as timestamp)")


def _cast_expr(colname, src_type, target):
    if target == "timestamp":
        return _timestamp_expr(colname, src_type)
    if target == "string":
        return F.col(f"`{colname}`").cast("string")
    return F.expr(f"try_cast(`{colname}` as {target})")


def build_canonical_df(df, service, canonical, lineage):
    """Proyecta un DataFrame de origen al esquema canonico. Devuelve (df_canonico, lista_de_controles)."""
    aliases = canonical["column_aliases"]
    actual_types = {f.name: f.dataType.simpleString() for f in df.schema.fields}
    exprs, checks = [], []
    for col in canonical["columns"]:
        name, target = col["name"], col["type"]
        if "lineage" in col:
            exprs.append(F.lit(lineage[col["lineage"]]).cast(target).alias(name))
            continue
        spec = col.get(service)
        if spec is None:
            exprs.append(F.lit(None).cast(target).alias(name))
        elif "lit" in spec:
            exprs.append(F.lit(spec["lit"]).cast(target).alias(name))
        elif "col" in spec:
            found, _ = _find_column(actual_types, spec["col"], aliases)
            if found is None:
                exprs.append(F.lit(None).cast(target).alias(name))
            else:
                exprs.append(_cast_expr(found, actual_types[found], target).alias(name))
                checks.append((name, F.col(f"`{found}`")))
        elif "expr" in spec:
            required = spec.get("required_cols", [])
            if all(_find_column(actual_types, r, aliases)[0] for r in required):
                exprs.append(F.expr(f"try_cast(({spec['expr']}) as {target})").alias(name))
            else:
                exprs.append(F.lit(None).cast(target).alias(name))
    return df.select(*exprs), checks


def homologate_and_write(spark, cfg, inventory, canonical, process_id, run_ts, log):
    services = set(cfg["sources"]["services"])
    bronze_path = Path(cfg["resolved"]["bronze"]) / "trips"
    meta = Path(cfg["resolved"]["metadata"])
    expected = {s: load_json(meta / f"expected_schema_{s}.json") for s in services}
    aliases = canonical["column_aliases"]

    diag_rows, file_rows, handoff = [], [], []
    groups = defaultdict(list)
    for inv in inventory:
        now = utc_now()
        is_service = inv["service_type"] in services
        readable = inv["read_status"] in ("READ_OK", "READ_OK_WARNING")
        if is_service and readable:
            rows, summ = diagnose_file(inv, expected[inv["service_type"]], aliases, process_id)
            diag_rows.extend(rows)
            groups[(inv["service_type"], inv["partition_year"], inv["partition_month"])].append((inv, summ))
        else:
            cat, action = PRELIMINARY.get(inv["read_status"], ("UNCLASSIFIED", "Revisar manualmente"))
            handoff.append((process_id, inv["source_system"], inv["service_type"], inv["file_name"], inv["file_path"],
                            inv["read_status"], inv["error_type"], inv["error_stage"], inv["error_message"],
                            cat, action, now))
    log.step("diagnostico_esquemas", "OK", len(diag_rows),
             f"archivos_diagnosticados={sum(len(v) for v in groups.values())}")

    for (svc, year, month), members in sorted(groups.items(), key=lambda kv: (kv[0][0], kv[0][1] or 0, kv[0][2] or 0)):
        parts, meta_rows = [], []
        try:
            for inv, summ in members:
                src = spark.read.parquet(inv["file_path"])
                lineage = dict(partition_year=year, partition_month=month, source_file=inv["file_name"],
                               ingestion_timestamp=run_ts, quality_status="PENDING_VALIDATION",
                               process_id=process_id, schema_hash=inv["schema_hash"],
                               recovery_category=summ["category"])
                out, checks = build_canonical_df(src, svc, canonical, lineage)
                stats = _loss_stats(src, svc, canonical, checks)  # filas + valores perdidos por conversion
                parts.append(out)
                meta_rows.append((inv, summ, stats))
            df = parts[0]
            for p in parts[1:]:
                df = df.unionByName(p)
            total_rows = sum(m[2]["rows"] for m in meta_rows)
            size_mb = sum(m[0]["file_size_mb"] for m in meta_rows)
            n_files = max(1, math.ceil(size_mb / 128))  # control de archivos de salida: ~128 MB por archivo
            (df.coalesce(n_files)
               .sortWithinPartitions("pickup_datetime")   # mejora estadisticas min/max para predicate pushdown
               .write.mode("overwrite")
               .option("partitionOverwriteMode", "dynamic")
               .partitionBy(*canonical["partition_columns"])
               .parquet(to_posix(bronze_path)))
            status, err = "HOMOLOGATED", None
            log.step(f"bronze_{svc}_{year}-{month:02d}", "OK", total_rows, f"archivos_salida<={n_files}")
        except Exception as exc:  # noqa: BLE001
            status, err = "HOMOLOGATION_FAILED", str(exc).split("\n")[0][:1000]
            log.step(f"bronze_{svc}_{year}-{month}", "ERROR", detail=err)
        now = utc_now()
        for inv, summ in members:
            st = next((m[2] for m in meta_rows if m[0] is inv), {"rows": None, "fails": {}})
            file_rows.append((process_id, svc, inv["file_name"], inv["file_path"], inv["schema_hash"],
                              ",".join(summ["missing"]), ",".join(summ["extra"]), ",".join(summ["renamed"]),
                              ",".join(summ["mismatch"]), summ["category"], status, inv["record_count"],
                              st["rows"] if status == "HOMOLOGATED" else 0, json.dumps(st["fails"]), err, now))
            if status != "HOMOLOGATED":
                handoff.append((process_id, inv["source_system"], svc, inv["file_name"], inv["file_path"],
                                inv["read_status"], "HomologationError", "BRONZE_WRITE", err,
                                "PARTIALLY_RECOVERABLE", "Fallo al decodificar durante la homologacion: revisar en Fase 3", now))

    audit = Path(cfg["resolved"]["audit"])
    write_small_table(spark, diag_rows, DIAG_SCHEMA, audit / "schema_diagnosis", partition_by=["process_id"])
    write_small_table(spark, file_rows, FILE_STATUS_SCHEMA, audit / "schema_file_status", partition_by=["process_id"])
    write_small_table(spark, handoff, HANDOFF_SCHEMA, audit / "handoff_fase3_archivos_pendientes",
                      partition_by=["process_id"])
    write_small_table(spark, handoff, HANDOFF_SCHEMA, audit / "handoff_fase3_archivos_pendientes_latest")
    log.step("entrega_fase3", "OK", len(handoff), "archivos no homologados entregados a Fase 3 con categoria preliminar")
    return diag_rows, file_rows, handoff


def _loss_stats(src, svc, canonical, checks):
    """Una sola pasada sobre el archivo: filas totales y valores no nulos que quedaron NULL al convertir."""
    names = [n for n, _ in checks]
    # Valor origen y valor convertido en el mismo select: se comparan sin join
    proj = src.select(*[c.alias(f"s__{n}") for n, c in checks],
                      *[_rebuild(src, svc, canonical, n).alias(f"o__{n}") for n in names])
    aggs = [F.count(F.lit(1)).alias("rows")] + [
        F.sum(F.when(F.col(f"s__{n}").isNotNull() & F.col(f"o__{n}").isNull(), 1).otherwise(0)).alias(n)
        for n in names]
    r = proj.agg(*aggs).collect()[0].asDict()
    return {"rows": r.pop("rows"), "fails": {k: int(v or 0) for k, v in r.items() if v}}


def _rebuild(src, svc, canonical, name):
    """Devuelve la expresion de conversion de una columna canonica concreta."""
    actual_types = {f.name: f.dataType.simpleString() for f in src.schema.fields}
    col = next(c for c in canonical["columns"] if c["name"] == name)
    spec = col[svc]
    found, _ = _find_column(actual_types, spec["col"], canonical["column_aliases"])
    return _cast_expr(found, actual_types[found], col["type"])


def schema_variants(spark, cfg, inventory, process_id):
    """Resumen de variantes de esquema por servicio (archivos que comparten el mismo schema_hash)."""
    var = defaultdict(list)
    for inv in inventory:
        if inv["schema_hash"]:
            var[(inv["service_type"], inv["schema_hash"], inv["column_count"])].append(inv["file_name"])
    rows = [(process_id, s, h, c, len(v), ", ".join(sorted(v))) for (s, h, c), v in sorted(var.items())]
    schema = StructType([StructField("process_id", StringType()), StructField("service_type", StringType()),
                         StructField("schema_hash", StringType()), StructField("column_count", IntegerType()),
                         StructField("file_count", IntegerType()), StructField("files", StringType())])
    write_small_table(spark, rows, schema, Path(cfg["resolved"]["audit"]) / "schema_variants", partition_by=["process_id"])
    return rows


def write_homologation_matrix(spark, cfg, canonical, process_id):
    """Matriz de homologacion (concepto canonico vs columna en yellow/green/fhvhv) como tabla de auditoria."""
    def show(spec):
        if spec is None:
            return "NULL (no existe en el servicio)"
        return spec.get("col") or spec.get("expr") or f"'{spec.get('lit')}'"
    rows = []
    for c in canonical["columns"]:
        if "lineage" in c:
            rows.append((process_id, c["name"], c["type"], "linaje", "linaje", "linaje", c.get("note", c["lineage"])))
        else:
            rows.append((process_id, c["name"], c["type"], show(c.get("yellow")), show(c.get("green")),
                         show(c.get("fhvhv")), c.get("note", "")))
    schema = StructType([StructField("process_id", StringType()), StructField("canonical_column", StringType()),
                         StructField("canonical_type", StringType()), StructField("yellow_source", StringType()),
                         StructField("green_source", StringType()), StructField("fhvhv_source", StringType()),
                         StructField("note", StringType())])
    write_small_table(spark, rows, schema, Path(cfg["resolved"]["audit"]) / "homologation_matrix")
    return rows


def explain_to_file(df, path, mode="formatted"):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode=mode)
    Path(path).write_text(buf.getvalue(), encoding="utf-8")
    return buf.getvalue()
