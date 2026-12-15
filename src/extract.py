"""Fase 1 - Extraccion: descubrimiento de archivos, lectura individual con Spark, metadatos tecnicos
e inventario audit_file_inventory. Un archivo danado nunca detiene el proceso: su excepcion se registra."""
import csv
import re
from datetime import datetime
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType, TimestampType, BooleanType)

from src.utils import schema_hash, to_posix, utc_now, write_small_table

PARTITION_RE = re.compile(r"year=(\d{4}).month=(\d{1,2})")
SERVICE_RE = re.compile(r"^(yellow|green|fhvhv)_tripdata_(\d{4})-(\d{2})\.parquet$")

INVENTORY_SCHEMA = StructType([
    StructField("process_id", StringType()),
    StructField("source_system", StringType()),
    StructField("service_type", StringType()),
    StructField("file_name", StringType()),
    StructField("file_path", StringType()),
    StructField("file_size_mb", DoubleType()),
    StructField("partition_year", IntegerType()),
    StructField("partition_month", IntegerType()),
    StructField("read_status", StringType()),
    StructField("record_count", LongType()),
    StructField("column_count", IntegerType()),
    StructField("schema_hash", StringType()),
    StructField("error_message", StringType()),
    StructField("processed_at", TimestampType()),
    # Campos adicionales de trazabilidad (enriquecen el inventario minimo del caso)
    StructField("error_type", StringType()),
    StructField("error_stage", StringType()),
    StructField("magic_bytes_ok", BooleanType()),
    StructField("full_scan_done", BooleanType()),
    StructField("schema_json", StringType()),
])

FOLDER_CHECK_SCHEMA = StructType([
    StructField("process_id", StringType()), StructField("service_type", StringType()),
    StructField("folder_path", StringType()), StructField("status", StringType()),
    StructField("files_in_folder", IntegerType()), StructField("record_count", LongType()),
    StructField("partitions_found", StringType()), StructField("error_message", StringType()),
    StructField("checked_at", TimestampType()),
])


def discover_files(cfg):
    """Recorre la capa raw y devuelve metadatos basicos de cada archivo .parquet encontrado."""
    raw = Path(cfg["resolved"]["raw"])
    bad_root = Path(cfg["resolved"]["bad_parquet"])
    services = set(cfg["sources"]["services"])
    files = []
    for path in sorted(raw.rglob("*.parquet")):
        rel = path.relative_to(raw)
        is_bad = bad_root in path.parents
        service = rel.parts[0] if rel.parts[0] in services else "unknown"
        m = PARTITION_RE.search(to_posix(rel))
        year, month = (int(m.group(1)), int(m.group(2))) if m else (None, None)
        name_match = SERVICE_RE.match(path.name)
        if name_match and year is None:  # archivo de servicio sin carpeta de particion: se infiere del nombre
            year, month = int(name_match.group(2)), int(name_match.group(3))
        files.append({
            "path": path, "file_name": path.name, "file_path": to_posix(path),
            "size_bytes": path.stat().st_size,
            "service_type": "bad_parquet" if is_bad else service,
            "source_system": "apache_parquet_testing" if is_bad else "nyc_tlc",
            "partition_year": year, "partition_month": month,
        })
    return files


def _magic_ok(path):
    """Verificacion fisica: un Parquet valido empieza y termina con los bytes 'PAR1'."""
    try:
        size = path.stat().st_size
        if size < 12:
            return False
        with open(path, "rb") as fh:
            head = fh.read(4)
            fh.seek(-4, 2)
            tail = fh.read(4)
        return head == b"PAR1" and tail == b"PAR1"
    except OSError:
        return False


def _short_error(exc):
    """Resume la excepcion: causa raiz de la JVM (ultima linea 'Caused by') + primera linea del error."""
    msg = str(exc).strip().replace("\r", " ")
    lines = [ln.strip() for ln in msg.split("\n") if ln.strip()]
    causes = [ln.replace("Caused by: ", "") for ln in lines if ln.startswith("Caused by")]
    first = lines[0] if lines else type(exc).__name__
    if first.startswith("An error occurred while calling") and len(lines) > 1:
        first = lines[1]  # la primera linea de py4j no aporta; la siguiente trae la excepcion real
    root = causes[-1] if causes else first
    text = root if root == first else f"{root} || {first}"
    etype = root.split(":")[0].split(".")[-1] if ":" in root else type(exc).__name__
    return etype[:120], text[:1000]


def inspect_file(spark, f, process_id, deep_scan_max_mb):
    """Lee un archivo de forma individual y devuelve su fila de inventario. Nunca lanza excepcion."""
    size_mb = round(f["size_bytes"] / (1024 * 1024), 3)
    row = dict(process_id=process_id, source_system=f["source_system"], service_type=f["service_type"],
               file_name=f["file_name"], file_path=f["file_path"], file_size_mb=size_mb,
               partition_year=f["partition_year"], partition_month=f["partition_month"],
               read_status=None, record_count=None, column_count=None, schema_hash=None,
               error_message=None, processed_at=utc_now(), error_type=None, error_stage=None,
               magic_bytes_ok=_magic_ok(f["path"]), full_scan_done=False, schema_json=None)

    if f["size_bytes"] == 0:
        row.update(read_status="EMPTY_FILE", error_type="EmptyFile", error_stage="FILE_CHECK",
                   error_message="El archivo tiene 0 bytes; no contiene footer ni datos Parquet")
        return row

    stage = "READ_METADATA"
    try:
        df = spark.read.parquet(f["file_path"])          # lee solo el footer (esquema)
        row.update(column_count=len(df.columns), schema_hash=schema_hash(df.schema),
                   schema_json=df.schema.json())
        stage = "COUNT_RECORDS"
        row["record_count"] = df.count()                  # usa estadisticas de row groups
        if size_mb <= deep_scan_max_mb:
            stage = "FULL_SCAN"
            df.write.format("noop").mode("overwrite").save()  # decodifica todas las paginas sin escribir nada
            row["full_scan_done"] = True
        row["read_status"] = "READ_OK_EMPTY" if row["record_count"] == 0 else "READ_OK"
        if not row["magic_bytes_ok"]:
            row["read_status"] = "READ_OK_WARNING"
            row["error_message"] = "Lectura exitosa pero los bytes magicos PAR1 no coinciden"
    except Exception as exc:  # noqa: BLE001 - se captura todo para no detener el pipeline
        etype, emsg = _short_error(exc)
        status = {"READ_METADATA": "READ_FAILED_METADATA", "COUNT_RECORDS": "READ_FAILED_METADATA",
                  "FULL_SCAN": "READ_FAILED_DATA"}[stage]
        if not row["magic_bytes_ok"]:
            status = "READ_FAILED_NOT_PARQUET"
        row.update(read_status=status, error_type=etype, error_stage=stage, error_message=emsg)
    return row


def check_folder_reads(spark, cfg, process_id, log):
    """Actividad 4: lectura de carpetas particionadas completas por servicio (descubrimiento de particiones)."""
    raw = Path(cfg["resolved"]["raw"])
    rows = []
    for svc in cfg["sources"]["services"]:
        folder = raw / svc
        n_files = len(list(folder.rglob("*.parquet"))) if folder.exists() else 0
        base = dict(process_id=process_id, service_type=svc, folder_path=to_posix(folder),
                    files_in_folder=n_files, checked_at=utc_now())
        if n_files == 0:
            rows.append({**base, "status": "NO_FILES", "record_count": 0, "partitions_found": "",
                         "error_message": "Carpeta sin archivos"})
            continue
        try:
            df = spark.read.option("basePath", to_posix(folder)).parquet(to_posix(folder))
            parts = (df.groupBy("year", "month").count().orderBy("year", "month").collect())
            total = sum(r["count"] for r in parts)
            df.write.format("noop").mode("overwrite").save()  # fuerza decodificar todas las columnas
            rows.append({**base, "status": "FOLDER_READ_OK", "record_count": total,
                         "partitions_found": ", ".join(f"{r['year']}-{int(r['month']):02d}:{r['count']}" for r in parts),
                         "error_message": None})
            log.step(f"lectura_carpeta_{svc}", "OK", total)
        except Exception as exc:  # noqa: BLE001
            etype, emsg = _short_error(exc)
            rows.append({**base, "status": "FOLDER_READ_FAILED", "record_count": None, "partitions_found": "",
                         "error_message": f"{etype}: {emsg}"})
            log.step(f"lectura_carpeta_{svc}", "FALLO_ESPERADO",
                     detail="Esquemas heterogeneos entre archivos; se justifica la lectura individual + homologacion")
    return rows


def run_extraction(spark, cfg, process_id, log):
    files = discover_files(cfg)
    log.step("descubrimiento_archivos", "OK", len(files))
    deep = float(cfg["extraction"]["deep_scan_max_mb"])
    inventory = []
    for f in files:
        row = inspect_file(spark, f, process_id, deep)
        inventory.append(row)
        log.logger.info(f"  {row['read_status']:<24} {f['service_type']:<12} {f['file_name']}"
                        + (f" -> {row['error_message'][:120]}" if row["error_message"] else ""))
    audit = Path(cfg["resolved"]["audit"])
    tuples = [tuple(r[c.name] for c in INVENTORY_SCHEMA.fields) for r in inventory]
    # Historico por ejecucion (sobrescritura dinamica: re-ejecutar el mismo process_id no duplica)
    write_small_table(spark, tuples, INVENTORY_SCHEMA, audit / "audit_file_inventory", partition_by=["process_id"])
    # Foto vigente: siempre refleja la ultima ejecucion (la carga a BD de la Fase 7 parte de aqui)
    write_small_table(spark, tuples, INVENTORY_SCHEMA, audit / "audit_file_inventory_latest")
    _write_csv(inventory, audit / "audit_file_inventory_latest.csv",
               [c.name for c in INVENTORY_SCHEMA.fields if c.name != "schema_json"])
    ok = sum(1 for r in inventory if r["read_status"].startswith("READ_OK"))
    log.step("inventario_archivos", "OK", len(inventory), f"legibles={ok}, con_error={len(inventory)-ok}")

    if cfg["extraction"].get("try_folder_read", True):
        folder_rows = check_folder_reads(spark, cfg, process_id, log)
        write_small_table(spark, [tuple(r[c.name] for c in FOLDER_CHECK_SCHEMA.fields) for r in folder_rows],
                          FOLDER_CHECK_SCHEMA, audit / "folder_read_check", partition_by=["process_id"])
    return inventory


def _write_csv(rows, path, columns):
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=columns, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k) for k in columns})
