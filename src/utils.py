"""Utilidades comunes del pipeline: configuracion, sesion Spark, process_id, logs y hash de esquema."""
import hashlib
import json
import logging
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).resolve().parent.parent
# En Databricks (notebooks o jobs) el runtime define esta variable; ahi la sesion Spark ya existe y es serverless
IN_DATABRICKS = "DATABRICKS_RUNTIME_VERSION" in os.environ
_LOGS_DB = None  # carpeta de logs de este proceso en Databricks (una sola por proceso)


def load_config(config_path=None):
    """Carga el YAML de configuracion y resuelve las rutas absolutas de cada capa."""
    config_path = Path(config_path) if config_path else PROJECT_ROOT / "config" / "etl_config_databricks.yaml"
    with open(config_path, encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)
    p = cfg["paths"]
    base = PROJECT_ROOT / p["base_dir"]
    cfg["resolved"] = {
        "root": str(PROJECT_ROOT),
        "base": str(base),
        **{layer: str(base / p[layer]) for layer in ("raw", "bronze", "silver", "gold", "quarantine", "audit")},
        "bad_parquet": str(base / p["raw"] / cfg["sources"]["bad_parquet_dir"]),
        "metadata": str(PROJECT_ROOT / p["metadata"]),
        "logs": str(PROJECT_ROOT / p["logs"]),
    }
    if IN_DATABRICKS and Path(p["logs"]).is_absolute():
        # En un Job las tareas comparten /tmp pero corren con usuarios distintos: carpeta propia por proceso
        global _LOGS_DB
        if _LOGS_DB is None:
            import tempfile
            _LOGS_DB = tempfile.mkdtemp(prefix=Path(p["logs"]).name + "_")
        cfg["resolved"]["logs"] = _LOGS_DB
    for key in ("raw", "bronze", "silver", "gold", "quarantine", "audit", "logs"):
        Path(cfg["resolved"][key]).mkdir(parents=True, exist_ok=True)
    return cfg


def load_json(path):
    with open(path, encoding="utf-8") as fh:
        return json.load(fh)


def utc_now():
    """Fecha-hora UTC sin zona (compatible con TimestampType de Spark)."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def new_process_id():
    """Identificador unico por ejecucion: fecha-hora UTC + 8 caracteres aleatorios."""
    return utc_now().strftime("%Y%m%d_%H%M%S") + "_" + uuid.uuid4().hex[:8]


def get_logger(process_id, logs_dir, name="etl"):
    """Logger que escribe en consola y en logs/etl_<process_id>.log."""
    logger = logging.getLogger(f"{name}_{process_id}")
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
    fh = logging.FileHandler(Path(logs_dir) / f"etl_{process_id}.log", encoding="utf-8")
    fh.setFormatter(fmt)
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    logger.addHandler(fh)
    logger.addHandler(sh)
    logger.propagate = False
    return logger


def get_spark(cfg):
    """Crea la SparkSession con las opciones de optimizacion justificadas en la documentacion."""
    from pyspark.sql import SparkSession

    s = cfg["spark"]
    if IN_DATABRICKS:
        # Computo serverless: la sesion la administra Databricks. Solo se ajustan las opciones permitidas;
        # la sobrescritura por particion y el limite de filas por archivo se indican en cada escritura.
        spark = SparkSession.builder.getOrCreate()
        for key, value in (("spark.sql.shuffle.partitions", s["shuffle_partitions"]),
                           ("spark.sql.session.timeZone", s.get("session_timezone", "UTC")),
                           ("spark.sql.adaptive.enabled", "true")):
            try:
                spark.conf.set(key, str(value))
            except Exception:  # noqa: BLE001 - opcion no disponible en serverless
                pass
        return spark
    # Fuera de Databricks (solo pruebas): sesion local con las mismas opciones de lectura y escritura
    builder = (
        SparkSession.builder.appName(s["app_name"])
        .master(s["master"])
        .config("spark.driver.memory", s["driver_memory"])
        .config("spark.sql.shuffle.partitions", s["shuffle_partitions"])
        # Sobrescritura dinamica: al re-ejecutar solo se reemplazan las particiones procesadas (idempotencia)
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        # Los archivos corruptos NO se ignoran en silencio: deben lanzar excepcion para registrarla
        .config("spark.sql.files.ignoreCorruptFiles", "false")
        .config("spark.sql.files.ignoreMissingFiles", "false")
        # Filtros y columnas se empujan al lector Parquet
        .config("spark.sql.parquet.filterPushdown", "true")
        .config("spark.sql.parquet.mergeSchema", "false")
        # Las fechas de TLC son hora local de Nueva York sin zona; UTC evita desplazamientos al convertir
        .config("spark.sql.session.timeZone", s.get("session_timezone", "UTC"))
        # Timestamps INT64 en nanosegundos se leen como long en vez de fallar (se convierten despues)
        .config("spark.sql.legacy.parquet.nanosAsLong", "true")
        .config("spark.sql.files.maxRecordsPerFile", s["max_records_per_file"])
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.ui.showConsoleProgress", "false")
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("FATAL")  # las excepciones se capturan y registran en audit/
    return spark


def stop_spark(spark):
    """Detiene Spark fuera de Databricks. En Databricks la sesion es del notebook y no se detiene."""
    if not IN_DATABRICKS:
        spark.stop()


def schema_hash(spark_schema):
    """Hash SHA-256 (16 caracteres) de la secuencia nombre:tipo; identifica variantes de esquema."""
    sig = "|".join(f"{f.name}:{f.dataType.simpleString()}" for f in spark_schema.fields)
    return hashlib.sha256(sig.encode("utf-8")).hexdigest()[:16]


def to_posix(path):
    return str(path).replace("\\", "/")


class ProcessLog:
    """Bitacora de pasos de una ejecucion; se guarda en audit/process_log particionada por process_id."""

    def __init__(self, process_id, phase, logger):
        self.process_id, self.phase, self.logger, self.rows = process_id, phase, logger, []

    def step(self, name, status, records=None, detail=""):
        self.rows.append((self.process_id, self.phase, name, status,
                          int(records) if records is not None else None, str(detail)[:2000], utc_now()))
        self.logger.info(f"[{self.phase}] {name} -> {status}" + (f" ({records} registros)" if records is not None else "")
                         + (f" | {detail}" if detail else ""))

    def save(self, spark, audit_dir):
        from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType
        schema = StructType([StructField("process_id", StringType()), StructField("phase", StringType()),
                             StructField("step", StringType()), StructField("status", StringType()),
                             StructField("records", LongType()), StructField("detail", StringType()),
                             StructField("logged_at", TimestampType())])
        if self.rows:
            write_small_table(spark, self.rows, schema, Path(audit_dir) / "process_log",
                              partition_by=["process_id", "phase"])


def write_small_table(spark, rows, schema, path, mode="overwrite", partition_by=None):
    """Escribe tablas de auditoria pequenas en un solo archivo Parquet por particion."""
    df = spark.createDataFrame(rows, schema)
    writer = df.coalesce(1).write.mode(mode)
    if partition_by:
        # solo se reemplazan las particiones escritas (el resto de process_id se conserva)
        writer = writer.option("partitionOverwriteMode", "dynamic").partitionBy(*partition_by)
    writer.parquet(to_posix(path))
    return df
