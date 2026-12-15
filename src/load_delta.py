"""Fase 7: carga a tablas Delta de Databricks (Unity Catalog), idempotente.

Destino definido en config/etl_config_databricks.yaml (seccion database). Las seis tablas
obligatorias y la bitacora etl_run_log quedan en <catalog>.<schema> (por defecto workspace.nyc_taxi).

Idempotencia: cada tabla se reemplaza completa (overwrite atomico de Delta: una transaccion nueva, sin
estados intermedios visibles). Delta no tiene claves primarias obligatorias, asi que la unicidad de trip_id
se comprueba explicitamente despues de cargar gold_trips_clean; si hubiera repetidos la carga falla.
"""
from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

LOAD_ORDER = ["gold_trips_clean", "gold_daily_revenue", "gold_location_performance",
              "quality_rejected_records", "quality_metrics_summary", "audit_file_inventory"]

RUN_LOG_DDL = """CREATE TABLE IF NOT EXISTS {t} (
    run_id STRING, process_id STRING, started_at TIMESTAMP, finished_at TIMESTAMP, status STRING, details STRING
) USING DELTA"""


def target(cfg: dict) -> str:
    db = cfg["database"]
    name = f"{db.get('catalog', 'workspace')}.{db.get('schema', 'nyc_taxi')}"
    if not re.fullmatch(r"[A-Za-z0-9_]+\.[A-Za-z0-9_]+", name):
        raise ValueError(f"Catalogo/esquema no valido: {name!r}")
    return name


def _t(cfg: dict, table: str) -> str:
    return f"{target(cfg)}.{table}"


def create_schema(spark: SparkSession, cfg: dict, ddl_path: str | None = None) -> None:
    """El esquema ya existe en Unity Catalog; solo se asegura la bitacora de ejecuciones."""
    spark.sql(RUN_LOG_DDL.format(t=_t(cfg, "etl_run_log")))


def write_table(df: DataFrame, table: str, cfg: dict, **_) -> None:
    """Reemplazo completo de la tabla (overwrite + overwriteSchema). Repetir la carga no duplica filas."""
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .saveAsTable(_t(cfg, table)))


def write_trips(df: DataFrame, cfg: dict) -> None:
    """gold_trips_clean particionada por servicio y comprobacion de clave unica (equivale a una clave primaria)."""
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
       .partitionBy("service_type").saveAsTable(_t(cfg, "gold_trips_clean")))
    spark = df.sparkSession
    r = spark.sql(f"SELECT COUNT(*) AS n, COUNT(DISTINCT trip_id) AS u, COUNT(trip_id) AS nn "
                  f"FROM {_t(cfg, 'gold_trips_clean')}").first()
    if not (r["n"] == r["u"] == r["nn"]):
        raise RuntimeError(f"gold_trips_clean: trip_id no es clave unica (filas={r['n']}, distintos={r['u']}, "
                           f"no nulos={r['nn']})")
    # Equivalente al indice (service_type, pickup_datetime): agrupa fisicamente los datos por fecha
    spark.sql(f"OPTIMIZE {_t(cfg, 'gold_trips_clean')} ZORDER BY (pickup_datetime)")


def fingerprint(spark: SparkSession, cfg: dict) -> dict:
    """Filas y suma de control por tabla: se compara entre ejecuciones para demostrar idempotencia.

    Las sumas se hacen en DECIMAL: sumar 44 millones de valores double en paralelo depende del orden de las tareas
    y puede variar en el ultimo centavo aunque los datos sean identicos. Con DECIMAL la suma es exacta."""
    t = lambda name: _t(cfg, name)  # noqa: E731
    s = lambda col: f"COALESCE(SUM(CAST({col} AS DECIMAL(20,2))),0)"  # noqa: E731
    q = " UNION ALL ".join([
        f"SELECT 'gold_trips_clean' AS t, COUNT(*) AS n, {s('total_amount')} AS s FROM {t('gold_trips_clean')}",
        f"SELECT 'gold_daily_revenue', COUNT(*), {s('total_revenue')} FROM {t('gold_daily_revenue')}",
        f"SELECT 'gold_location_performance', COUNT(*), {s('total_revenue')} FROM {t('gold_location_performance')}",
        f"SELECT 'quality_rejected_records', COUNT(*), 0 FROM {t('quality_rejected_records')}",
        f"SELECT 'quality_metrics_summary', COUNT(*), {s('total_records')} FROM {t('quality_metrics_summary')}",
        f"SELECT 'audit_file_inventory', COUNT(*), {s('record_count')} FROM {t('audit_file_inventory')}",
    ])
    return {r["t"]: {"rows": int(r["n"]), "checksum": round(float(r["s"]), 2)} for r in spark.sql(q).collect()}


def previous_fingerprint(spark: SparkSession, cfg: dict, process_id: str) -> dict | None:
    """Huella de la ultima carga correcta del MISMO process_id."""
    if not spark.catalog.tableExists(_t(cfg, "etl_run_log")):
        return None
    pid = process_id.replace("'", "''")
    rows = spark.sql(f"SELECT details FROM {_t(cfg, 'etl_run_log')} WHERE status = 'SUCCESS' "
                     f"AND process_id = '{pid}' ORDER BY finished_at DESC LIMIT 1").collect()
    return json.loads(rows[0]["details"]).get("fingerprint") if rows else None


def log_run(spark: SparkSession, cfg: dict, run_id: str, process_id: str, status: str, details: dict) -> None:
    create_schema(spark, cfg)
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    src = spark.createDataFrame([(run_id, process_id, now, now, status, json.dumps(details, default=str))],
                                "run_id STRING, process_id STRING, started_at TIMESTAMP, finished_at TIMESTAMP, "
                                "status STRING, details STRING")
    src.createOrReplaceTempView("_etl_run_log_new")
    spark.sql(f"""MERGE INTO {_t(cfg, 'etl_run_log')} t USING _etl_run_log_new s ON t.run_id = s.run_id
                  WHEN MATCHED THEN UPDATE SET t.status = s.status, t.details = s.details, t.finished_at = s.finished_at
                  WHEN NOT MATCHED THEN INSERT *""")


def _statements(text: str) -> list[str]:
    return [re.sub(r"--.*", "", s).strip() for s in text.split(";") if re.sub(r"--.*", "", s).strip()]


def run_validation_queries(spark: SparkSession, cfg: dict, sql_path: str) -> str:
    """Ejecuta las consultas obligatorias de sql/validation_queries.sql sobre las tablas Delta."""
    spark.sql(f"USE {target(cfg)}")
    out = []
    for q in _statements(Path(sql_path).read_text(encoding="utf-8")):
        table = spark.sql(q).limit(25).toPandas().to_string(index=False)
        out.append(q + "\n" + table + "\n")
    text = "\n".join(out)
    print(text)
    return text
