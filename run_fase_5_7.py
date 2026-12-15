"""Fases 5-7: validacion de calidad, capa GOLD y carga en tablas Delta de Unity Catalog.

Lee la salida de las Fases 1-4 (lakehouse/bronze/transformed/<process_id>) y escribe todo con ese MISMO process_id:
    lakehouse/silver/<pid>/                    viajes validos (SILVER)
    lakehouse/quarantine/rejected/<pid>/       quality_rejected_records
    lakehouse/audit/quality/<pid>/             quality_metrics_summary, rejected_daily, quality_summary.json
    lakehouse/gold/<pid>/<tabla>/              gold_trips_clean, gold_daily_revenue, gold_location_performance
    workspace.nyc_taxi                         las seis tablas Delta obligatorias (+ etl_run_log)

Se ejecuta desde Databricks (notebook 00_ejecutar_pipeline o el Job), que llama a main() con:
    --pasos calidad | gold | carga,verificacion
Repetir la ejecucion con el mismo process_id reemplaza las salidas y no duplica registros.
"""
import argparse
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

from pyspark.sql import functions as F  # noqa: E402

from src import gold_aggregations as gold  # noqa: E402
from src import load_delta as pg  # noqa: E402
from src import quality_rules as qr  # noqa: E402
from src.output_control import write_partitioned  # noqa: E402
from src.utils import (ProcessLog, get_logger, get_spark, load_config, load_json,  # noqa: E402
                       new_process_id, stop_spark, to_posix)

PASOS = ["calidad", "gold", "carga", "verificacion"]
INVENTORY_COLUMNS = ["process_id", "source_system", "service_type", "file_name", "file_path", "file_size_mb",
                     "partition_year", "partition_month", "read_status", "record_count", "column_count",
                     "schema_hash", "error_message", "processed_at"]


def _mem_gb(text):
    m = re.fullmatch(r"(\d+)([gmGM])", str(text))
    return int(m.group(1)) / (1 if m.group(2).lower() == "g" else 1024) if m else 8


def escribir(df, dest, partition_cols, cfg, liviano):
    """Escritura Parquet con control del numero de archivos. En modo liviano no hay shuffle de repartition."""
    if partition_cols and not liviano:
        return write_partitioned(df, dest, partition_cols, cfg, hash_col="trip_id")
    w = (df.write.mode("overwrite").option("partitionOverwriteMode", "static")
         .option("maxRecordsPerFile", int(cfg["spark"]["max_records_per_file"])))
    if partition_cols:
        w = w.partitionBy(*partition_cols)
    w.parquet(to_posix(dest))


def escribir_pequena(df, dest):
    df.coalesce(1).write.mode("overwrite").option("partitionOverwriteMode", "static").parquet(to_posix(dest))


def paso_calidad(spark, cfg, rules, pid, paths, liviano, log):
    df = spark.read.parquet(paths["bronze_in"])
    classified = qr.classify(df, rules)

    escribir(qr.build_silver(classified), paths["silver"], ["service_type", "year", "month"], cfg, liviano)
    log.step("silver", "OK", detail=paths["silver"])

    rejected = qr.build_rejected_records(classified, pid).unionByName(
        qr.build_duplicate_records(spark, paths["duplicates"], pid))
    escribir(rejected, paths["rejected"], ["service_type"], cfg, liviano)
    log.step("rechazados", "OK", detail=paths["rejected"])

    dups = qr.duplicates_by_period(spark, paths["duplicates"])
    escribir_pequena(qr.build_metrics(classified, dups, pid), f"{paths['quality']}/quality_metrics_summary")
    escribir_pequena(qr.build_rejected_daily(classified), f"{paths['quality']}/rejected_daily")
    log.step("metricas", "OK", detail=paths["quality"])
    escribir_pequena(qr.build_outliers(df, pid), f"{paths['quality']}/outliers_iqr")
    log.step("outliers_iqr", "OK", detail=f"{paths['quality']}/outliers_iqr")

    # Reconciliacion obligatoria: SILVER validos + rechazados = registros de entrada
    input_rows = df.count()
    silver_rows = spark.read.parquet(paths["silver"]).count()
    m = (spark.read.parquet(f"{paths['quality']}/quality_metrics_summary")
         .agg(F.sum("total_records").alias("total"), F.sum("valid_records").alias("valid"),
              F.sum("rejected_records").alias("rejected"), F.sum("duplicate_records").alias("dups"),
              F.sum("null_critical_records").alias("nulls"), F.sum("suspicious_records").alias("susp")).first())
    rejected_rows = int(m["rejected"]) - int(m["dups"])
    summary = {"process_id": pid, "input_rows": input_rows, "silver_rows": silver_rows,
               "rejected_rows": rejected_rows, "duplicates_removed_in_transformation": int(m["dups"]),
               "null_critical_records": int(m["nulls"]), "suspicious_records": int(m["susp"]),
               "reconciled": silver_rows + rejected_rows == input_rows,
               "quality_percentage": round(100.0 * int(m["valid"]) / int(m["total"]), 3)}
    Path(paths["quality"]).mkdir(parents=True, exist_ok=True)
    (Path(paths["quality"]) / "quality_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    log.step("reconciliacion", "OK" if summary["reconciled"] else "FALLO", input_rows, json.dumps(summary))
    if not summary["reconciled"]:
        raise RuntimeError(f"No reconcilia: silver {silver_rows} + rechazados {rejected_rows} != entrada {input_rows}")
    minimo = cfg["quality"]["min_quality_percentage"]
    if summary["quality_percentage"] < minimo:
        log.step("umbral_calidad", "ALERTA", detail=f"{summary['quality_percentage']}% < {minimo}%")
    return summary


def paso_gold(spark, cfg, pid, paths, liviano, log):
    silver = spark.read.parquet(paths["silver"])
    rejected_daily = spark.read.parquet(f"{paths['quality']}/rejected_daily")
    escribir(gold.build_gold_trips_clean(silver), f"{paths['gold']}/gold_trips_clean",
             ["service_type", "year", "month"], cfg, liviano)
    escribir_pequena(gold.build_gold_daily_revenue(silver, rejected_daily), f"{paths['gold']}/gold_daily_revenue")
    escribir_pequena(gold.build_gold_location_performance(silver), f"{paths['gold']}/gold_location_performance")
    log.step("gold", "OK", detail=paths["gold"])


def paso_carga(spark, cfg, pid, run_id, paths, log):
    pg.create_schema(spark, cfg)
    previo = pg.previous_fingerprint(spark, cfg, pid)
    inventory = (spark.read.parquet(f"{paths['audit']}/audit_file_inventory_latest").select(*INVENTORY_COLUMNS)
                 .withColumn("partition_year", F.col("partition_year").cast("int"))
                 .withColumn("partition_month", F.col("partition_month").cast("int")))
    sources = {
        "gold_trips_clean": spark.read.parquet(f"{paths['gold']}/gold_trips_clean"),
        "gold_daily_revenue": spark.read.parquet(f"{paths['gold']}/gold_daily_revenue"),
        "gold_location_performance": spark.read.parquet(f"{paths['gold']}/gold_location_performance"),
        "quality_rejected_records": spark.read.parquet(paths["rejected"]),
        "quality_metrics_summary": spark.read.parquet(f"{paths['quality']}/quality_metrics_summary"),
        "audit_file_inventory": inventory,
    }
    for table in pg.LOAD_ORDER:
        if table == "gold_trips_clean":
            pg.write_trips(sources[table], cfg)
        else:
            pg.write_table(sources[table], table, cfg)
        log.step(f"carga_{table}", "OK")
    actual = pg.fingerprint(spark, cfg)
    idempotente = None if previo is None else previo == actual
    log.step("idempotencia", "OK" if idempotente in (None, True) else "ALERTA",
             detail=("primera ejecucion, sin huella previa" if previo is None
                     else f"huella identica a la ejecucion anterior: {idempotente}"))
    pg.log_run(spark, cfg, run_id, pid, "SUCCESS", {"fingerprint": actual, "idempotent_vs_previous": idempotente})
    return actual, idempotente


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default="config/etl_config_databricks.yaml")
    ap.add_argument("--process-id", default=None, help="por defecto: el mas reciente de bronze/transformed")
    ap.add_argument("--pasos", default=",".join(PASOS), help="calidad,gold,carga,verificacion")
    ap.add_argument("--liviano", action="store_true", help="sin repartition (menos memoria); automatico con driver <= 4g")
    a = ap.parse_args(argv)

    cfg = load_config(ROOT / a.config)
    res = cfg["resolved"]
    pid = a.process_id
    if not pid:
        dirs = sorted(p.name for p in (Path(res["bronze"]) / "transformed").iterdir() if p.is_dir())
        if not dirs:
            sys.exit(f"No hay datos en {res['bronze']}/transformed")
        pid = dirs[-1]
    run_id = new_process_id()
    pasos = [p.strip() for p in a.pasos.split(",")]
    liviano = a.liviano or _mem_gb(cfg["spark"]["driver_memory"]) <= 4

    paths = {"bronze_in": f"{res['bronze']}/transformed/{pid}", "duplicates": f"{res['audit']}/byron/{pid}/duplicates",
             "silver": f"{res['silver']}/{pid}", "gold": f"{res['gold']}/{pid}",
             "rejected": f"{res['quarantine']}/rejected/{pid}", "quality": f"{res['audit']}/quality/{pid}",
             "audit": res["audit"]}

    logger = get_logger(pid, res["logs"], name="calidad_carga")
    logger.info(f"process_id={pid} run_id={run_id} pasos={pasos} liviano={liviano}")
    spark = get_spark(cfg)
    logs = {"FASE_5": ProcessLog(pid, "FASE_5", logger), "FASE_6": ProcessLog(pid, "FASE_6", logger),
            "FASE_7": ProcessLog(pid, "FASE_7", logger)}
    try:
        if "calidad" in pasos:
            paso_calidad(spark, cfg, load_json(ROOT / cfg["quality"]["rules_file"]), pid, paths, liviano, logs["FASE_5"])
        if "gold" in pasos:
            paso_gold(spark, cfg, pid, paths, liviano, logs["FASE_6"])
        if "carga" in pasos:
            fp, idem = paso_carga(spark, cfg, pid, run_id, paths, logs["FASE_7"])
            print("\nHuella de control:", json.dumps(fp, indent=2), "\nIdempotente respecto a la ejecucion anterior:", idem)
        if "verificacion" in pasos:
            text = pg.run_validation_queries(spark, cfg, str(ROOT / "sql" / "validation_queries.sql"))
            ev = Path(res["audit"]) / "evidencias"
            ev.mkdir(parents=True, exist_ok=True)
            (ev / f"consultas_validacion_{pid}.txt").write_text(text, encoding="utf-8")
            logs["FASE_7"].step("consultas_validacion", "OK", detail=str(ev))
    except Exception as exc:  # se registra y se relanza: nada se ignora en silencio
        logger.exception("El proceso fallo")
        for lg in logs.values():
            lg.step("ejecucion", "FALLO", detail=repr(exc))
        if "carga" in pasos:
            try:
                pg.log_run(spark, cfg, run_id, pid, "FAILED", {"error": repr(exc)})
            except Exception:  # noqa: BLE001
                logger.warning("No se pudo escribir en etl_run_log")
        raise
    finally:
        for lg in logs.values():
            if lg.rows:
                lg.save(spark, res["audit"])
        stop_spark(spark)


if __name__ == "__main__":
    main()
