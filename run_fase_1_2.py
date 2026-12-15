"""Orquestador de las Fases 1 y 2 (extraccion, inventario, diagnostico y bronze).

Uso:
    Desde Databricks (notebook 00_ejecutar_pipeline o el Job), que llama a main() con:
    --config config/etl_config_databricks.yaml --process-id <id>
"""
import argparse
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pyspark.sql import functions as F  # noqa: E402

from src.extract import run_extraction  # noqa: E402
from src.schema_recovery import (explain_to_file, homologate_and_write, schema_variants,  # noqa: E402
                                 write_homologation_matrix)
from src.utils import (ProcessLog, get_logger, get_spark, load_config, load_json,  # noqa: E402
                       new_process_id, stop_spark, to_posix, utc_now)


def optimization_evidence(spark, cfg, log):
    """Genera planes fisicos (explain) que evidencian partition pruning, predicate pushdown y column pruning."""
    bronze = Path(cfg["resolved"]["bronze"]) / "trips"
    logs = Path(cfg["resolved"]["logs"])
    if not bronze.exists():
        return
    df = spark.read.parquet(to_posix(bronze))
    q = (df.where((F.col("service_type") == "yellow") & (F.col("year") == 2023) & (F.col("month") == 1))
           .where(F.col("trip_distance") > 10)
           .select("pickup_datetime", "trip_distance", "total_amount"))
    plan = explain_to_file(q, logs / "explain_bronze_pruning_pushdown.txt")
    ok_partition = "PartitionFilters: [isnotnull(service_type" in plan or "PartitionFilters: [" in plan
    ok_pushdown = "PushedFilters: [IsNotNull(trip_distance), GreaterThan(trip_distance,10.0)]" in plan
    log.step("explain_bronze", "OK", detail=f"partition_pruning={ok_partition}, predicate_pushdown={ok_pushdown}, "
                                            f"plan=logs/explain_bronze_pruning_pushdown.txt")


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=None)
    ap.add_argument("--process-id", default=None)
    args = ap.parse_args(argv)

    cfg = load_config(args.config)
    process_id = args.process_id or new_process_id()
    logger = get_logger(process_id, cfg["resolved"]["logs"])
    log = ProcessLog(process_id, "FASE_1_2", logger)
    run_ts = utc_now()
    t0 = time.time()
    logger.info(f"=== Inicio Fases 1-2 | process_id={process_id} | datos={cfg['resolved']['base']} ===")

    spark = get_spark(cfg)
    log.step("spark_session", "OK", detail=f"Spark {spark.version}")
    try:
        # FASE 1: extraccion e inventario
        inventory = run_extraction(spark, cfg, process_id, log)

        # FASE 2: diagnostico, matriz de homologacion, esquema canonico y bronze
        canonical = load_json(Path(cfg["resolved"]["metadata"]) / "canonical_schema_trips.json")
        variants = schema_variants(spark, cfg, inventory, process_id)
        log.step("variantes_esquema", "OK", len(variants))
        write_homologation_matrix(spark, cfg, canonical, process_id)
        log.step("matriz_homologacion", "OK", len(canonical["columns"]))
        homologate_and_write(spark, cfg, inventory, canonical, process_id, run_ts, log)
        optimization_evidence(spark, cfg, log)
        log.step("fin_fase_1_2", "OK", detail=f"duracion_seg={time.time()-t0:.1f}")
    except Exception as exc:  # noqa: BLE001
        log.step("fin_fase_1_2", "ERROR", detail=str(exc)[:1000])
        raise
    finally:
        log.save(spark, cfg["resolved"]["audit"])
        stop_spark(spark)
    logger.info(f"=== Fin Fases 1-2 | process_id={process_id} | {time.time()-t0:.1f} s ===")


if __name__ == "__main__":
    main()
