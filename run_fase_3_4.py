"""Orquestador de las Fases 3 y 4 (Byron): recuperacion/cuarentena y transformacion.

Uso:
    Desde Databricks (notebook 00_ejecutar_pipeline o el Job), que llama a main() con:
    --config config/etl_config_databricks.yaml --process-id <id> --phase 3 | 4
Salidas (todas bajo el process_id):
    bronze/consolidated/<pid>          BRONZE consolidado (Fase 3)
    bronze/transformed/<pid>           BRONZE transformado para Matius (Fase 4)
    quarantine/files/<pid>/            registro de cuarentena (parquet + csv) y evidencias JSON
    audit/byron/<pid>/                 recuperacion, duplicados, conversiones fallidas, esquema, resumenes, explain
"""
import argparse
import contextlib
import io
import shutil
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from pyspark import StorageLevel  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from src.corrupt_file_recovery import run_recovery, save_json  # noqa: E402
from src.output_control import write_partitioned  # noqa: E402
from src.transformations import (REQUIRED_OUTPUT_COLUMNS, TIP_BASES, flag_possible_duplicates,  # noqa: E402
                                 prepare, split_duplicates)
from src.utils import (IN_DATABRICKS, ProcessLog, get_logger, get_spark, load_config, load_json,  # noqa: E402
                       stop_spark, to_posix, utc_now)

PARTITIONS = ["service_type", "year", "month"]


def resolve_id(spark, cfg, requested=None):
    ids = [r.process_id for r in spark.read.parquet(to_posix(Path(cfg["resolved"]["bronze"]) / "trips"))
           .select("process_id").distinct().collect()]
    if requested:
        if requested not in ids:
            raise ValueError(f"process_id {requested} no existe en BRONZE (disponibles: {ids})")
        return requested
    if len(ids) != 1 or not ids[0]:
        raise ValueError(f"Indique --process-id; BRONZE contiene: {ids}")
    return ids[0]


def _explain(df, path):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        df.explain(mode="formatted")
    Path(path).write_text(buf.getvalue(), encoding="utf-8")
    return buf.getvalue()


def _counts_by_service(df):
    return {r["service_type"]: r["count"] for r in df.groupBy("service_type").count().collect()}


def run_transform(spark, cfg, pid, tip_base=None, log=print):
    r = cfg["resolved"]
    bronze = Path(r["bronze"])
    audit = Path(r["audit"]) / "byron" / pid
    tcfg = cfg.get("transformation", {})
    tip_base = tip_base or tcfg.get("tip_percentage_base", "fare_amount")
    t0 = time.time()

    src = spark.read.parquet(to_posix(bronze / "consolidated" / pid))
    canonical = load_json(Path(r["metadata"]) / "canonical_schema_trips.json")
    missing = {c["name"] for c in canonical["columns"]} - set(src.columns)
    if missing:
        raise ValueError(f"Faltan columnas canonicas en BRONZE consolidado: {sorted(missing)}")
    limits = load_json(Path(r["metadata"]) / "business_rules.json")["limits"]
    reference_ts = utc_now()   # "futuro" = posterior al inicio de esta ejecucion (igual para todas las filas)

    # Un servicio a la vez: trip_id y las claves de duplicados incluyen service_type, asi que el resultado es el
    # mismo que procesarlos juntos y la memoria depende solo del servicio mas grande.
    dest = bronze / "transformed" / pid
    for d in (dest, audit / "duplicates", audit / "conversion_failures"):
        shutil.rmtree(d, ignore_errors=True)
    for svc in sorted(r["service_type"] for r in src.select("service_type").distinct().collect()):
        # se persiste porque alimenta conservados, duplicados y conversiones
        ranked = prepare(src.filter(F.col("service_type") == svc), pid, limits, tip_base, reference_ts)
        if not IN_DATABRICKS:   # serverless no admite persist: alli Databricks gestiona la cache
            ranked = ranked.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            kept, dups = split_duplicates(ranked)
            kept = flag_possible_duplicates(kept)
            write_partitioned(kept, dest, PARTITIONS, cfg, hash_col="trip_id", mode="append")
            write_partitioned(dups, audit / "duplicates", PARTITIONS, cfg, hash_col="trip_id", mode="append")
            (ranked.filter(F.size("conversion_issues") > 0).coalesce(1)
                   .write.mode("append").parquet(to_posix(audit / "conversion_failures")))
            _explain(kept, audit / "explain_transform.txt")
            log(f"  transformado: {svc}")
            if not any((audit / "duplicates").rglob("*.parquet")):
                empty_dups = dups.limit(0)
        finally:
            if not IN_DATABRICKS:
                ranked.unpersist()
    if not any((audit / "duplicates").rglob("*.parquet")):   # 0 duplicados: se deja el esquema
        write_partitioned(empty_dups, audit / "duplicates", PARTITIONS, cfg)
    files_out = len(list(dest.rglob("*.parquet")))
    log(f"  transformados escritos: {to_posix(dest)} ({files_out} archivos)")
    t_write = time.time() - t0

    # Verificacion sobre lo ESCRITO en disco (no sobre el plan en memoria)
    out = spark.read.parquet(to_posix(dest))
    dup_out = spark.read.parquet(to_posix(audit / "duplicates"))
    conv_out = spark.read.parquet(to_posix(audit / "conversion_failures"))
    n_in, n_out, n_dup = src.count(), out.count(), dup_out.count()
    by_in, by_out, by_dup = _counts_by_service(src), _counts_by_service(out), _counts_by_service(dup_out)
    recon = {s: dict(input=by_in.get(s, 0), kept=by_out.get(s, 0), duplicates=by_dup.get(s, 0),
                     ok=by_in.get(s, 0) == by_out.get(s, 0) + by_dup.get(s, 0)) for s in sorted(by_in)}
    reasons = (out.select("service_type", F.explode("suspicion_reasons").alias("reason"))
                  .groupBy("service_type", "reason").count().orderBy("service_type", "reason").collect())
    review = (out.select(F.explode("review_flags").alias("flag")).groupBy("flag").count().collect())
    agg = out.agg(F.sum(F.col("is_suspicious_trip").cast("int")).alias("susp"),
                  F.sum(F.col("is_airport_trip").cast("int")).alias("airport"),
                  F.sum(F.col("is_possible_duplicate").cast("int")).alias("possible_dup"),
                  F.sum(F.col("has_negative_amount").cast("int")).alias("neg"),
                  F.countDistinct("trip_id").alias("distinct_ids")).collect()[0]
    missing_out = [c for c in REQUIRED_OUTPUT_COLUMNS if c not in out.columns]

    # Evidencia de optimizacion en la lectura que hara Matius (partition pruning + pushdown + column pruning)
    q = (out.where((F.col("service_type") == "yellow") & (F.col("year") == 2023) & (F.col("month") == 1))
            .where(F.col("is_suspicious_trip")).select("trip_id", "trip_duration_minutes", "suspicion_reasons"))
    plan = _explain(q, audit / "explain_lectura_matius.txt")

    sus_rows = [dict(service_type=x["service_type"], reason=x["reason"], count=x["count"]) for x in reasons]
    import pandas as pd
    pd.DataFrame(sus_rows).to_csv(audit / "suspicious_by_reason.csv", index=False)
    save_json(audit / "output_schema.json", out.schema.jsonValue())
    summary = dict(
        process_id=pid, generated_at=utc_now().isoformat(), tip_percentage_base=tip_base,
        reference_timestamp_for_future_rule=reference_ts.isoformat(),
        input_rows=n_in, output_rows=n_out, exact_duplicate_rows=n_dup,
        reconciliation_ok=(n_in == n_out + n_dup), reconciliation_by_service=recon,
        unexplained_loss=n_in - n_out - n_dup,
        distinct_trip_ids_in_output=agg["distinct_ids"], trip_id_unique_in_output=agg["distinct_ids"] == n_out,
        suspicious_rows=agg["susp"], suspicious_by_reason=sus_rows,
        review_flags={x["flag"]: x["count"] for x in review},
        airport_trips=agg["airport"], possible_duplicate_rows_kept=agg["possible_dup"],
        rows_with_negative_amounts=agg["neg"], conversion_failure_rows=conv_out.count(),
        required_output_columns_missing=missing_out, output_files=files_out,
        output=to_posix(dest), duplicates=to_posix(audit / "duplicates"),
        conversion_failures=to_posix(audit / "conversion_failures"),
        optimization=dict(partition_pruning="PartitionFilters: [" in plan and "service_type" in plan,
                          predicate_pushdown="PushedFilters: [IsNotNull(is_suspicious_trip)" in plan,
                          column_pruning="ReadSchema: struct<trip_id" in plan,
                          plan_file=to_posix(audit / "explain_lectura_matius.txt")),
        seconds_transform_and_write=round(t_write, 1), seconds_total=round(time.time() - t0, 1),
    )
    save_json(audit / "transformation_summary.json", summary)
    if not summary["reconciliation_ok"]:
        raise AssertionError(f"Reconciliacion fallida: {n_in} != {n_out} + {n_dup}")
    if missing_out:
        raise AssertionError(f"Salida sin columnas requeridas por la Fase 5: {missing_out}")
    return dest


def main(argv=None):
    p = argparse.ArgumentParser()
    p.add_argument("--config")
    p.add_argument("--process-id")
    p.add_argument("--phase", choices=["3", "4", "both"], default="both")
    p.add_argument("--tip-base", choices=list(TIP_BASES), default=None,
                   help="Base del porcentaje de propina (por defecto: transformation.tip_percentage_base del YAML)")
    a = p.parse_args(argv)
    cfg = load_config(a.config)
    spark = get_spark(cfg)
    pid = resolve_id(spark, cfg, a.process_id)
    logger = get_logger(pid, cfg["resolved"]["logs"])
    logger.info(f"=== Inicio Fases 3-4 | process_id={pid} | datos={cfg['resolved']['base']} ===")
    timings = {}
    try:
        if a.phase in ("3", "both"):
            log = ProcessLog(pid, "FASE_3", logger)
            t = time.time()
            dest = run_recovery(spark, cfg, pid, log=logger.info)
            timings["fase_3_s"] = round(time.time() - t, 1)
            s = load_json(Path(cfg["resolved"]["audit"]) / "byron" / pid / "recovery_summary.json")
            log.step("recuperacion", "OK", s["files_evaluated"],
                     f"cuarentena={s['quarantined_files']} consolidado={to_posix(dest)} {timings['fase_3_s']} s")
            log.save(spark, cfg["resolved"]["audit"])
        if a.phase in ("4", "both"):
            log = ProcessLog(pid, "FASE_4", logger)
            t = time.time()
            dest = run_transform(spark, cfg, pid, a.tip_base, log=logger.info)
            timings["fase_4_s"] = round(time.time() - t, 1)
            s = load_json(Path(cfg["resolved"]["audit"]) / "byron" / pid / "transformation_summary.json")
            log.step("transformacion", "OK", s["output_rows"],
                     f"entrada={s['input_rows']} duplicados={s['exact_duplicate_rows']} "
                     f"sospechosos={s['suspicious_rows']} {timings['fase_4_s']} s")
            log.save(spark, cfg["resolved"]["audit"])
        logger.info(f"=== Fin Fases 3-4 | process_id={pid} | {timings} ===")
    finally:
        stop_spark(spark)


if __name__ == "__main__":
    main()
