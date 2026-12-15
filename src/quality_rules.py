"""Validacion de calidad: separa viajes validos de rechazados y genera metricas.

Entrada: BRONZE transformado (data/bronze/transformed/<process_id>), que ya trae las marcas de la
transformacion (suspicion_reasons, pickup_year, partition_year, ...). Las reglas R01-R09 son las de
metadata/business_rules.json; aqui solo se aplican, no se recalculan los umbrales.

Diseno de bajo consumo de memoria: todo es fila a fila (sin ventanas ni persist). Los duplicados
(R09) ya fueron eliminados por la transformacion y se leen de audit/byron/<pid>/duplicates para
incluirlos en los rechazos y en las metricas sin contarlos dos veces.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

c = F.col

STAGE = "VALIDACION_CALIDAD"
STAGE_DUP = "TRANSFORMACION_BRONZE"

# regla -> (razon tecnica, razon de negocio)
RULE_INFO = {
    "R01_NULL_CRITICO": ("Campo critico con valor NULL", "Sin este dato el viaje no puede analizarse"),
    "R02_FECHA_INVERTIDA": ("pickup_datetime > dropoff_datetime", "La recogida no puede ser posterior a la llegada"),
    "R03_FECHA_FUTURA": ("pickup_datetime posterior a la fecha de procesamiento", "Un viaje no puede ocurrir en el futuro"),
    "R04_FUERA_DE_PARTICION": ("Anio/mes de pickup_datetime distinto al del archivo de origen",
                               "El viaje pertenece a otro periodo y distorsiona los resumenes mensuales"),
    "R05_MONTO_NEGATIVO": ("Importe < 0", "Importes negativos no son validos para ingresos (reversiones o errores)"),
    "R06_DISTANCIA_INVALIDA": ("trip_distance <= 0", "Un viaje debe recorrer una distancia positiva"),
    "R07_DURACION_INVALIDA": ("Duracion <= 0 o mayor al maximo permitido", "Duracion imposible o fuera de lo razonable"),
    "R08_VELOCIDAD_IRREAL": ("average_speed_mph por encima del maximo", "Velocidad fisicamente irreal"),
    "R09_DUPLICADO_TECNICO": ("trip_id repetido (duplicado exacto)",
                              "Duplicado tecnico eliminado en la transformacion (se conserva la primera ocurrencia)"),
}
# columnas cuyo valor original se guarda en quality_rejected_records.original_value
ORIGINAL_COLUMNS = ["trip_id", "service_type", "pickup_datetime", "dropoff_datetime", "trip_distance",
                    "pickup_location_id", "dropoff_location_id", "fare_amount", "tip_amount", "total_amount",
                    "trip_duration_minutes", "average_speed_mph"]


def _hit(cond, rule: str, column: str):
    """Struct (regla, columna) si la condicion se cumple; NULL si no (los NULL de la condicion cuentan como no)."""
    return F.when(F.coalesce(cond, F.lit(False)), F.struct(F.lit(rule).alias("rule"), F.lit(column).alias("column")))


def classify(df: DataFrame, rules_cfg: dict) -> DataFrame:
    """Agrega `_hits` (array de structs regla/columna incumplidas) e `is_rejected`."""
    has = lambda reason: F.array_contains(c("suspicion_reasons"), reason)  # noqa: E731
    hits = [_hit(c(col).isNull(), "R01_NULL_CRITICO", col) for col in rules_cfg["critical_not_null"]]
    hits += [
        _hit(has("PICKUP_AFTER_DROPOFF"), "R02_FECHA_INVERTIDA", "pickup_datetime"),
        _hit(has("PICKUP_IN_FUTURE"), "R03_FECHA_FUTURA", "pickup_datetime"),
        _hit((c("pickup_year") != c("partition_year")) | (c("pickup_month") != c("partition_month")),
             "R04_FUERA_DE_PARTICION", "pickup_datetime"),
        _hit(c("fare_amount") < 0, "R05_MONTO_NEGATIVO", "fare_amount"),
        _hit(c("total_amount") < 0, "R05_MONTO_NEGATIVO", "total_amount"),
        _hit(c("tip_amount") < 0, "R05_MONTO_NEGATIVO", "tip_amount"),
        _hit(has("DISTANCE_NONPOSITIVE"), "R06_DISTANCIA_INVALIDA", "trip_distance"),
        _hit(has("DURATION_NONPOSITIVE") | has("DURATION_OVER_MAX"), "R07_DURACION_INVALIDA", "trip_duration_minutes"),
        _hit(has("SPEED_OVER_MAX"), "R08_VELOCIDAD_IRREAL", "average_speed_mph"),
    ]
    return (df.withColumn("_hits", F.filter(F.array(*hits), lambda x: x.isNotNull()))
              .withColumn("is_rejected", F.size("_hits") > 0))


def build_silver(classified: DataFrame) -> DataFrame:
    """Solo viajes validos. quality_status: VALID o VALID_SUSPICIOUS (valido pero con marcas de revision)."""
    return (classified.filter(~c("is_rejected"))
            .withColumn("quality_status", F.when(c("is_suspicious_trip"), "VALID_SUSPICIOUS").otherwise("VALID"))
            .drop("_hits", "is_rejected"))


def build_rejected_records(classified: DataFrame, process_id: str) -> DataFrame:
    """Una fila por (viaje, regla, columna) incumplida, con el valor original en JSON."""
    spark = classified.sparkSession
    meta = spark.createDataFrame([(r, t, b) for r, (t, b) in RULE_INFO.items()],
                                 "rejection_rule string, technical_reason string, business_reason string")
    orig = F.create_map(*[x for col in ORIGINAL_COLUMNS for x in (F.lit(col), c(col).cast("string"))])
    ex = (classified.filter("is_rejected")
          .select("trip_id", "service_type", "source_file", F.explode("_hits").alias("h"), orig.alias("_o"))
          .select("trip_id", "service_type", "source_file", c("h.rule").alias("rejection_rule"),
                  c("h.column").alias("rejection_column"), "_o"))
    return (ex.join(F.broadcast(meta), "rejection_rule")
            .select(F.lit(process_id).alias("process_id"), "trip_id", "service_type", "source_file",
                    F.lit(STAGE).alias("rejection_stage"), "rejection_rule", "rejection_column",
                    F.to_json(F.create_map(c("rejection_column"),
                                           F.element_at("_o", c("rejection_column")))).alias("original_value"),
                    "technical_reason", "business_reason", F.current_timestamp().alias("rejected_at")))


def build_duplicate_records(spark: SparkSession, duplicates_path: str, process_id: str) -> DataFrame:
    """R09 ya aplicada por la transformacion: se incluye como rechazo con su trazabilidad."""
    d = spark.read.parquet(duplicates_path)
    tech, biz = RULE_INFO["R09_DUPLICADO_TECNICO"]
    reason = c("duplicate_reason") if "duplicate_reason" in d.columns else F.lit(tech)
    return d.select(F.lit(process_id).alias("process_id"), "trip_id", c("service_type").cast("string").alias("service_type"),
                    "source_file", F.lit(STAGE_DUP).alias("rejection_stage"),
                    F.lit("R09_DUPLICADO_TECNICO").alias("rejection_rule"), F.lit("trip_id").alias("rejection_column"),
                    F.to_json(F.create_map(F.lit("trip_id"), c("trip_id"))).alias("original_value"),
                    reason.alias("technical_reason"), F.lit(biz).alias("business_reason"),
                    F.current_timestamp().alias("rejected_at"))


def duplicates_by_period(spark: SparkSession, duplicates_path: str) -> DataFrame:
    d = spark.read.parquet(duplicates_path)
    return (d.groupBy(c("service_type").cast("string").alias("service_type"),
                      c("year").cast("int").alias("year"), c("month").cast("int").alias("month"))
            .count().withColumnRenamed("count", "duplicate_records"))


def build_metrics(classified: DataFrame, dup_by_period: DataFrame, process_id: str) -> DataFrame:
    """quality_metrics_summary por servicio/anio/mes. Los duplicados exactos suman a total y a rechazados."""
    base = (classified.groupBy("service_type", c("year").cast("int").alias("year"), c("month").cast("int").alias("month"))
            .agg(F.count("*").alias("kept_records"),
                 F.count(F.when(~c("is_rejected"), 1)).alias("valid_records"),
                 F.count(F.when(c("is_rejected"), 1)).alias("rejected_rows"),
                 F.count(F.when(F.exists("_hits", lambda h: h["rule"] == "R01_NULL_CRITICO"), 1)).alias("null_critical_records"),
                 F.count(F.when(c("is_suspicious_trip"), 1)).alias("suspicious_records")))
    m = (base.join(dup_by_period, ["service_type", "year", "month"], "left")
         .withColumn("duplicate_records", F.coalesce("duplicate_records", F.lit(0)))
         .withColumn("total_records", c("kept_records") + c("duplicate_records"))
         .withColumn("rejected_records", c("rejected_rows") + c("duplicate_records"))
         .withColumn("quality_percentage", F.round(c("valid_records") / c("total_records") * 100, 3))
         .withColumn("process_id", F.lit(process_id))
         .withColumn("processed_at", F.current_timestamp()))
    return m.select("process_id", "service_type", "year", "month", "total_records", "valid_records",
                    "rejected_records", "duplicate_records", "null_critical_records", "suspicious_records",
                    "quality_percentage", "processed_at")


def build_rejected_daily(classified: DataFrame) -> DataFrame:
    """Filas rechazadas por servicio y dia de recogida (insumo de gold_daily_revenue)."""
    return (classified.filter(c("is_rejected") & c("pickup_datetime").isNotNull())
            .groupBy("service_type", F.to_date("pickup_datetime").alias("trip_date"))
            .agg(F.count("*").alias("rejected_records")))


OUTLIER_COLUMNS = ["trip_distance", "fare_amount", "total_amount", "trip_duration_minutes", "average_speed_mph"]


def build_outliers(df: DataFrame, process_id: str, k: float = 3.0) -> DataFrame:
    """Valores atipicos por servicio y variable con el rango intercuartil (IQR): fuera de [Q1 - k*IQR, Q3 + k*IQR].
    Son informativos: un valor raro puede ser un viaje real. El rechazo lo deciden las reglas R01-R09."""
    long = df.select("service_type", F.explode(F.array(*[
        F.struct(F.lit(x).alias("variable"), c(x).cast("double").alias("value")) for x in OUTLIER_COLUMNS])).alias("v")
    ).select("service_type", "v.variable", "v.value").filter("value IS NOT NULL")
    quart = (long.groupBy("service_type", "variable").agg(F.percentile_approx("value", [0.25, 0.5, 0.75], 10000).alias("p"))
             .select("service_type", "variable", c("p")[0].alias("q1"), c("p")[1].alias("median"), c("p")[2].alias("q3"))
             .withColumn("lower_limit", c("q1") - k * (c("q3") - c("q1")))
             .withColumn("upper_limit", c("q3") + k * (c("q3") - c("q1"))))
    return (long.join(F.broadcast(quart), ["service_type", "variable"])
            .groupBy("service_type", "variable", "q1", "median", "q3", "lower_limit", "upper_limit")
            .agg(F.count("*").alias("records"), F.count(F.when(c("value") < c("lower_limit"), 1)).alias("low_outliers"),
                 F.count(F.when(c("value") > c("upper_limit"), 1)).alias("high_outliers"), F.max("value").alias("max_value"))
            .withColumn("outlier_percentage", F.round((c("low_outliers") + c("high_outliers")) / c("records") * 100, 3))
            .withColumn("process_id", F.lit(process_id)))
