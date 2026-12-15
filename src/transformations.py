"""Fase 4 (Byron) - Transformacion de BRONZE consolidado. Prepara registros para la validacion de Matius.

No aplica rechazos de negocio: los viajes sospechosos se MARCAN (suspicion_reasons) y se conservan; la
decision final corresponde a la Fase 5. Lo unico que se separa son los duplicados EXACTOS, que quedan
registrados en una salida independiente con trazabilidad (reconciliacion: entrada = conservados + duplicados).
"""
import re

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

# Columnas de negocio estables que identifican un viaje. NO incluye linaje (process_id, ingestion_timestamp,
# source_file, schema_hash, recovery_category, year, month) ni campos derivados: el trip_id es reproducible
# entre ejecuciones y entre archivos. Dos filas con el mismo trip_id son duplicados EXACTOS en todos los
# campos canonicos del viaje.
TRIP_KEY_COLUMNS = ["service_type", "vendor_id", "pickup_datetime", "dropoff_datetime", "passenger_count",
                    "trip_distance", "pickup_location_id", "dropoff_location_id", "rate_code_id", "payment_type",
                    "fare_amount", "extra_amount", "mta_tax", "sales_tax", "improvement_surcharge", "tip_amount",
                    "tolls_amount", "total_amount", "congestion_surcharge", "airport_fee", "store_and_fwd_flag",
                    "trip_type"]
TIMESTAMP_COLUMNS = ["pickup_datetime", "dropoff_datetime"]
# Viajes "parecidos": mismo servicio, proveedor, horas y zonas pero con algun importe/atributo distinto.
# Se marcan (is_possible_duplicate) pero NO se eliminan: pueden ser viajes diferentes o correcciones.
SIMILAR_TRIP_KEY = ["service_type", "vendor_id", "pickup_datetime", "dropoff_datetime", "pickup_location_id",
                    "dropoff_location_id"]
MONEY = ["fare_amount", "extra_amount", "mta_tax", "sales_tax", "improvement_surcharge", "tip_amount",
         "tolls_amount", "total_amount", "congestion_surcharge", "airport_fee"]
TIP_BASES = ("fare_amount", "total_amount")
DEFAULT_AIRPORT_IDS = [1, 132, 138]   # Newark (1), JFK (132), LaGuardia (138) - zonas TLC

# Contrato de salida para la Fase 5 (Matius)
DERIVED_COLUMNS = ["trip_duration_minutes", "average_speed_mph", "fare_per_mile", "tip_percentage",
                   "is_airport_trip", "is_suspicious_trip", "suspicion_reasons", "review_flags",
                   "negative_amount_fields", "has_negative_amount", "conversion_issues", "is_possible_duplicate",
                   "processing_date", "trip_id", "pickup_year", "pickup_month", "partition_year", "partition_month"]
LINEAGE_COLUMNS = ["year", "month", "service_type", "source_file", "ingestion_timestamp", "quality_status",
                   "process_id", "schema_hash", "recovery_category"]
REQUIRED_OUTPUT_COLUMNS = sorted(set(TRIP_KEY_COLUMNS + DERIVED_COLUMNS + LINEAGE_COLUMNS))


# ----------------------------------------------------------------------------- normalizacion
def _snake(name):
    s = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", name.strip())   # PULocation -> PU_Location
    s = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s)                  # VendorID -> Vendor_ID
    s = re.sub(r"[^0-9a-zA-Z]+", "_", s)
    return s.strip("_").lower()


def normalize_column_names(df):
    """Nombres en snake_case minuscula (VendorID -> vendor_id). BRONZE ya es canonico: suele ser identidad."""
    mapping = {c: _snake(c) for c in df.columns}
    if len(set(mapping.values())) != len(mapping):
        raise ValueError(f"La normalizacion de nombres produce columnas repetidas: {mapping}")
    return df.select(*[F.col(f"`{c}`").alias(n) for c, n in mapping.items()])


def convert_timestamps(df):
    """Garantiza TimestampType en las fechas del viaje (texto -> try_to_timestamp; long -> epoch) y registra
    en conversion_issues las filas sin fecha valida."""
    issues = []
    for c in TIMESTAMP_COLUMNS:
        t = df.schema[c].dataType.simpleString()
        if t == "string":
            df = df.withColumn(c, F.expr(f"try_to_timestamp(`{c}`)"))
        elif t in ("bigint", "int"):
            df = df.withColumn(c, F.expr(f"timestamp_micros(`{c}`)"))
        elif not isinstance(df.schema[c].dataType, TimestampType):
            df = df.withColumn(c, F.expr(f"try_cast(`{c}` as timestamp)"))
        issues.append(F.when(F.col(c).isNull(), F.lit(f"{c.upper()}_NULL")))
    return df.withColumn("conversion_issues", F.filter(F.array(*issues), lambda x: x.isNotNull()))


def normalize_money(df, decimals=2):
    """Importes como double redondeado a centavos; NaN/infinito -> NULL (y queda en conversion_issues)."""
    extra = []
    for c in MONEY:
        if c not in df.columns:
            continue
        col = F.col(c).cast("double")
        invalid = F.isnan(col) | (F.abs(col) == float("inf"))
        extra.append(F.when(invalid, F.lit(f"{c.upper()}_NOT_FINITE")))
        df = df.withColumn(c, F.when(invalid, F.lit(None).cast("double")).otherwise(F.round(col, decimals)))
    if extra:
        df = df.withColumn("conversion_issues", F.concat(F.col("conversion_issues"),
                                                          F.filter(F.array(*extra), lambda x: x.isNotNull())))
    neg = [F.when(F.col(c) < 0, F.lit(c)) for c in MONEY if c in df.columns]
    df = df.withColumn("negative_amount_fields", F.filter(F.array(*neg), lambda x: x.isNotNull()))
    return df.withColumn("has_negative_amount", F.size("negative_amount_fields") > 0)


# ----------------------------------------------------------------------------- identificadores y linaje
def generate_trip_id(df):
    """SHA-256 determinista de las columnas estables. Los timestamps entran como microsegundos epoch, asi el
    resultado no depende de la zona horaria de la sesion; los NULL se serializan explicitamente."""
    missing = [c for c in TRIP_KEY_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Faltan columnas para trip_id: {missing}")
    parts = [F.unix_micros(F.col(c)).alias(c) if c in TIMESTAMP_COLUMNS else F.col(c) for c in TRIP_KEY_COLUMNS]
    payload = F.to_json(F.struct(*parts), {"ignoreNullFields": "false"})
    return df.withColumn("trip_id", F.sha2(payload, 256))


def add_lineage(df, process_id):
    """year/month = particion de ORIGEN (contrato del esquema canonico). pickup_year/pickup_month permiten
    a la Fase 5 aplicar R04 (fuera de particion). processing_date = fecha de esta ejecucion."""
    return (df.withColumn("partition_year", F.col("year")).withColumn("partition_month", F.col("month"))
              .withColumn("pickup_year", F.year("pickup_datetime"))
              .withColumn("pickup_month", F.month("pickup_datetime"))
              .withColumn("process_id", F.lit(process_id))
              .withColumn("quality_status", F.lit("PENDING_VALIDATION"))
              .withColumn("processing_date", F.current_date()))


# ----------------------------------------------------------------------------- campos derivados
def calculate_derived_fields(df, limits, tip_base="fare_amount", reference_ts=None):
    if tip_base not in TIP_BASES:
        raise ValueError(f"Base de propina no valida: {tip_base}. Opciones: {TIP_BASES}")
    c = F.col
    airports = limits.get("airport_location_ids", DEFAULT_AIRPORT_IDS)
    now = F.lit(reference_ts).cast("timestamp") if reference_ts is not None else F.current_timestamp()

    duration = (F.unix_micros(c("dropoff_datetime")) - F.unix_micros(c("pickup_datetime"))) / F.lit(60_000_000.0)
    df = df.withColumn("trip_duration_minutes", duration)          # NULL si falta alguna fecha
    df = df.withColumn("average_speed_mph",                         # millas / horas; solo con duracion > 0
                       F.when((c("trip_duration_minutes") > 0) & (c("trip_distance") >= 0),
                              c("trip_distance") / (c("trip_duration_minutes") / 60.0)))
    df = df.withColumn("fare_per_mile", F.when(c("trip_distance") > 0, c("fare_amount") / c("trip_distance")))
    df = df.withColumn("tip_percentage", F.when(c(tip_base) > 0, c("tip_amount") / c(tip_base) * 100.0))
    df = df.withColumn("is_airport_trip", F.coalesce(c("pickup_location_id").isin(airports), F.lit(False))
                       | F.coalesce(c("dropoff_location_id").isin(airports), F.lit(False)))

    # Reglas obligatorias de sospecha (el registro se conserva; Matius decide)
    rules = {
        "DISTANCE_NONPOSITIVE": c("trip_distance") <= 0,
        "TOTAL_NONPOSITIVE": c("total_amount") <= 0,
        "FARE_NEGATIVE": c("fare_amount") < 0,
        "DURATION_NONPOSITIVE": c("trip_duration_minutes") <= 0,
        "DURATION_OVER_MAX": c("trip_duration_minutes") > limits["max_duration_minutes"],
        "SPEED_OVER_MAX": c("average_speed_mph") > limits["max_speed_mph"],
        "TIP_OVER_MAX_PCT": c("tip_percentage") > limits["max_tip_percentage"],
        "PICKUP_AFTER_DROPOFF": c("pickup_datetime") > c("dropoff_datetime"),
        "PICKUP_IN_FUTURE": c("pickup_datetime") > now,
    }
    df = df.withColumn("suspicion_reasons",
                       F.filter(F.array(*[F.when(v, F.lit(k)) for k, v in rules.items()]), lambda x: x.isNotNull()))
    df = df.withColumn("is_suspicious_trip", F.size("suspicion_reasons") > 0)
    # Banderas informativas de business_rules.json (suspicious_rules) que no forman parte de las 9 obligatorias
    review = {"SPEED_OVER_60_MPH": c("average_speed_mph") > 60, "FARE_PER_MILE_OVER_50": c("fare_per_mile") > 50,
              "MISSING_TIMESTAMP": c("pickup_datetime").isNull() | c("dropoff_datetime").isNull()}
    return df.withColumn("review_flags",
                         F.filter(F.array(*[F.when(v, F.lit(k)) for k, v in review.items()]), lambda x: x.isNotNull()))


# ----------------------------------------------------------------------------- duplicados
def rank_exact_duplicates(df):
    """duplicate_rank = 1 para el registro conservado de cada trip_id. Orden determinista por linaje."""
    order = [F.col(k).asc_nulls_last() for k in ("source_file", "year", "month", "ingestion_timestamp")
             if k in df.columns]
    w = Window.partitionBy("trip_id").orderBy(*order)
    return df.withColumn("duplicate_rank", F.row_number().over(w))


def split_duplicates(ranked):
    kept = ranked.filter("duplicate_rank = 1").drop("duplicate_rank")
    dups = (ranked.filter("duplicate_rank > 1")
                  .withColumn("duplicate_reason", F.lit("EXACT_DUPLICATE_ALL_TRIP_FIELDS"))
                  .withColumn("duplicate_of_trip_id", F.col("trip_id")))
    return kept, dups


def flag_possible_duplicates(df):
    """Viajes distintos (trip_id distinto) que comparten servicio, proveedor, horas y zonas. Se conservan."""
    w = Window.partitionBy(*SIMILAR_TRIP_KEY)
    similar = (F.col("pickup_datetime").isNotNull()
               & (F.min("trip_id").over(w) != F.max("trip_id").over(w)))
    return df.withColumn("is_possible_duplicate", F.coalesce(similar, F.lit(False)))


# ----------------------------------------------------------------------------- pipeline
def prepare(df, process_id, limits, tip_base="fare_amount", reference_ts=None):
    """Todas las transformaciones fila a fila + ranking de duplicados exactos (sin separar)."""
    df = normalize_column_names(df)
    df = convert_timestamps(df)
    df = add_lineage(df, process_id)
    df = generate_trip_id(df)          # sobre los valores canonicos de BRONZE (antes de redondear)
    df = normalize_money(df)
    df = calculate_derived_fields(df, limits, tip_base, reference_ts)
    return rank_exact_duplicates(df)


def transform(df, process_id, limits, tip_base="fare_amount", reference_ts=None):
    """Devuelve (registros_conservados, duplicados_exactos)."""
    kept, dups = split_duplicates(prepare(df, process_id, limits, tip_base, reference_ts))
    return flag_possible_duplicates(kept), dups
