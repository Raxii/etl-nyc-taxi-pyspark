"""Capa GOLD: tres tablas analiticas construidas desde SILVER (solo viajes validos).

Las columnas son exactamente las del caso de estudio (tablas Delta de la Fase 7).
"""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

c = F.col

GOLD_TRIPS_COLUMNS = [
    "trip_id", "service_type", "pickup_datetime", "dropoff_datetime", "trip_duration_minutes",
    "trip_distance", "pickup_location_id", "dropoff_location_id", "payment_type", "fare_amount",
    "tip_amount", "total_amount", "tip_percentage", "average_speed_mph", "year", "month", "source_file",
]


def build_gold_trips_clean(silver: DataFrame) -> DataFrame:
    """Un registro por viaje limpio (granularidad = trip_id)."""
    return (silver.select(*GOLD_TRIPS_COLUMNS)
            .withColumn("pickup_location_id", c("pickup_location_id").cast("int"))
            .withColumn("dropoff_location_id", c("dropoff_location_id").cast("int"))
            .withColumn("payment_type", c("payment_type").cast("int"))
            .withColumn("year", c("year").cast("int"))
            .withColumn("month", c("month").cast("int")))


def build_gold_daily_revenue(silver: DataFrame, rejected_daily: DataFrame) -> DataFrame:
    """Resumen por servicio y dia de recogida. rejected_daily = (service_type, trip_date, rejected_records).
    Un dia que solo tiene rechazados se conserva con total_trips = 0 (join externo completo)."""
    daily = (silver.withColumn("trip_date", F.to_date("pickup_datetime"))
             .groupBy("service_type", "trip_date")
             .agg(F.count("*").alias("total_trips"),
                  F.round(F.sum("total_amount"), 2).alias("total_revenue"),
                  F.round(F.avg("fare_amount"), 2).alias("average_fare"),
                  F.round(F.avg("tip_amount"), 2).alias("average_tip"),
                  F.round(F.avg("trip_distance"), 4).alias("average_trip_distance"),
                  F.round(F.avg("trip_duration_minutes"), 4).alias("average_trip_duration")))
    return (daily.join(rejected_daily, ["service_type", "trip_date"], "full_outer")
            .withColumn("total_trips", F.coalesce("total_trips", F.lit(0)))
            .withColumn("total_revenue", F.coalesce("total_revenue", F.lit(0.0)))
            .withColumn("rejected_records", F.coalesce("rejected_records", F.lit(0)))
            .withColumn("quality_percentage",
                        F.round(c("total_trips") / (c("total_trips") + c("rejected_records")) * 100, 3))
            .select("service_type", "trip_date", "total_trips", "total_revenue", "average_fare", "average_tip",
                    "average_trip_distance", "average_trip_duration", "rejected_records", "quality_percentage"))


def build_gold_location_performance(silver: DataFrame) -> DataFrame:
    """Resumen por servicio, zona de origen y zona de destino."""
    return (silver.withColumn("pickup_location_id", c("pickup_location_id").cast("int"))
            .withColumn("dropoff_location_id", c("dropoff_location_id").cast("int"))
            .groupBy("service_type", "pickup_location_id", "dropoff_location_id")
            .agg(F.count("*").alias("total_trips"),
                 F.round(F.sum("total_amount"), 2).alias("total_revenue"),
                 F.round(F.avg("fare_amount"), 2).alias("average_fare"),
                 F.round(F.avg("trip_distance"), 4).alias("average_distance"),
                 F.round(F.avg("trip_duration_minutes"), 4).alias("average_duration"),
                 F.count(F.when(c("is_suspicious_trip"), 1)).alias("suspicious_trip_count")))
