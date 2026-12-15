"""Pruebas de las reglas de calidad R01-R08 y de las tablas GOLD (DataFrames pequenos).
Usa la fixture `spark` de tests/conftest.py.   python -m pytest -q tests/test_quality_rules.py
"""
from datetime import datetime

import pytest
from pyspark.sql.types import (ArrayType, BooleanType, DoubleType, IntegerType, StringType, StructField,
                               StructType, TimestampType)

from src import gold_aggregations as gold
from src import quality_rules as qr

RULES = {"critical_not_null": ["pickup_datetime", "dropoff_datetime", "pickup_location_id",
                               "dropoff_location_id", "trip_distance", "total_amount"]}

SCHEMA = StructType([
    StructField("trip_id", StringType()), StructField("service_type", StringType()),
    StructField("pickup_datetime", TimestampType()), StructField("dropoff_datetime", TimestampType()),
    StructField("trip_distance", DoubleType()), StructField("pickup_location_id", IntegerType()),
    StructField("dropoff_location_id", IntegerType()), StructField("payment_type", IntegerType()),
    StructField("fare_amount", DoubleType()), StructField("tip_amount", DoubleType()),
    StructField("total_amount", DoubleType()), StructField("trip_duration_minutes", DoubleType()),
    StructField("average_speed_mph", DoubleType()), StructField("tip_percentage", DoubleType()),
    StructField("is_suspicious_trip", BooleanType()), StructField("suspicion_reasons", ArrayType(StringType())),
    StructField("year", IntegerType()), StructField("month", IntegerType()),
    StructField("partition_year", IntegerType()), StructField("partition_month", IntegerType()),
    StructField("pickup_year", IntegerType()), StructField("pickup_month", IntegerType()),
    StructField("source_file", StringType()), StructField("quality_status", StringType()),
])

BASE = dict(trip_id="t0", service_type="yellow", pickup_datetime=datetime(2023, 1, 5, 10, 0),
            dropoff_datetime=datetime(2023, 1, 5, 10, 20), trip_distance=3.0, pickup_location_id=100,
            dropoff_location_id=200, payment_type=1, fare_amount=15.0, tip_amount=3.0, total_amount=20.0,
            trip_duration_minutes=20.0, average_speed_mph=9.0, tip_percentage=20.0, is_suspicious_trip=False,
            suspicion_reasons=[], year=2023, month=1, partition_year=2023, partition_month=1, pickup_year=2023,
            pickup_month=1, source_file="yellow_tripdata_2023-01.parquet", quality_status="PENDING_VALIDATION")


def frame(spark, *overrides):
    rows = [tuple({**BASE, **o}[f.name] for f in SCHEMA.fields) for o in overrides]
    return spark.createDataFrame(rows, SCHEMA)


def rules_hit(spark, *overrides):
    cl = qr.classify(frame(spark, *overrides), RULES)
    return {(r["trip_id"], r["rejection_rule"]) for r in qr.build_rejected_records(cl, "pid").collect()}


def test_valido_pasa_a_silver(spark):
    cl = qr.classify(frame(spark, {"trip_id": "ok"}), RULES)
    silver = qr.build_silver(cl).collect()
    assert len(silver) == 1 and silver[0]["quality_status"] == "VALID"
    assert qr.build_rejected_records(cl, "pid").count() == 0


@pytest.mark.parametrize("override,rule", [
    ({"suspicion_reasons": ["PICKUP_AFTER_DROPOFF"]}, "R02_FECHA_INVERTIDA"),
    ({"suspicion_reasons": ["PICKUP_IN_FUTURE"]}, "R03_FECHA_FUTURA"),
    ({"pickup_month": 2}, "R04_FUERA_DE_PARTICION"),
    ({"fare_amount": -5.0}, "R05_MONTO_NEGATIVO"),
    ({"total_amount": -1.0}, "R05_MONTO_NEGATIVO"),
    ({"tip_amount": -1.0}, "R05_MONTO_NEGATIVO"),
    ({"suspicion_reasons": ["DISTANCE_NONPOSITIVE"]}, "R06_DISTANCIA_INVALIDA"),
    ({"suspicion_reasons": ["DURATION_NONPOSITIVE"]}, "R07_DURACION_INVALIDA"),
    ({"suspicion_reasons": ["DURATION_OVER_MAX"]}, "R07_DURACION_INVALIDA"),
    ({"suspicion_reasons": ["SPEED_OVER_MAX"]}, "R08_VELOCIDAD_IRREAL"),
    ({"dropoff_location_id": None}, "R01_NULL_CRITICO"),
])
def test_cada_regla_rechaza(spark, override, rule):
    assert ("x", rule) in rules_hit(spark, {"trip_id": "x", **override})


def test_original_value_es_json_de_la_columna(spark):
    cl = qr.classify(frame(spark, {"trip_id": "x", "fare_amount": -5.0}), RULES)
    row = qr.build_rejected_records(cl, "pid").first()
    assert row["rejection_column"] == "fare_amount" and row["original_value"] == '{"fare_amount":"-5.0"}'
    assert row["rejection_stage"] == qr.STAGE and row["technical_reason"] and row["business_reason"]


def test_sospechoso_no_rechazado_se_conserva(spark):
    cl = qr.classify(frame(spark, {"trip_id": "s", "is_suspicious_trip": True,
                                   "suspicion_reasons": ["TIP_OVER_MAX_PCT"]}), RULES)
    assert qr.build_silver(cl).first()["quality_status"] == "VALID_SUSPICIOUS"


def test_metricas_reconcilian(spark):
    df = frame(spark, {"trip_id": "a"}, {"trip_id": "b", "fare_amount": -1.0},
               {"trip_id": "c", "dropoff_location_id": None})
    cl = qr.classify(df, RULES)
    dups = spark.createDataFrame([("yellow", 2023, 1, 2)], "service_type string, year int, month int, duplicate_records long")
    m = qr.build_metrics(cl, dups, "pid").first()
    assert m["total_records"] == 3 + 2            # 3 conservados + 2 duplicados eliminados antes
    assert m["valid_records"] == 1
    assert m["rejected_records"] == 2 + 2         # 2 por reglas + 2 duplicados
    assert m["duplicate_records"] == 2 and m["null_critical_records"] == 1
    assert float(m["quality_percentage"]) == pytest.approx(20.0)
    assert qr.build_silver(cl).count() + 2 == 3   # silver + rechazados por reglas = filas de entrada


def test_gold_columnas_y_conteos(spark):
    cl = qr.classify(frame(spark, {"trip_id": "a"}, {"trip_id": "b", "pickup_location_id": 101},
                           {"trip_id": "c", "fare_amount": -1.0}), RULES)
    silver = qr.build_silver(cl)
    trips = gold.build_gold_trips_clean(silver)
    assert trips.columns == gold.GOLD_TRIPS_COLUMNS and trips.count() == 2
    daily = gold.build_gold_daily_revenue(silver, qr.build_rejected_daily(cl)).first()
    assert daily["total_trips"] == 2 and daily["rejected_records"] == 1
    assert float(daily["quality_percentage"]) == pytest.approx(66.667, abs=0.01)
    assert gold.build_gold_location_performance(silver).count() == 2


def test_outliers_iqr(spark):
    df = frame(spark, *[{"trip_id": str(i), "trip_distance": 1.0 + i % 5} for i in range(100)], {"trip_id": "raro", "trip_distance": 500.0})
    r = qr.build_outliers(df, "pid").filter("variable = 'trip_distance'").first()
    assert r["records"] == 101 and r["high_outliers"] == 1 and r["low_outliers"] == 0 and r["max_value"] == 500.0
