"""Pruebas de la Fase 4 (Byron) con DataFrames pequenos en el esquema canonico.
Casos obligatorios cubiertos: 9-18 y 21 (ver docs/fases/04_transformacion.md)."""
from datetime import datetime

import pytest
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField, StructType, TimestampType)

from src.transformations import (REQUIRED_OUTPUT_COLUMNS, TRIP_KEY_COLUMNS, convert_timestamps, generate_trip_id,
                                 normalize_column_names, transform)

TYPES = {"string": StringType(), "int": IntegerType(), "double": DoubleType(), "timestamp": TimestampType()}
REF = datetime(2026, 12, 1, 12, 0, 0)

BASE = dict(trip_id=None, service_type="yellow", vendor_id=1, pickup_datetime=datetime(2023, 1, 1, 10, 0),
            dropoff_datetime=datetime(2023, 1, 1, 10, 30), passenger_count=1, trip_distance=10.0,
            pickup_location_id=100, dropoff_location_id=200, rate_code_id=1, payment_type=1, fare_amount=20.0,
            extra_amount=1.0, mta_tax=0.5, sales_tax=None, improvement_surcharge=1.0, tip_amount=4.0,
            tolls_amount=0.0, total_amount=26.5, congestion_surcharge=0.0, airport_fee=None,
            store_and_fwd_flag="N", trip_type=None, year=2023, month=1, source_file="yellow_tripdata_2023-01.parquet",
            ingestion_timestamp=datetime(2026, 12, 1, 9, 0), quality_status="PENDING_VALIDATION",
            process_id="pid_bronze", schema_hash="abc", recovery_category="SCHEMA_OK")


def make_df(spark, canonical, *overrides):
    schema = StructType([StructField(c["name"], TYPES[c["type"]]) for c in canonical["columns"]])
    rows = [tuple({**BASE, **o}[f.name] for f in schema.fields) for o in overrides]
    return spark.createDataFrame(rows, schema)


def run(spark, canonical, limits, *overrides, tip_base="fare_amount", pid="pid_test"):
    kept, dups = transform(make_df(spark, canonical, *overrides), pid, limits, tip_base, REF)
    return kept, dups


def one(spark, canonical, limits, **o):
    kept, _ = run(spark, canonical, limits, o)
    return kept.first()


# ---------------------------------------------------------------- 9. conversion de timestamps
def test_09_conversion_de_timestamps(spark):
    df = spark.createDataFrame([("2023-01-01 10:00:00", "2023-01-01 10:30:00"), ("no-es-fecha", None)],
                               "pickup_datetime string, dropoff_datetime string")
    out = convert_timestamps(df).collect()
    assert out[0].pickup_datetime == datetime(2023, 1, 1, 10, 0) and out[0].conversion_issues == []
    assert out[1].pickup_datetime is None
    assert set(out[1].conversion_issues) == {"PICKUP_DATETIME_NULL", "DROPOFF_DATETIME_NULL"}


def test_09b_normalizacion_de_nombres(spark):
    df = spark.createDataFrame([(1, 2, 3)], "VendorID int, PULocationID int, `Airport fee` int")
    assert normalize_column_names(df).columns == ["vendor_id", "pu_location_id", "airport_fee"]


# ---------------------------------------------------------------- 10-13. metricas derivadas
def test_10_a_13_metricas(spark, canonical, limits):
    x = one(spark, canonical, limits)
    assert x.trip_duration_minutes == 30.0          # 10:00 -> 10:30
    assert x.average_speed_mph == 20.0              # 10 millas / 0.5 h
    assert x.fare_per_mile == 2.0                   # 20 / 10
    assert x.tip_percentage == 20.0                 # 4 / 20 * 100 (base fare_amount)


def test_13b_base_de_propina_configurable(spark, canonical, limits):
    kept, _ = run(spark, canonical, limits, {}, tip_base="total_amount")
    assert kept.first().tip_percentage == pytest.approx(4 / 26.5 * 100)
    with pytest.raises(ValueError):
        run(spark, canonical, limits, {}, tip_base="tolls_amount")


# ---------------------------------------------------------------- 14. divisiones por cero y nulos
@pytest.mark.parametrize("o,campo", [
    (dict(trip_distance=0.0), "fare_per_mile"),
    (dict(fare_amount=0.0, tip_amount=0.0), "tip_percentage"),
    (dict(dropoff_datetime=datetime(2023, 1, 1, 10, 0)), "average_speed_mph"),   # duracion 0
    (dict(dropoff_datetime=None), "trip_duration_minutes"),
    (dict(trip_distance=None), "average_speed_mph"),
])
def test_14_divisiones_por_cero_y_nulos(spark, canonical, limits, o, campo):
    assert getattr(one(spark, canonical, limits, **o), campo) is None


# ---------------------------------------------------------------- 15. identificadores deterministicos
def test_15_trip_id_deterministico(spark, canonical, limits):
    a, _ = run(spark, canonical, limits, {}, pid="ejecucion_1")
    b, _ = run(spark, canonical, limits, dict(process_id="otro", ingestion_timestamp=datetime(2030, 1, 1),
                                              source_file="otro.parquet", schema_hash="zzz"), pid="ejecucion_2")
    ida, idb = a.first().trip_id, b.first().trip_id
    assert ida == idb and len(ida) == 64            # no depende de process_id, ingestion_timestamp ni linaje
    c = one(spark, canonical, limits, fare_amount=20.01)
    assert c.trip_id != ida                          # cambia si cambia un campo del viaje
    assert "process_id" not in TRIP_KEY_COLUMNS and "ingestion_timestamp" not in TRIP_KEY_COLUMNS


def test_15b_trip_id_independiente_de_zona_horaria(spark, canonical):
    df = make_df(spark, canonical, {})
    utc = generate_trip_id(df).first().trip_id
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        ny = generate_trip_id(df).first().trip_id
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")
    assert utc == ny


# ---------------------------------------------------------------- 16. duplicados
def test_16_duplicados_exactos_y_posibles(spark, canonical, limits):
    kept, dups = run(spark, canonical, limits,
                     {}, dict(source_file="z_copia.parquet"),        # duplicado exacto (otro archivo)
                     dict(fare_amount=25.0, total_amount=31.5))       # mismo viaje "parecido": importe distinto
    assert kept.count() == 2 and dups.count() == 1
    d = dups.first()
    assert d.duplicate_reason == "EXACT_DUPLICATE_ALL_TRIP_FIELDS" and d.source_file == "z_copia.parquet"
    assert d.duplicate_of_trip_id in {r.trip_id for r in kept.collect()}
    assert kept.filter("is_possible_duplicate").count() == 2            # marcados, NO eliminados
    assert kept.select("trip_id").distinct().count() == kept.count()


def test_16b_reconciliacion(spark, canonical, limits):
    filas = [{}, {}, {}, dict(trip_distance=3.0), dict(trip_distance=3.0), dict(trip_distance=9.0)]
    kept, dups = run(spark, canonical, limits, *filas)
    assert len(filas) == kept.count() + dups.count() and dups.count() == 3


# ---------------------------------------------------------------- 17. viajes sospechosos
@pytest.mark.parametrize("o,motivo", [
    (dict(trip_distance=0.0), "DISTANCE_NONPOSITIVE"),
    (dict(total_amount=0.0), "TOTAL_NONPOSITIVE"),
    (dict(fare_amount=-5.0), "FARE_NEGATIVE"),
    (dict(dropoff_datetime=datetime(2023, 1, 1, 10, 0)), "DURATION_NONPOSITIVE"),
    (dict(dropoff_datetime=datetime(2023, 1, 1, 18, 1)), "DURATION_OVER_MAX"),      # 481 min
    (dict(trip_distance=60.0, dropoff_datetime=datetime(2023, 1, 1, 10, 20)), "SPEED_OVER_MAX"),  # 180 mph
    (dict(tip_amount=25.0), "TIP_OVER_MAX_PCT"),                                     # 125 %
    (dict(dropoff_datetime=datetime(2023, 1, 1, 9, 0)), "PICKUP_AFTER_DROPOFF"),
    (dict(pickup_datetime=datetime(2027, 1, 1), dropoff_datetime=datetime(2027, 1, 1, 0, 30)), "PICKUP_IN_FUTURE"),
])
def test_17_viajes_sospechosos(spark, canonical, limits, o, motivo):
    x = one(spark, canonical, limits, **o)
    assert x.is_suspicious_trip and motivo in x.suspicion_reasons


def test_17b_viaje_normal_no_sospechoso_y_no_se_elimina(spark, canonical, limits):
    kept, _ = run(spark, canonical, limits, {}, dict(fare_amount=-5.0, trip_distance=2.0))
    assert kept.count() == 2                               # el sospechoso se conserva para Matius
    normal = kept.filter("fare_amount = 20.0").first()
    assert not normal.is_suspicious_trip and normal.suspicion_reasons == []
    neg = kept.filter("fare_amount < 0").first()
    assert neg.has_negative_amount and neg.negative_amount_fields == ["fare_amount"]


# ---------------------------------------------------------------- 18. indicador de aeropuerto
@pytest.mark.parametrize("pu,do,esperado", [(132, 5, True), (5, 138, True), (1, 50, True), (5, 6, False),
                                            (None, None, False), (None, 132, True)])
def test_18_aeropuerto(spark, canonical, limits, pu, do, esperado):
    assert one(spark, canonical, limits, pickup_location_id=pu, dropoff_location_id=do).is_airport_trip is esperado


# ---------------------------------------------------------------- 21. compatibilidad con la entrada de Matius
def test_21_contrato_de_salida_para_matius(spark, canonical, limits):
    kept, _ = run(spark, canonical, limits, dict(pickup_datetime=datetime(2022, 12, 31, 23, 50),
                                                 dropoff_datetime=datetime(2023, 1, 1, 0, 10)))
    faltan = [c for c in REQUIRED_OUTPUT_COLUMNS if c not in kept.columns]
    assert not faltan, faltan
    x = kept.first()
    assert (x.year, x.month) == (2023, 1)                   # particion de origen (contrato canonico)
    assert (x.pickup_year, x.pickup_month) == (2022, 12)    # permite a Matius aplicar R04
    assert (x.partition_year, x.partition_month) == (2023, 1)
    assert x.quality_status == "PENDING_VALIDATION" and x.process_id == "pid_test"
    assert x.processing_date is not None and x.ingestion_timestamp == datetime(2026, 12, 1, 9, 0)
    for campo in ("trip_duration_minutes", "average_speed_mph", "fare_per_mile", "tip_percentage",
                  "is_airport_trip", "is_suspicious_trip", "processing_date", "trip_id", "year", "month",
                  "service_type", "source_file", "ingestion_timestamp", "quality_status"):
        assert campo in kept.columns


# ---------------------------------------------------------------- regresion: 0 duplicados (datos reales)
def test_16c_salida_vacia_se_puede_releer(spark, canonical, limits, tmp_path):
    from src.output_control import write_partitioned
    _, dups = run(spark, canonical, limits, {}, dict(trip_distance=3.0))     # sin duplicados
    cfg = {"spark": {"max_records_per_file": 1000}}
    assert write_partitioned(dups, tmp_path / "d", ["service_type", "year", "month"], cfg) == 0
    leido = spark.read.parquet(str(tmp_path / "d"))
    assert leido.count() == 0 and "duplicate_reason" in leido.columns
