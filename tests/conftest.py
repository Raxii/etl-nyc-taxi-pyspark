import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession
    from src.utils import IN_DATABRICKS
    if IN_DATABRICKS:
        # Notebook de Databricks: se usa la sesion serverless existente (no se crea ni se detiene)
        s = SparkSession.builder.getOrCreate()
        for k, v in (("spark.sql.shuffle.partitions", "2"), ("spark.sql.session.timeZone", "UTC"),
                     ("spark.sql.files.ignoreCorruptFiles", "false"), ("spark.sql.legacy.parquet.nanosAsLong", "true")):
            try:
                s.conf.set(k, v)
            except Exception:  # noqa: BLE001 - opcion no disponible en serverless
                pass
        yield s
        return
    s = (SparkSession.builder.master("local[2]").appName("tests_fases_3_4")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.files.ignoreCorruptFiles", "false")
         .config("spark.sql.legacy.parquet.nanosAsLong", "true")
         .config("spark.ui.enabled", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("FATAL")
    yield s
    s.stop()


@pytest.fixture(scope="session")
def limits():
    from src.utils import load_json
    return load_json(ROOT / "metadata" / "business_rules.json")["limits"]


@pytest.fixture(scope="session")
def canonical():
    from src.utils import load_json
    return load_json(ROOT / "metadata" / "canonical_schema_trips.json")
