# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Pruebas automáticas del código (pytest)
# MAGIC
# MAGIC Ejecuta las pruebas de `proyecto/tests` en el cómputo serverless, con la misma sesión Spark del pipeline.
# MAGIC Cubren la lectura segura y la cuarentena (Fase 3), la transformación (Fase 4), las reglas de calidad y GOLD
# MAGIC (Fases 5–6) y la copia desde el Volume de origen. Los archivos temporales de las pruebas se escriben en
# MAGIC `lakehouse/_pytest` y se borran al terminar.

# COMMAND ----------

# MAGIC %pip install -q pytest

# COMMAND ----------

import os
import shutil
import sys
from pathlib import Path

import pytest

ROOT = Path.cwd().parent / "proyecto"
os.chdir(ROOT)
sys.path.insert(0, str(ROOT))
sys.dont_write_bytecode = True
TMP = "/Volumes/workspace/nyc_taxi/lakehouse/_pytest"

try:
    codigo = pytest.main(["-q", "-p", "no:cacheprovider", "--assert=plain", f"--basetemp={TMP}",
                          "tests/test_corrupt_file_recovery.py", "tests/test_transformations.py",
                          "tests/test_quality_rules.py", "tests/test_databricks_volume.py"])
finally:
    shutil.rmtree(TMP, ignore_errors=True)
print("Resultado:", "todas las pruebas pasan" if codigo == 0 else f"hay fallos (codigo {codigo})")
assert codigo == 0
