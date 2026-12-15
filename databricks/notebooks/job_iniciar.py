# Databricks notebook source
# MAGIC %md
# MAGIC # Inicio del job · fija el `process_id`
# MAGIC
# MAGIC Primera tarea del job **ETL NYC Taxi - pipeline completo**. Decide el `process_id` que comparten las siete
# MAGIC fases y lo pasa a las demás tareas como *task value*:
# MAGIC
# MAGIC - si el parámetro `process_id` del job trae un valor, se reutiliza (repetir la ejecución reemplaza las salidas
# MAGIC   de ese identificador y no duplica datos);
# MAGIC - si está vacío, se crea uno nuevo con la fecha, la hora y 8 caracteres aleatorios.

# COMMAND ----------

import os
import sys
from pathlib import Path

dbutils.widgets.text("process_id", "")
PROYECTO = str(Path(os.getcwd()).parent / "proyecto")
sys.path.insert(0, PROYECTO)
from src.utils import new_process_id  # noqa: E402

pid = dbutils.widgets.get("process_id").strip() or new_process_id()
dbutils.jobs.taskValues.set(key="process_id", value=pid)
print("process_id de esta ejecución:", pid)
