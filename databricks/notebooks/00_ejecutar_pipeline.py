# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Ejecutar el pipeline en Databricks
# MAGIC
# MAGIC Ejecuta las fases del ETL en el cómputo **serverless** de Databricks con el mismo código de `src/` que la
# MAGIC versión local. Las capas se escriben en el Volume `workspace.nyc_taxi.lakehouse` y la carga final son tablas
# MAGIC Delta en `workspace.nyc_taxi`.
# MAGIC
# MAGIC | Parámetro | Valores |
# MAGIC |---|---|
# MAGIC | `paso` | `todo`, `traer`, `fase_1_2`, `fase_3`, `fase_4`, `fase_5`, `fase_6`, `fase_7` |
# MAGIC | `process_id` | vacío = uno nuevo (solo con `todo`, `traer` o `fase_1_2`); en los demás pasos, el de la ejecución a continuar |
# MAGIC
# MAGIC Los notebooks 01 a 05 **no reprocesan**: leen lo que este notebook deja guardado.

# COMMAND ----------

dbutils.widgets.text("paso", "todo")
dbutils.widgets.text("process_id", "")

# COMMAND ----------

import json
import os
import shutil
import sys
import time
from pathlib import Path

# El codigo del proyecto esta junto a esta carpeta: ETL_NYC_Taxi/proyecto
PROYECTO = str(Path(os.getcwd()).parent / "proyecto")
os.chdir(PROYECTO)
if PROYECTO not in sys.path:
    sys.path.insert(0, PROYECTO)

CFG = "config/etl_config_databricks.yaml"
from src.utils import load_config, new_process_id  # noqa: E402

cfg = load_config(CFG)
BASE = cfg["resolved"]["base"]
paso = dbutils.widgets.get("paso").strip()
pid = dbutils.widgets.get("process_id").strip() or None
if pid is None:
    if paso not in ("todo", "traer", "fase_1_2"):
        raise ValueError("Indique process_id para continuar una ejecucion")
    pid = new_process_id()
print(f"paso={paso} · process_id={pid} · capas en {BASE}")

# COMMAND ----------

PASOS = ["traer", "fase_1_2", "fase_3", "fase_4", "fase_5", "fase_6", "fase_7"]
tiempos = {}


def guardar_log():
    """Copia el log del computo (disco temporal) al Volume para que quede como evidencia."""
    origen = Path(cfg["resolved"]["logs"])
    destino = Path(BASE) / "logs"
    destino.mkdir(parents=True, exist_ok=True)
    for f in origen.glob(f"etl_{pid}*.log"):
        shutil.copyfile(f, destino / f.name)


def ejecutar(nombre):
    args = ["--config", CFG, "--process-id", pid]
    t = time.time()
    if nombre == "traer":
        from src.databricks_volume import sync
        filas = sync(cfg)
        print(f"{len(filas)} archivos en RAW · {sum(r['bytes'] for r in filas) / 2**30:.2f} GB")
    elif nombre == "fase_1_2":
        import run_fase_1_2
        run_fase_1_2.main(args)
    elif nombre in ("fase_3", "fase_4"):
        import run_fase_3_4
        run_fase_3_4.main(args + ["--phase", nombre[-1]])
    else:
        import run_fase_5_7
        pasos = {"fase_5": "calidad", "fase_6": "gold", "fase_7": "carga,verificacion"}[nombre]
        run_fase_5_7.main(args + ["--pasos", pasos])
    tiempos[nombre] = round(time.time() - t, 1)
    guardar_log()
    print(f"--> {nombre} terminado en {tiempos[nombre] / 60:.1f} min")


for nombre in (PASOS if paso == "todo" else [paso]):
    ejecutar(nombre)

# COMMAND ----------

# Tiempos de esta ejecucion (se acumulan en el Volume para el reporte del notebook 05)
reg = Path(BASE) / "audit" / "tiempos_databricks.json"
datos = json.loads(reg.read_text()) if reg.exists() else {}
datos.setdefault(pid, {}).update(tiempos)
reg.write_text(json.dumps(datos, indent=2))
dbutils.notebook.exit(json.dumps({"process_id": pid, "tiempos_seg": tiempos}))
