"""Fases 3-4 (Byron) - Escritura particionada con control del numero de archivos de salida.

Problema: repartition(service_type, year, month) deja cada particion en UNA sola tarea (FHVHV 2023-01 = 18,5 M
filas escritas por un unico hilo), y repartition(n) sin clave genera n archivos pequenos en cada particion.
Solucion: se cuentan las filas por particion y cada una se reparte en ceil(filas / objetivo) cubos
(hash estable de una columna), de modo que:
  * cada archivo tiene como maximo ~target_rows_per_file filas (sin archivos diminutos en green),
  * las particiones grandes se escriben en paralelo.
La escritura usa sobrescritura ESTATICA del directorio de destino (que ya es propio del process_id):
re-ejecutar el mismo process_id reemplaza la salida completa y nunca duplica registros.
"""
import math
from pathlib import Path

from pyspark.sql import functions as F

from src.utils import to_posix


def write_partitioned(df, dest, partition_cols, cfg, hash_col=None, target_rows=None, mode="overwrite"):
    target = int(target_rows or cfg.get("transformation", {}).get("target_rows_per_file")
                 or cfg["spark"]["max_records_per_file"])
    counts = df.groupBy(*partition_cols).count().collect()
    if not counts and mode == "append":
        return 0
    if not counts:
        # Salida vacia (p. ej. 0 duplicados): partitionBy no escribiria ningun archivo y la relectura fallaria.
        # Se escribe un unico Parquet vacio que conserva el esquema (las columnas de particion como columnas).
        df.limit(0).coalesce(1).write.mode("overwrite").parquet(to_posix(dest))
        return 0
    # Numero de cubos por particion (literal pequeno: una entrada por servicio/anio/mes)
    expr = None
    for row in counts:
        n = max(1, math.ceil(row["count"] / target))
        cond = reduce_and([(F.col(c) == row[c]) if row[c] is not None else F.col(c).isNull()
                           for c in partition_cols])
        expr = F.when(cond, F.lit(n)) if expr is None else expr.when(cond, F.lit(n))
    total_buckets = sum(max(1, math.ceil(r["count"] / target)) for r in counts)
    # Hash determinista (mismo resultado en reintentos de tareas y entre ejecuciones)
    key = [F.col(hash_col)] if hash_col and hash_col in df.columns else [F.col(f"`{c}`") for c in df.columns]
    bucket = F.pmod(F.xxhash64(*key), expr.otherwise(F.lit(1)))
    (df.withColumn("__bucket", bucket)
       .repartition(total_buckets, *partition_cols, "__bucket")
       .drop("__bucket")
       .write.mode(mode)
       .option("partitionOverwriteMode", "static")
       .option("maxRecordsPerFile", target)
       .partitionBy(*partition_cols)
       .parquet(to_posix(dest)))
    return len(list(Path(dest).rglob("*.parquet")))


def reduce_and(conds):
    out = conds[0]
    for c in conds[1:]:
        out = out & c
    return out
