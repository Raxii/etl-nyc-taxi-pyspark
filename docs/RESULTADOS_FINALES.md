# Resultados finales en Databricks: 7 fases con los 11 archivos del caso

Ejecución de referencia: 10 de diciembre de 2026 · process_id `20261210_222358_c072d327` · cómputo serverless.
Capas en el Volume `workspace.nyc_taxi.lakehouse`; tablas Delta en `workspace.nyc_taxi`.

## Cifras

| Concepto | yellow | green | fhvhv | Total |
|---|---:|---:|---:|---:|
| Archivos | 8 | 2 | 1 | **11** |
| Viajes leídos | 25.890.876 | 133.020 | 18.479.031 | **44.502.927** |
| Duplicados exactos eliminados | 12.949 | 0 | 0 | **12.949** |
| Rechazados por R01 a R08 | 535.677 | 7.215 | 16.873 | **559.765** |
| Válidos (SILVER y `gold_trips_clean`) | 25.342.250 | 125.805 | 18.462.158 | **43.930.213** |

Válidos + rechazados + duplicados = 43.930.213 + 559.765 + 12.949 = 44.502.927. Calidad total: **98,713 %**
(mínimo configurado: 90 %).

- Todos los duplicados exactos están en `yellow_tripdata_2020-01.parquet`.
- Viajes sospechosos marcados: 596.450. Solo se rechazan los que además incumplen una regla.
- Viajes de aeropuerto: 3.686.626.
- GOLD: 43.930.213 viajes, 385 filas de ingresos por día y 108.346 combinaciones de zonas.
- `quality_rejected_records`: 779.316 filas (una por viaje, regla y columna). `audit_file_inventory`: 45 archivos.

## Archivos de prueba y cuarentena

Se evaluaron 45 archivos: los 11 de viajes y 34 de prueba (27 de Apache Parquet Testing y 7 controles sintéticos).
Quedan **26 en cuarentena** (22 de Apache y 4 sintéticos) y las 7 categorías del caso están representadas.

| Control que los detiene | Archivos |
|---|---:|
| Verificación física (`FILE_CHECK`) | 3 |
| Metadatos en Spark (`SPARK_METADATA`) | 2 |
| Lectura de datos en Spark (`SPARK_DATA`) | 6 |
| Validación cruzada Spark frente a PyArrow (`CROSS_VALIDATION`) | 1 |
| Decodificación semántica (`SEMANTIC_DECODE`) | 14 |

Por categoría: 15 de formato no soportado, 5 de metadatos corruptos, 5 de recuperación parcial y 1 vacío. Cinco
archivos de Apache se certificaron legibles.

Durante el desarrollo local (Spark 3.5.3) eran 27 en cuarentena. La diferencia viene de los lectores de
Databricks y está explicada en [fases/03_recuperacion_cuarentena.md](fases/03_recuperacion_cuarentena.md).

## Tiempos medidos (notebook `00_ejecutar_pipeline`, paso `todo`)

| Paso | Tiempo |
|---|---:|
| Fases 1 y 2 | 2,9 min |
| Fase 3 | 1,6 min |
| Fase 4 | 4,1 min |
| Fase 5 | 1,1 min |
| Fase 6 | 0,5 min |
| Fase 7 | 1,4 min |
| **Total de las fases** | **11,5 min** |

El Job completo (8 tareas encadenadas, incluido el arranque de cada tarea) tardó 13,2 minutos, con las 8 tareas correctas al primer intento.

## Comprobaciones

| Comprobación | Resultado |
|---|---|
| Archivos del Volume de origen copiados a RAW sin cambios (tamaño comprobado, SHA-256 registrado) | 11 de 11 |
| Validaciones de los notebooks 01 a 05 | 33 de 33 (6, 7, 8, 5 y 7) |
| Carga idempotente: segunda carga con la misma huella (filas y sumas `DECIMAL`) | Sí, 5 de 5 en el notebook 04 |
| `trip_id` único y no nulo en `gold_trips_clean` | Sí |
| Job "ETL NYC Taxi - pipeline completo" | 8 de 8 tareas correctas |
| Pruebas automáticas (notebook `06_pruebas`, `pytest`) | 82 de 82 |

## Decisiones técnicas
- **Todo dentro de Databricks.** El mismo código de `src/` corre como tareas de un Job en cómputo serverless; las
  capas viven en un Volume y la carga final son tablas Delta de Unity Catalog, consultables con SQL desde el
  SQL warehouse, los notebooks y el dashboard.
- **Transformación por servicio.** `trip_id` y las claves de duplicados incluyen el servicio, así que el resultado
  es el mismo que al procesarlos juntos y se usa menos memoria.
- **Carga atómica por tabla.** Cada tabla Delta se reemplaza en una sola transacción; después se comprueba la
  unicidad de `trip_id` y se optimiza `gold_trips_clean` con `ZORDER BY pickup_datetime`.
- **Sin Pandas en el procesamiento.** Solo se usa para registros pequeños de cuarentena y para mostrar tablas ya
  agregadas por Spark.

## Limitaciones
- **Importes sin máximo.** Las reglas rechazan importes negativos, pero no los excesivos. Tres viajes válidos
  superan los 2.000 dólares; uno de 3,3 millas figura con 401.095,62. El análisis de valores atípicos los detecta.
  El equipo decidió conservarlos: el caso no fija un importe máximo y se prefirió no descartar viajes por un
  límite propio.
- **Porcentaje de propina** calculado sobre `fare_amount`; falta confirmarlo con el ingeniero.
- **Importes negativos** rechazados según R05, aunque algunos pueden ser devoluciones.
- **Edición gratuita de Databricks.** El cómputo serverless no permite `persist` ni varias opciones de Spark;
  el código las omite cuando detecta Databricks.
