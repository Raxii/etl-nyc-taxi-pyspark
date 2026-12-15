# Fases 5 a 7: calidad, GOLD y carga en tablas Delta (Matius)

En este documento `lakehouse/` es el Volume `/Volumes/workspace/nyc_taxi/lakehouse` y las tablas quedan en el
catálogo `workspace`, esquema `nyc_taxi` (Unity Catalog).

## Archivos
| Archivo | Qué hace |
|---|---|
| `run_fase_5_7.py` | Ejecuta calidad → GOLD → carga → consultas. Acepta `--config`, `--process-id` y `--pasos` |
| `src/quality_rules.py` | Reglas R01 a R09, SILVER, rechazados y métricas de calidad |
| `src/gold_aggregations.py` | `gold_trips_clean`, `gold_daily_revenue`, `gold_location_performance` |
| `src/load_delta.py` | Carga idempotente en tablas Delta, huella de control, bitácora y consultas de validación |
| `sql/validation_queries.sql` | Las tres consultas obligatorias del caso |
| `tests/test_quality_rules.py` | Pruebas de las reglas y de GOLD |

## Cómo se ejecuta
Son los pasos `fase_5`, `fase_6` y `fase_7` del notebook `databricks/notebooks/00_ejecutar_pipeline` (y las
tareas del mismo nombre en el Job). Cada uno llama a `run_fase_5_7.main()` con `--pasos calidad`, `--pasos gold`
o `--pasos carga,verificacion` y el mismo `process_id` de las fases anteriores. El notebook
`04_carga_tablas_delta` revisa la carga y `05_reporte_calidad_conclusiones` resume la calidad.

## Salidas (todas con el mismo process_id)
- `lakehouse/silver/<pid>/`: viajes válidos, particionados por servicio, año y mes.
- `lakehouse/quarantine/rejected/<pid>/`: `quality_rejected_records`, una fila por viaje, regla y columna. Incluye
  los duplicados R09 de la transformación.
- `lakehouse/audit/quality/<pid>/`: métricas, rechazados por día y `quality_summary.json` (reconciliación).
- `lakehouse/gold/<pid>/`: las tres tablas GOLD en Parquet.
- Tablas Delta en `workspace.nyc_taxi`: `gold_trips_clean` (particionada por `service_type`, ordenada con
  `ZORDER BY pickup_datetime`), `gold_daily_revenue`, `gold_location_performance`, `quality_rejected_records`,
  `quality_metrics_summary`, `audit_file_inventory` y la bitácora `etl_run_log`.
- `lakehouse/audit/evidencias/consultas_validacion_<pid>.txt`: resultado de las tres consultas obligatorias.

## Reglas (de `metadata/business_rules.json`)
Rechazan: R01 nulos críticos, R02 fecha invertida, R03 fecha futura, R04 fuera de partición, R05 monto negativo
(tarifa, total o propina), R06 distancia ≤ 0, R07 duración ≤ 0 o > 480 min, R08 velocidad > 100 mph y R09
duplicado técnico (ya eliminado en la transformación; se registra sin contarlo dos veces).
Se conservan con `quality_status = VALID_SUSPICIOUS` los viajes con marcas de revisión que no incumplen ninguna
regla (por ejemplo, total = 0 o propina > 100 %).

## Idempotencia y auditoría
- Cada tabla se reemplaza completa (`overwrite` de Delta): es una sola transacción por tabla y nunca quedan
  estados intermedios visibles. Repetir la carga no duplica filas.
- Delta no exige claves primarias, así que después de cargar `gold_trips_clean` se comprueba que `trip_id` sea
  único y no nulo; si no lo fuera, la carga falla.
- Se calcula una huella (filas y suma de control con `DECIMAL` por tabla) y se compara con la de la ejecución
  anterior guardada en `etl_run_log`. Una segunda carga da la misma huella.
- Cada ejecución tiene un `run_id` único (`etl_run_log`) y registra sus pasos en `lakehouse/audit/process_log`
  (FASE_5, FASE_6, FASE_7).

## Limitaciones
- El reemplazo es atómico por tabla, no entre las seis tablas; si una carga falla a medias, se vuelve a ejecutar
  y converge al mismo resultado.
- `rejected_records` de `gold_daily_revenue` cuenta solo rechazos con fecha de recogida; los duplicados R09 y los
  nulos de fecha no tienen día.
