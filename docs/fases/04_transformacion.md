# Fase 4 — Transformación de datos (Byron)

Código: `src/transformations.py`, `run_fase_3_4.py` (`run_transform`), `src/output_control.py`.
Entrada: `bronze/consolidated/<pid>/` · Salida para Matius: `bronze/transformed/<pid>/` (particionado `service_type/year/month`).

## Pasos (en orden)

1. **Nombres** en `snake_case` (`VendorID → vendor_id`, `PULocationID → pu_location_id`). BRONZE ya es canónico, así que normalmente no cambia nada; si dos columnas producen el mismo nombre, se lanza un error.
2. **Timestamps**: se garantiza `TimestampType` (texto → `try_to_timestamp`, entero → epoch). Las filas sin fecha válida se registran en `conversion_issues`.
3. **Linaje**: `year`/`month` = **partición de origen** (contrato del esquema canónico de Santi; se conserva para el partition pruning). También se agregan `partition_year`/`partition_month` (copia explícita para la regla R04), `pickup_year`/`pickup_month`, `process_id` común, `quality_status = PENDING_VALIDATION` y `processing_date`. `ingestion_timestamp` y `source_file` se conservan desde BRONZE.
4. **trip_id**: SHA-256 de `to_json` sobre una **lista explícita de 22 columnas de negocio** (`TRIP_KEY_COLUMNS`), con los NULL serializados. Los timestamps entran como microsegundos epoch (`unix_micros`), así que el resultado no depende de la zona horaria de la sesión. No usa `process_id`, `ingestion_timestamp`, `source_file`, la partición ni valores aleatorios. Se calcula sobre los valores de BRONZE, antes del redondeo.
5. **Importes**: double redondeado a 2 decimales; NaN/∞ → NULL (queda registrado en `conversion_issues`). Los negativos se conservan y se listan en `negative_amount_fields` / `has_negative_amount`.
6. **Campos derivados** (NULL cuando la operación no está definida; nunca 0 inventado):

| Campo | Fórmula |
|---|---|
| trip_duration_minutes | (unix_micros(dropoff) − unix_micros(pickup)) / 60·10⁶ |
| average_speed_mph | trip_distance / (duración/60), solo si duración > 0 y distancia ≥ 0 |
| fare_per_mile | fare_amount / trip_distance, solo si distancia > 0 |
| tip_percentage | tip_amount / base × 100, solo si base > 0. Base configurable: `transformation.tip_percentage_base` (YAML) o `--tip-base` (CLI); por defecto `fare_amount`, **pendiente de confirmación del ingeniero** |
| is_airport_trip | origen **o** destino ∈ {1 Newark, 132 JFK, 138 LaGuardia}; los nulos cuentan como "no aeropuerto" (nunca NULL) |

7. **Sospechas** (se marcan, no se eliminan). `suspicion_reasons` contiene las 9 reglas obligatorias: `DISTANCE_NONPOSITIVE`, `TOTAL_NONPOSITIVE`, `FARE_NEGATIVE`, `DURATION_NONPOSITIVE`, `DURATION_OVER_MAX` (>480), `SPEED_OVER_MAX` (>100 mph), `TIP_OVER_MAX_PCT` (>100 %), `PICKUP_AFTER_DROPOFF` y `PICKUP_IN_FUTURE`. Esta última se mide contra la hora de inicio de la ejecución, la misma para todas las filas. `is_suspicious_trip = size(suspicion_reasons) > 0`. Las reglas adicionales de `business_rules.json` (>60 mph, >50 USD/milla) y `MISSING_TIMESTAMP` van a `review_flags`: son informativas y no cuentan como sospecha.
8. **Duplicados exactos**: mismo `trip_id`, es decir, iguales en las 22 columnas de negocio. Se conserva uno con orden determinista (`source_file, year, month, ingestion_timestamp`). Los demás van a `audit/byron/<pid>/duplicates/` con `duplicate_reason`, `duplicate_of_trip_id` y `duplicate_rank`.
9. **Posibles duplicados**: mismo servicio, proveedor, recogida, llegada, origen y destino, pero distinto `trip_id` (cambia algún importe). Se **conservan** con `is_possible_duplicate = true` para que Matius decida.

## Reconciliación (verificada sobre lo escrito en disco)

`entrada (consolidado) = transformados conservados + duplicados exactos`, global y por servicio (`transformation_summary.json`). Cualquier diferencia se informa en `unexplained_loss` y detiene el proceso con `AssertionError`.

## Salidas en `audit/byron/<pid>/`

`duplicates/`, `conversion_failures/`, `output_schema.json`, `transformation_summary.json`, `suspicious_by_reason.csv`, `explain_transform.txt` y `explain_lectura_matius.txt`.

## Optimización Spark

| Técnica | Dónde / evidencia |
|---|---|
| Column pruning | `ReadSchema` del plan en `explain_lectura_matius.txt` contiene solo las columnas usadas |
| Predicate pushdown | `PushedFilters: [IsNotNull(is_suspicious_trip), EqualTo(is_suspicious_trip,true)]` |
| Partition pruning | `PartitionFilters` sobre `service_type/year/month` (por eso `year`/`month` siguen siendo la partición de origen) |
| Escritura particionada + control de archivos | `output_control.write_partitioned`: ceil(filas/2 M) cubos por partición, `maxRecordsPerFile` → sin archivos diminutos y escritura paralela de particiones grandes |
| Persistencia | Fuera de Databricks `prepare(...)` se persiste (MEMORY_AND_DISK) una vez por servicio; el cómputo serverless no permite `persist` y administra la caché por su cuenta |
| AQE | `spark.sql.adaptive.enabled` + `coalescePartitions` (en `get_spark`) reagrupan las 96 particiones de shuffle |
| Recursos | Cómputo serverless de Databricks (la plataforma asigna los recursos) |

Los tiempos medidos están en `docs/RESULTADOS_FINALES.md`. No se comparó contra una versión sin optimizar, así que no se afirman porcentajes de mejora.
