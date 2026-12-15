# Fases 1 y 2 — Extracción, inventario, diagnóstico de esquemas y capa bronze

**Responsable:** Santiago · **Proyecto:** ETL Spark Parquet Advanced (NYC TLC) · **Materia:** 36588 Modelado Avanzado de Base de Datos

## 1. Alcance

En estas fases se implementó la infraestructura del entorno, la descarga automatizada de los insumos, la organización de la capa RAW, la extracción con Spark, el inventario técnico de archivos, el diagnóstico y la comparación de esquemas, la matriz de homologación, el esquema canónico y la capa BRONZE inicial. Los archivos que no pudieron leerse se entregan a la Fase 3 con su evidencia técnica y una categoría preliminar.

## 2. Entorno

Todo se ejecuta en **Databricks** (cómputo *serverless*, Python 3.11, PySpark; Pandas no se usa como motor).
Los originales están en el Volume `/Volumes/workspace/nyc_taxi/archivos` y todas las capas se escriben en el
Volume `/Volumes/workspace/nyc_taxi/lakehouse`. En este documento `lakehouse/` se refiere a ese Volume.

## 3. Ejecución

Las Fases 1 y 2 son los pasos `traer` y `fase_1_2` del notebook `databricks/notebooks/00_ejecutar_pipeline`
(o las tareas del mismo nombre en el Job). Ese notebook llama a `run_fase_1_2.main()` con
`config/etl_config_databricks.yaml`. Los notebooks `01_extraccion` y `02_diagnostico_reconstruccion` muestran los
resultados paso a paso, con explicación y validaciones.

## 4. Fase 1 — Extracción

### 4.1 Organización de RAW
Los archivos se guardan sin modificación en `lakehouse/raw/<servicio>/year=AAAA/month=MM/`. Se incluyeron las carpetas de 2020, 2021 y 2022, que la estructura del enunciado omite pero que sí aparecen en la lista de archivos mínimos. Los archivos dañados se ubican en `lakehouse/raw/bad_parquet/apache_parquet_testing/`.

Además de los archivos del repositorio oficial, se generaron dos archivos de control: `empty_file.parquet` (0 bytes) y `csv_disfrazado.parquet` (un CSV con extensión `.parquet`). Con ellos se cubren las categorías `NOT_RECOVERABLE_EMPTY_FILE` y `NOT_RECOVERABLE_UNSUPPORTED_FORMAT`, que el repositorio no contiene.

### 4.2 Lectura individual y detección de fallos
Cada archivo se lee por separado dentro de un bloque `try/except`, de modo que un archivo dañado nunca detiene el proceso:

| Verificación | Estado resultante | Etapa |
|---|---|---|
| Tamaño 0 bytes (sin invocar Spark) | `EMPTY_FILE` | FILE_CHECK |
| Bytes mágicos `PAR1` ausentes al inicio o al final | `READ_FAILED_NOT_PARQUET` | READ_METADATA |
| `spark.read.parquet` o `count()` fallan (footer ilegible) | `READ_FAILED_METADATA` | READ_METADATA / COUNT_RECORDS |
| Lectura completa con `write.format("noop")` falla (páginas dañadas) | `READ_FAILED_DATA` | FULL_SCAN |
| Lectura correcta sin registros | `READ_OK_EMPTY` | — |
| Lectura correcta | `READ_OK` | — |

La lectura completa (`noop`) se aplica a archivos de hasta 64 MB (parámetro `deep_scan_max_mb`). En los archivos más grandes, las páginas se decodifican igualmente durante la escritura de bronze, y cualquier fallo allí también se registra.

`spark.sql.files.ignoreCorruptFiles=false` obliga a que todo archivo corrupto lance una excepción que se registra; nunca se omite en silencio.

### 4.3 Inventario `audit_file_inventory`
Contiene los 14 campos obligatorios: `process_id`, `source_system`, `service_type`, `file_name`, `file_path`, `file_size_mb`, `partition_year`, `partition_month`, `read_status`, `record_count`, `column_count`, `schema_hash`, `error_message` y `processed_at`.

Se agregaron cinco campos de trazabilidad: `error_type`, `error_stage`, `magic_bytes_ok`, `full_scan_done` y `schema_json`.

El `schema_hash` es el SHA-256 (16 caracteres) de la secuencia `nombre:tipo` de las columnas. Dos archivos con el mismo hash tienen exactamente el mismo esquema físico.

| Salida | Contenido |
|---|---|
| `lakehouse/audit/audit_file_inventory/process_id=…` | Histórico, una partición por ejecución |
| `lakehouse/audit/audit_file_inventory_latest/` | Foto de la última ejecución (la Fase 7 la carga como tabla Delta) |
| `lakehouse/audit/audit_file_inventory_latest.csv` | La misma foto en CSV, para revisión rápida |

### 4.4 Lectura de carpetas particionadas completas
Cada servicio se lee también como una tabla particionada completa (`basePath`). En las pruebas, la carpeta yellow falló con `SchemaColumnConvertNotSupportedException: column: [VendorID], physicalType: INT32, logicalType: bigint`. Esta evidencia queda en `lakehouse/audit/folder_read_check` y justifica la estrategia de la Fase 2: leer archivo por archivo y homologar, en lugar de leer la carpeta completa con un único esquema.

## 5. Fase 2 — Diagnóstico y reconstrucción

### 5.1 Comparación contra el esquema esperado
Cada columna de `metadata/expected_schema_<servicio>.json` se busca en el archivo real, primero por nombre exacto y luego sin distinguir mayúsculas o por un alias documentado. El resultado (`lakehouse/audit/schema_diagnosis`) asigna a cada columna uno de estos diagnósticos:

| Diagnóstico | Significado | Acción |
|---|---|---|
| `OK` | Nombre y tipo coinciden | Ninguna |
| `MISSING` | La columna no existe en el archivo | Se agrega como NULL tipado |
| `EXTRA_UNDOCUMENTED` | Columna no documentada en el esquema esperado | Se conserva en raw y no pasa al canónico |
| `RENAMED_EQUIVALENT` | Mismo concepto con otro nombre (ej. `Airport_fee`) | Se mapea al nombre canónico |
| `TYPE_COMPATIBLE` | Ensanchamiento sin pérdida (int32→int64→double) | Conversión directa |
| `TYPE_MISMATCH` | Tipos incompatibles (ej. timestamp guardado como INT64) | Conversión controlada con `try_cast` |

Con esos diagnósticos, cada archivo recibe una categoría de recuperación: `RECUPERABLE_MISSING_COLUMNS`, `RECUPERABLE_TYPE_CASTING`, `RECUPERABLE_SCHEMA_MISMATCH` o `SCHEMA_OK` (en `lakehouse/audit/schema_file_status`).

### 5.2 Matriz de homologación

| Concepto canónico | Yellow | Green | FHVHV | Justificación |
|---|---|---|---|---|
| pickup_datetime | tpep_pickup_datetime | lpep_pickup_datetime | pickup_datetime | Mismo evento; el prefijo identifica el sistema del proveedor |
| dropoff_datetime | tpep_dropoff_datetime | lpep_dropoff_datetime | dropoff_datetime | Ídem |
| vendor_id | VendorID | VendorID | número de hvfhs_license_num (HV0003→3) | FHVHV identifica a la empresa por licencia |
| passenger_count | passenger_count | passenger_count | NULL | FHVHV no publica número de pasajeros |
| trip_distance | trip_distance | trip_distance | trip_miles | Ambos en millas |
| pickup / dropoff_location_id | PULocationID / DOLocationID | PULocationID / DOLocationID | PULocationID / DOLocationID | Mismas zonas TLC |
| payment_type | payment_type | payment_type | NULL | FHVHV no publica el medio de pago |
| fare_amount | fare_amount | fare_amount | base_passenger_fare | Tarifa base antes de recargos |
| extra_amount | extra | extra | bcf | Recargo adicional (Black Car Fund en FHVHV) |
| mta_tax | mta_tax | mta_tax | NULL | Impuesto propio de taxis; FHVHV tiene otro impuesto |
| sales_tax (enriquecida) | NULL | NULL | sales_tax | Se conserva aparte para no mezclarlo con mta_tax |
| tip_amount | tip_amount | tip_amount | tips | Propina |
| tolls_amount | tolls_amount | tolls_amount | tolls | Peajes |
| total_amount | total_amount | total_amount | base_passenger_fare + tolls + bcf + sales_tax + congestion_surcharge + airport_fee + tips | Se usa la misma definición que yellow/green (todo lo que paga el pasajero, propina incluida) para que los ingresos sean comparables |
| airport_fee | airport_fee / Airport_fee | NULL | airport_fee | El nombre cambia de mayúscula entre meses de yellow |
| service_type | 'yellow' | 'green' | 'fhvhv' | Literal por origen |

**Decisión sobre `total_amount` en FHVHV.** El enunciado sugiere `base_passenger_fare + tolls + sales_tax`. Sin embargo, el `total_amount` de yellow y green sí incluye propina, recargo por congestión y tarifa de aeropuerto. Si FHVHV usara la fórmula reducida, sus ingresos aparecerían subestimados en `gold_daily_revenue`. Por eso se adoptó la fórmula completa. Cambiarla solo requiere editar `canonical_schema_trips.json`.

### 5.3 Esquema canónico (capa bronze)
Contiene las 23 columnas mínimas del enunciado más siete columnas de enriquecimiento y linaje: `rate_code_id`, `sales_tax`, `improvement_surcharge`, `store_and_fwd_flag`, `trip_type`, `process_id`, `schema_hash` y `recovery_category`. Se escribe en `lakehouse/bronze/trips/` particionado por `service_type/year/month`.

- `year` y `month` provienen de la partición del archivo, no de la fecha del viaje. Esto permite que la Fase 5 valide la consistencia entre partición y fecha real.
- `trip_id` queda en NULL: lo genera la Fase 4.
- `quality_status` se inicializa en `PENDING_VALIDATION`.
- Bronze **no descarta registros**: `rows_in = rows_out`. Los valores que no pudieron convertirse quedan en NULL y se cuentan en `cast_failures`.

### 5.4 Conversión de tipos con manejo de errores
- Números: `try_cast(col AS int|double)`. Un valor no convertible queda en NULL en lugar de abortar el proceso.
- Timestamps INT64: se activó `spark.sql.legacy.parquet.nanosAsLong`. La unidad (ns, µs, ms o s) se detecta por magnitud y se convierte con `timestamp_micros`, `timestamp_millis` o `timestamp_seconds`.
- La sesión usa zona horaria `UTC`. Así se conserva la hora local de Nueva York tal como viene en el archivo, sin desplazamientos.

## 6. Optimización Spark

| Técnica | Implementación | Evidencia |
|---|---|---|
| Esquema explícito, sin `inferSchema` | Esquemas esperado y canónico en JSON; `mergeSchema=false` | `metadata/*.json` |
| Lectura selectiva de columnas | La proyección al canónico solo lee las columnas mapeadas | `ReadSchema` en `logs/explain_bronze_pruning_pushdown.txt` |
| Predicate pushdown | `parquet.filterPushdown=true`; `sortWithinPartitions(pickup_datetime)` mejora las estadísticas min/max | `PushedFilters: [GreaterThan(trip_distance,10.0)]` |
| Partition pruning | Bronze particionado por `service_type/year/month` | `PartitionFilters: [(service_type = yellow), (year = 2023), (month = 1)]` |
| Escritura particionada | `partitionBy(service_type, year, month)` | `lakehouse/bronze/trips/service_type=…/year=…/month=…` |
| Control de archivos de salida / archivos pequeños | `coalesce(ceil(MB/128))` + `maxRecordsPerFile` | Un archivo por partición en datos de prueba |
| Pocas particiones de shuffle + AQE | `shuffle.partitions=96`, `adaptive.enabled=true` | `config/etl_config_databricks.yaml` |
| Idempotencia | `partitionOverwriteMode=dynamic` + auditoría particionada por `process_id` | Prueba "Bronze sin duplicar tras 2 ejecuciones" |
| Análisis de planes | `explain(mode="formatted")` guardado en `logs/` | `logs/explain_bronze_pruning_pushdown.txt` |

## 7. Idempotencia, configuración y process_id
- **`process_id`**: se genera uno único por ejecución, `AAAAMMDD_HHMMSS_<8 hex>`, o se fija con `--process-id`.
- **Configuración externa**: todos los parámetros están en `config/etl_config_databricks.yaml`.
- **Re-ejecución sin duplicados**:
  - Bronze reemplaza solo las particiones procesadas.
  - Las tablas de auditoría guardan una partición por `process_id` (histórico) y una versión `_latest`.
  - La descarga omite los archivos que ya existen con el mismo tamaño.

## 8. Resultados de las pruebas (datos de prueba sintéticos)

| Prueba | Resultado |
|---|---|
| Inventario con los 14 campos obligatorios | OK |
| 11 archivos TLC leídos | OK |
| Archivos dañados registrados con su excepción | OK (9 con error, 0 detenciones) |
| Archivo vacío y CSV disfrazado detectados | OK |
| Columnas renombradas (`Airport_fee`) y faltantes (`airport_fee` en 2020) detectadas | OK |
| Bronze conserva todas las filas | OK (24 050 = 24 050) |
| Bronze sin duplicar tras 2 ejecuciones | OK |
| Timestamps en nanosegundos convertidos | OK |
| `total_amount` de FHVHV reconstruido | OK |
| Entrega a Fase 3 con categoría preliminar | OK (29 archivos) |

Resultado de los archivos reales de Apache Parquet Testing con Spark 3.5.3:
- 2 con tipo no soportado `TIME(MILLIS)`;
- 1 con metadatos Thrift corruptos (PARQUET-1481);
- 4 con páginas dañadas (EOF / niveles inconsistentes);
- 1 válido sin registros;
- 19 legibles. Los archivos de `variants/` se leen porque Spark 3.5 no interpreta el tipo Variant: su contenido es binario.

> Las cifras de esta sección corresponden a datos sintéticos que reproducen las diferencias reales de esquema de TLC. Al ejecutar con los 11 archivos reales deben actualizarse con los valores del inventario.

## 9. Entrega a la Fase 3 (Byron)

| Tabla / carpeta | Uso en la Fase 3 |
|---|---|
| `lakehouse/bronze/trips/` | Datos homologados de los archivos legibles (punto de partida de la Fase 4) |
| `lakehouse/audit/handoff_fase3_archivos_pendientes_latest/` | Archivos no homologados con `read_status`, excepción, etapa, categoría preliminar y acción sugerida |
| `lakehouse/audit/audit_file_inventory_latest/` | Inventario completo |
| `lakehouse/audit/schema_file_status/` | Categoría de recuperación de cada archivo TLC |

Categorías preliminares entregadas:
- `NOT_RECOVERABLE_EMPTY_FILE`
- `NOT_RECOVERABLE_UNSUPPORTED_FORMAT`
- `NOT_RECOVERABLE_CORRUPT_METADATA`
- `PARTIALLY_RECOVERABLE`
- `READABLE_TEST_FILE`

La Fase 3 confirma esas categorías, intenta la recuperación parcial (por row group o por columna), mueve las referencias a `lakehouse/quarantine/` y genera el `trip_id`.

## 10. Limitaciones
- **Sin datos reales en las pruebas:** el sitio de NYC TLC no fue accesible desde el entorno de prueba, por lo que la validación se hizo con datos sintéticos que imitan los esquemas reales. Los resultados de la sección 8 deben regenerarse con los archivos reales.
- **Lectura completa solo en archivos pequeños:** en los archivos de más de 64 MB, la lectura completa ocurre durante la escritura de bronze, no en el inventario.
- **Particiones huérfanas:** si un archivo raw se elimina, su partición de bronze no se borra automáticamente.
