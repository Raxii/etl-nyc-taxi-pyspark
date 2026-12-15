# ETL NYC Taxi en Databricks: recuperación y procesamiento de archivos Parquet con PySpark

Proyecto del II Parcial de Modelado Avanzado de Bases de Datos (ESPE, NRC 36588).
Equipo: Byron Aguilar, Mateo Chanataxi y Santiago Nogales. Docente: Magi Paul Díaz Zúñiga.

El pipeline procesa 11 archivos Parquet reales de NYC TLC (44,5 millones de viajes de yellow, green y FHVHV) junto
con 34 archivos de prueba dañados. Diagnostica los archivos, los une en un esquema canónico, recupera lo que se
puede leer, pone en cuarentena lo que no, separa los viajes válidos de los inválidos y carga el resultado en
tablas Delta. **Todo corre dentro de Databricks**: cómputo serverless, capas en un Volume de Unity Catalog, un Job
que encadena las fases, notebooks con los resultados y un dashboard.

![Arquitectura en Databricks](docs/arquitectura_databricks.png)

## Fases

| Fase | Responsable | Qué hace | Dónde queda |
|---|---|---|---|
| 1. Extracción | Santiago | Copia los Parquet del Volume de origen a RAW y crea el inventario | `lakehouse/raw`, `audit_file_inventory` |
| 2. Reconstrucción | Santiago | Compara esquemas y homologa los tres servicios | `lakehouse/bronze/trips` |
| 3. Archivos dañados | Byron | Clasifica, recupera y pone en cuarentena | `lakehouse/quarantine/files` |
| 4. Transformación | Byron | Campos derivados, `trip_id`, duplicados y viajes sospechosos | `lakehouse/bronze/transformed` |
| 5. Calidad | Mateo | Reglas R01 a R09, métricas y valores atípicos | `lakehouse/silver`, `lakehouse/quarantine/rejected` |
| 6. GOLD | Mateo | Viajes limpios, ingresos por día y desempeño por zona | `lakehouse/gold` |
| 7. Carga | Mateo | Seis tablas Delta, bitácora y consultas obligatorias | `workspace.nyc_taxi` |

`lakehouse/` es el Volume `/Volumes/workspace/nyc_taxi/lakehouse`. Los originales están en
`/Volumes/workspace/nyc_taxi/archivos` y nunca se modifican. Un único `process_id` recorre todas las fases.

## Resultados (ejecución `20261210_222358_c072d327`)

| Indicador | Valor |
|---|---|
| Viajes leídos | 44.502.927 = 43.930.213 válidos + 559.765 rechazados + 12.949 duplicados exactos |
| Calidad | 98,713 % · 596.450 viajes sospechosos (marcados, no rechazados) |
| Archivos evaluados | 45 (11 de viajes + 34 de prueba) · 26 en cuarentena · 7 de 7 categorías |
| GOLD | 43.930.213 viajes · 385 filas diarias · 108.346 combinaciones de zonas |
| Tablas Delta | 6 tablas + `etl_run_log` · 779.316 filas en `quality_rejected_records` · carga idempotente |
| Pruebas | 82 de 82 en Databricks (notebook `06_pruebas`) · 33 de 33 validaciones en los notebooks |
| Tiempo | 11,5 min las 7 fases en cómputo serverless |

Detalle y comprobaciones: [docs/RESULTADOS_FINALES.md](docs/RESULTADOS_FINALES.md).

## Cómo ejecutarlo en Databricks

1. **Subir el proyecto al workspace.** Crear la carpeta `ETL_NYC_Taxi` con dos subcarpetas:
   - `proyecto/`: `src/`, `run_fase_*.py`, `config/`, `metadata/`, `sql/`, `scripts/`, `tests/` y `pytest.ini`
     (se puede clonar este repositorio con *Repos / Git folders* y copiar esas carpetas).
   - `notebooks/`: los archivos de `databricks/notebooks/`.
2. **Preparar Unity Catalog.** El esquema `workspace.nyc_taxi` con el Volume `archivos` (los 11 Parquet del caso) y
   el Volume `lakehouse`. Los archivos de prueba van en `lakehouse/raw/bad_parquet/`: los de Apache Parquet
   Testing se descargan con `python -m src.download_data --solo-bad` y los controles sintéticos se crean con
   `python scripts/generar_controles_sinteticos.py` (ambos desde la carpeta `proyecto/`).
3. **Ejecutar el pipeline**, de una de estas dos formas:
   - **Job** "ETL NYC Taxi - pipeline completo": tareas `inicio → traer → fase_1_2 → fase_3 → fase_4 → fase_5 →
     fase_6 → fase_7`, todas con el notebook `00_ejecutar_pipeline` y el mismo `process_id`
     (la tarea `inicio`, notebook `job_iniciar`, lo genera o toma el del parámetro del Job).
   - **Notebook** `00_ejecutar_pipeline` con *Run all*: el widget `paso` elige `todo` o una fase y el widget
     `process_id` permite continuar una ejecución.
   - **Entorno:** el notebook `00_ejecutar_pipeline` usa el entorno serverless **2** (panel *Environment*:
     Python 3.11, PyArrow 14.0.1). Con una versión más nueva de PyArrow, dos archivos de prueba cambian de
     categoría en la cuarentena (de parcialmente recuperables a metadatos dañados); el total de 26 no cambia.
4. **Revisar los resultados** con los notebooks `01` a `05` (solo leen lo guardado; se presentan con *Run all*) y
   con el dashboard "ETL NYC Taxi - Calidad y resultados" (3 páginas: Resumen, Calidad, Archivos y cuarentena).
5. **Pruebas automáticas:** notebook `06_pruebas`, que ejecuta `pytest` sobre `proyecto/tests` en el mismo cómputo.

| Notebook | Contenido |
|---|---|
| `00_ejecutar_pipeline` | Ejecuta las fases (todas o una) y guarda logs y tiempos en el Volume |
| `01_extraccion` | Inventario de RAW y comparación con el Volume de origen |
| `02_diagnostico_reconstruccion` | Esquemas, homologación, recuperación y cuarentena |
| `03_transformacion_validacion` | Campos derivados, duplicados, sospechosos y reglas de calidad |
| `04_carga_tablas_delta` | Tablas Delta, consultas obligatorias e idempotencia |
| `05_reporte_calidad_conclusiones` | Métricas de calidad, tiempos y conclusiones |
| `06_pruebas` | Pruebas automáticas con `pytest` |

Las exportaciones HTML de los notebooks ejecutados están en `databricks/evidencias/`.

## Parámetros (`config/etl_config_databricks.yaml`)

| Parámetro | Uso |
|---|---|
| `paths.base_dir` | Volume donde se escriben las capas (`/Volumes/workspace/nyc_taxi/lakehouse`) |
| `sources.databricks_volume`, `sources.files` | Volume de origen y lista de los 11 archivos del caso |
| `spark.shuffle_partitions`, `max_records_per_file` | Particiones de shuffle y filas por archivo de salida |
| `transformation.tip_percentage_base` | Base del porcentaje de propina: `fare_amount` o `total_amount` |
| `quality.min_quality_percentage` | Calidad mínima antes de avisar |
| `database.catalog`, `database.schema` | Destino de las tablas Delta (`workspace.nyc_taxi`) |

Los límites de las reglas de calidad están en `metadata/business_rules.json` y las consultas obligatorias en
`sql/validation_queries.sql`.

## Estructura

```
config/       parámetros de ejecución en Databricks
databricks/   notebooks 00 a 06 y job_iniciar; evidencias/ con los notebooks ejecutados en HTML
docs/         resultados, documentación por fase (fases/) e informe LaTeX (informe/)
metadata/     esquemas esperados, esquema canónico y reglas de negocio
scripts/      generación de los controles sintéticos de cuarentena (src/download_data.py trae los de Apache)
sql/          consultas obligatorias de validación
src/          módulos de cada fase (el mismo código que ejecutan el Job y los notebooks)
tests/        pruebas automáticas (pytest)
run_fase_*.py orquestadores de las fases, llamados desde el notebook 00
```

## Documentación
- [docs/fases/](docs/fases/): una guía técnica por fase (01–02, 03, 04, 05–07).
- [docs/informe/](docs/informe/): informe final en LaTeX (`main.tex`, `main.pdf`).
- Credenciales: el pipeline no necesita ninguna dentro de Databricks. `.env.example` solo sirve para herramientas
  que se conectan desde fuera; el archivo `.env` nunca se sube al repositorio.
