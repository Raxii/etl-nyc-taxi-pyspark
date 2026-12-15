# README.md — ETL NYC Taxi con Apache Spark y Databricks

## 1. Descripción del proyecto

El proyecto implementa un pipeline ETL avanzado utilizando **Apache Spark (PySpark), Parquet, Delta Lake y Databricks**, orientado al procesamiento de datos de viajes de taxis de Nueva York (NYC Taxi & Limousine Commission – TLC).

El pipeline procesa tres servicios de transporte:

- Yellow Taxi.
- Green Taxi.
- FHVHV (For-Hire Vehicles).

La solución contempla siete fases: extracción, diagnóstico, reconstrucción de esquemas, recuperación de archivos dañados, transformación, validación de calidad, generación de datos GOLD y carga final en tablas Delta.

El procesamiento se ejecuta dentro de Databricks mediante cómputo Serverless. Los archivos intermedios se almacenan en volúmenes de Unity Catalog y los resultados finales se registran como tablas Delta.

## 2. Tecnologías utilizadas

| Tecnología | Aplicación |
|---|---|
| Python 3.11 | Lenguaje de programación. |
| Apache Spark / PySpark | Procesamiento distribuido de datos. |
| Apache Parquet | Formato de almacenamiento de los archivos originales. |
| Delta Lake | Almacenamiento de las tablas finales. |
| Databricks Serverless | Entorno de ejecución del pipeline. |
| Unity Catalog | Administración de catálogos, esquemas y volúmenes. |
| PyArrow | Lectura y diagnóstico de archivos Parquet. |
| Pandas | Análisis y presentación de resultados agregados. |
| pytest | Ejecución de pruebas automatizadas. |

## 3. Descarga de los datos

Los datos originales proceden del repositorio público de NYC Taxi & Limousine Commission (TLC).

Fuente oficial:

https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

Los archivos Parquet se descargan desde:

https://d37ci6vzurychx.cloudfront.net/trip-data/

Se utilizaron 11 archivos correspondientes a los siguientes períodos:

| Servicio | Año | Mes |
|---|---|---|
| Yellow | 2020 | Enero |
| Yellow | 2021 | Enero |
| Yellow | 2022 | Enero |
| Yellow | 2022 | Febrero |
| Yellow | 2023 | Enero |
| Yellow | 2023 | Febrero |
| Yellow | 2023 | Marzo |
| Yellow | 2023 | Abril |
| Green | 2023 | Enero |
| Green | 2023 | Febrero |
| FHVHV | 2023 | Enero |

Los archivos deben estar disponibles en el Volume de Unity Catalog:

`/Volumes/workspace/nyc_taxi/archivos`

Los nombres deben conservar el formato original:

`yellow_tripdata_2023-01.parquet`

`green_tripdata_2023-01.parquet`

`fhvhv_tripdata_2023-01.parquet`

El pipeline comprueba la disponibilidad de los 11 archivos, verifica sus tamaños y calcula su huella SHA-256 antes de copiarlos a la capa RAW.

### Archivos de prueba dañados

Para evaluar la recuperación de archivos Parquet se incorporan archivos del repositorio Apache Parquet Testing:

https://github.com/apache/parquet-testing

La descarga se realiza mediante:

```bash
python -m src.download_data --solo-bad
```

Adicionalmente, se generan controles sintéticos para representar diferentes escenarios de corrupción:

```bash
python scripts/generar_controles_sinteticos.py
```

Estos archivos permiten probar la detección de metadatos corruptos, formatos no soportados, columnas faltantes, errores de conversión y recuperación parcial.

Los archivos de prueba se almacenan en:

`lakehouse/raw/bad_parquet/`

## 4. Preparación del entorno

### 4.1. Configuración de Databricks

El proyecto se ejecuta en un workspace de Databricks con Unity Catalog habilitado.

Se requiere disponer de:

- Catálogo: `workspace`.
- Esquema: `nyc_taxi`.
- Volume de origen: `archivos`.
- Volume de procesamiento: `lakehouse`.
- Cómputo: Serverless.

Si todavía no existen el esquema y los volúmenes, pueden crearse mediante:

```sql
CREATE SCHEMA IF NOT EXISTS workspace.nyc_taxi;

CREATE VOLUME IF NOT EXISTS workspace.nyc_taxi.archivos;

CREATE VOLUME IF NOT EXISTS workspace.nyc_taxi.lakehouse;
```

### 4.2. Organización del proyecto

En el Workspace de Databricks se organiza el proyecto de la siguiente manera:

```text
ETL_NYC_Taxi/
│
├── proyecto/
│   ├── config/
│   ├── metadata/
│   ├── src/
│   ├── scripts/
│   ├── sql/
│   ├── tests/
│   ├── run_fase_1_2.py
│   ├── run_fase_3_4.py
│   ├── run_fase_5_7.py
│   └── requirements.txt
│
└── notebooks/
    ├── 00_ejecutar_pipeline
    ├── 01_extraccion
    ├── 02_diagnostico_reconstruccion
    ├── 03_transformacion_validacion
    ├── 04_carga_tablas_delta
    ├── 05_reporte_calidad_conclusiones
    ├── 06_pruebas
    └── job_iniciar
```

### 4.3. Entorno de ejecución

El notebook principal utiliza el entorno Serverless 2, configurado con:

- Python 3.11.
- PyArrow 14.0.1.
- PySpark.
- Pandas.
- PyYAML.

Se recomienda conservar esta versión de PyArrow para mantener los mismos resultados de diagnóstico de los archivos dañados de la ejecución de referencia.

**Nota:** No es necesario configurar credenciales mediante `.env` para ejecutar el pipeline dentro de Databricks. El archivo `.env.example` se utiliza únicamente para herramientas externas que se conectan al workspace mediante un SQL Warehouse.

## 5. Ejecución del pipeline

La ejecución principal se realiza mediante el notebook:

`00_ejecutar_pipeline`

Este notebook permite ejecutar todas las fases o seleccionar una fase específica.

### 5.1. Ejecución completa

1. Abrir el notebook `00_ejecutar_pipeline`.
2. Seleccionar el cómputo Serverless.
3. Ejecutar todas las celdas mediante **Run all**.
4. Mantener el parámetro `paso` con el valor `todo`.
5. Dejar vacío `process_id` para generar un identificador nuevo.
6. Esperar a que finalicen las siete fases.

El pipeline ejecuta automáticamente:

| Orden | Fase | Descripción |
|---|---|---|
| 1 | Extracción | Copia de archivos e inventario. |
| 2 | Diagnóstico y reconstrucción | Análisis de esquemas y homologación. |
| 3 | Recuperación | Identificación y cuarentena de archivos dañados. |
| 4 | Transformación | Normalización, campos derivados y duplicados. |
| 5 | Calidad | Aplicación de reglas y validaciones. |
| 6 | GOLD | Generación de tablas analíticas. |
| 7 | Carga | Escritura de tablas Delta y verificación. |

### 5.2. Ejecución por fases

El parámetro `paso` admite los siguientes valores:

```text
todo
traer
fase_1_2
fase_3
fase_4
fase_5
fase_6
fase_7
```

El parámetro `process_id` permite continuar una ejecución anterior sin perder la trazabilidad del procesamiento.

Cuando se ejecutan fases individuales desde la fase 3 en adelante, se debe proporcionar el `process_id` generado durante las fases anteriores.

### 5.3. Ejecución mediante Databricks Jobs

También se puede ejecutar el pipeline mediante un Job denominado:

**ETL NYC Taxi - pipeline completo**

El Job encadena las tareas:

```text
inicio
   |
   v
traer
   |
   v
fase_1_2
   |
   v
fase_3
   |
   v
fase_4
   |
   v
fase_5
   |
   v
fase_6
   |
   v
fase_7
```

Todas las fases comparten el mismo `process_id`, garantizando la trazabilidad de los resultados.

## 6. Parámetros de configuración

Los parámetros principales se encuentran en:

`config/etl_config_databricks.yaml`

| Parámetro | Valor configurado | Descripción |
|---|---|---|
| `paths.base_dir` | `/Volumes/workspace/nyc_taxi/lakehouse` | Volume de almacenamiento de las capas. |
| `sources.databricks_volume` | `/Volumes/workspace/nyc_taxi/archivos` | Ubicación de los archivos originales. |
| `spark.master` | `serverless` | Entorno de ejecución. |
| `spark.shuffle_partitions` | 96 | Particiones para operaciones Shuffle. |
| `spark.max_records_per_file` | 2.000.000 | Máximo de registros por archivo. |
| `spark.session_timezone` | UTC | Zona horaria de la sesión Spark. |
| `extraction.deep_scan_max_mb` | 64 | Tamaño máximo para análisis profundo de archivos. |
| `extraction.try_folder_read` | true | Habilita pruebas de lectura de carpetas. |
| `transformation.tip_percentage_base` | `fare_amount` | Campo utilizado como base para calcular la propina. |
| `transformation.target_rows_per_file` | 2.000.000 | Objetivo de registros por archivo de salida. |
| `database.engine` | Delta | Motor de almacenamiento. |
| `database.catalog` | workspace | Catálogo de Unity Catalog. |
| `database.schema` | nyc_taxi | Esquema de destino. |
| `database.write_mode` | overwrite | Modo de escritura de las tablas. |
| `quality.min_quality_percentage` | 90 | Porcentaje mínimo de calidad configurado. |

Las reglas de calidad se encuentran definidas en:

`metadata/business_rules.json`

### Base utilizada para el porcentaje de propina

El cálculo del campo `tip_percentage` utiliza actualmente:

```yaml
transformation:
  tip_percentage_base: fare_amount
```

La fórmula aplicada es:

\[
tip\_percentage =
\frac{tip\_amount}{fare\_amount}\times100
\]

El código permite utilizar `fare_amount` o `total_amount`. La configuración actual utiliza `fare_amount`, cuya confirmación definitiva por parte del ingeniero queda pendiente.

En el esquema canónico, para FHVHV, `base_passenger_fare` se homologa como `fare_amount` y `tips` como `tip_amount`.

## 7. Base de datos utilizada

El proyecto utiliza **Databricks Unity Catalog con Delta Lake** para almacenar los resultados procesados.

No se utiliza una base de datos relacional externa como origen: los datos originales se encuentran en archivos Parquet de NYC TLC.

La ubicación de las tablas finales es:

```text
workspace.nyc_taxi
```

Las capas de almacenamiento se organizan de la siguiente manera:

| Capa | Ubicación | Contenido |
|---|---|---|
| RAW | `lakehouse/raw` | Archivos originales y archivos de prueba. |
| BRONZE | `lakehouse/bronze` | Datos reconstruidos y transformados. |
| SILVER | `lakehouse/silver` | Registros que cumplen las reglas de calidad. |
| GOLD | `lakehouse/gold` | Datos preparados para análisis. |
| QUARANTINE | `lakehouse/quarantine` | Archivos dañados y registros rechazados. |
| AUDIT | `lakehouse/audit` | Inventarios, logs, métricas y evidencias. |

### Tablas Delta generadas

El pipeline genera seis tablas principales:

1. `workspace.nyc_taxi.gold_trips_clean`
2. `workspace.nyc_taxi.gold_daily_revenue`
3. `workspace.nyc_taxi.gold_location_performance`
4. `workspace.nyc_taxi.quality_rejected_records`
5. `workspace.nyc_taxi.quality_metrics_summary`
6. `workspace.nyc_taxi.audit_file_inventory`

Adicionalmente, se genera la tabla `workspace.nyc_taxi.etl_run_log`, que registra las ejecuciones del pipeline.

**Importante:** El modo `overwrite` reemplaza el contenido de las tablas finales en cada carga. No se trata de una carga incremental.

## 8. Validación de los resultados

La validación se realiza mediante tres mecanismos:

### 8.1. Validaciones del pipeline

Se comprueba:

- Integridad y disponibilidad de los archivos originales.
- Comparación de esquemas y homologación de columnas.
- Identificación y recuperación de archivos Parquet dañados.
- Registro de archivos en cuarentena.
- Conversión correcta de fechas e importes.
- Identificación de duplicados exactos y posibles duplicados.
- Aplicación de las reglas de calidad R01 a R09.
- Reconciliación de registros entre las diferentes capas.
- Unicidad y ausencia de valores nulos en `trip_id`.
- Idempotencia de la carga Delta.

La reconciliación de la transformación verifica:

\[
Registros\ de\ entrada =
Registros\ conservados + Duplicados\ exactos
\]

### 8.2. Consultas SQL

Las consultas obligatorias están disponibles en:

`sql/validation_queries.sql`

Se pueden ejecutar desde Databricks SQL o desde un notebook.

**Consulta 1. Viajes e ingresos por servicio**

```sql
SELECT
    service_type,
    COUNT(*) AS total_trips,
    SUM(total_amount) AS total_revenue
FROM workspace.nyc_taxi.gold_trips_clean
GROUP BY service_type
ORDER BY total_revenue DESC;
```

**Consulta 2. Métricas de calidad**

```sql
SELECT
    service_type,
    year,
    month,
    total_records,
    valid_records,
    rejected_records,
    quality_percentage
FROM workspace.nyc_taxi.quality_metrics_summary
ORDER BY year, month, service_type;
```

**Consulta 3. Verificación de unicidad de trip_id**

```sql
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT trip_id) AS distinct_trip_ids,
    COUNT(trip_id) AS non_null_trip_ids
FROM workspace.nyc_taxi.gold_trips_clean;
```

Los tres resultados deben coincidir para comprobar que `trip_id` es único y no contiene valores nulos.

### 8.3. Pruebas automatizadas

Las pruebas se ejecutan desde el notebook:

`06_pruebas`

Se utiliza `pytest` para verificar los módulos de recuperación de archivos, transformación, calidad y conexión con los volúmenes de Databricks.

En la ejecución de referencia se obtuvieron:

**82 pruebas aprobadas de 82 ejecutadas.**

## 9. Resultados de referencia

En la ejecución registrada el 10 de diciembre de 2026, mediante cómputo Serverless, se obtuvieron los siguientes resultados:

| Indicador | Resultado |
|---|---:|
| Archivos originales procesados | 11 |
| Archivos de prueba evaluados | 34 |
| Total de archivos evaluados | 45 |
| Registros leídos | 44.502.927 |
| Registros válidos | 43.930.213 |
| Registros rechazados | 559.765 |
| Duplicados exactos | 12.949 |
| Viajes sospechosos marcados | 596.450 |
| Porcentaje de calidad | 98,713 % |
| Archivos en cuarentena | 26 |
| Registros en GOLD | 43.930.213 |
| Tablas Delta principales | 6 |
| Pruebas automatizadas | 82/82 |

El porcentaje de calidad obtenido supera el mínimo configurado del 90 %.

### Tiempo de ejecución

El tiempo registrado para las siete fases fue de aproximadamente 11,5 minutos.

Los resultados corresponden a una ejecución de referencia y pueden variar según las condiciones del entorno y los datos procesados.

El detalle completo se encuentra en:

`docs/RESULTADOS_FINALES.md`

## 10. Evidencias y documentación

El proyecto contiene evidencias de ejecución y documentación técnica:

| Ubicación | Contenido |
|---|---|
| `databricks/evidencias/` | Exportaciones HTML de los notebooks ejecutados. |
| `databricks/notebooks/` | Notebooks de ejecución, análisis y pruebas. |
| `docs/fases/` | Documentación técnica de las fases. |
| `docs/informe/` | Informe final en LaTeX y PDF. |
| `docs/RESULTADOS_FINALES.md` | Resultados y comprobaciones de la ejecución. |
| `metadata/` | Esquemas canónicos y reglas de negocio. |
| `sql/` | Consultas de validación de las tablas Delta. |
| `tests/` | Pruebas automatizadas del proyecto. |
| `src/` | Código fuente de los módulos ETL. |

## 11. Consideraciones finales

La solución implementada permite procesar grandes volúmenes de datos de transporte mediante Apache Spark, utilizando una arquitectura de capas RAW, BRONZE, SILVER y GOLD.

La integración de Parquet, Delta Lake y Unity Catalog facilita la trazabilidad, recuperación, transformación y almacenamiento de los datos.

El uso de Databricks Serverless permite ejecutar el pipeline sin administrar manualmente los recursos de infraestructura, mientras que las validaciones automatizadas y las consultas SQL permiten comprobar la integridad y calidad de los resultados obtenidos.

El proyecto demuestra la implementación de un proceso ETL distribuido, reproducible y verificable, con mecanismos de auditoría, recuperación de archivos dañados y control de calidad de datos.
