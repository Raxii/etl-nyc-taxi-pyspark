# Fase 3 — Recuperación de archivos problemáticos y cuarentena (Byron)

Código: `src/corrupt_file_recovery.py`, `src/arrow_reader.py`, `src/output_control.py`, `scripts/generar_controles_sinteticos.py`.
Entrada: BRONZE (`bronze/trips`) y `audit/handoff_fase3_archivos_pendientes` de las Fases 1-2 con el **mismo process_id**.

## Procedimiento por archivo (cada uno en su propio try/except)

1. **Verificación física** sin lector Parquet: 0 bytes → `NOT_RECOVERABLE_EMPTY_FILE`; sin `PAR1` inicial → `NOT_RECOVERABLE_UNSUPPORTED_FORMAT` (se identifica texto/CSV); sin `PAR1` final → archivo truncado, `NOT_RECOVERABLE_CORRUPT_METADATA`.
2. **Spark con acción real**: `count(col)` sobre cada columna obliga a decodificar todas las páginas. Leer el esquema no es recuperar (evaluación perezosa).
3. **Comparación con el footer**: filas decodificadas vs `num_rows`. Así se detectó que Spark devuelve **0 de 25 filas sin error** en `ARROW-RS-GH-6229-DICTHEADER` (pérdida silenciosa).
4. **Lector alternativo independiente** (PyArrow) en un **subproceso con timeout** (`python -m src.arrow_reader`). Una caída nativa o un bloqueo solo termina el subproceso. Lee cada row group por separado, lo valida con `validate(full=True)` y guarda únicamente los grupos completos. Los tipos que Spark 3.5 no lee (TIME) se convierten a texto y queda registro de la conversión.
5. **Verificación de lo recuperado**: Spark vuelve a decodificar el Parquet reescrito y el conteo tiene que coincidir.
6. **Regla de los dos lectores**: si solo un lector acepta el archivo, los datos no se pueden certificar y el archivo se clasifica `PARTIALLY_RECOVERABLE` (resultado `RECOVERED_ALTERNATE_READER` o `READ_SINGLE_READER_SPARK`).
7. **Esquema** (archivos con forma de taxi): se reutiliza `diagnose_file`/`build_canonical_df`/`_loss_stats` de la Fase 2 sin modificarlos. Las categorías de Santi (`RECUPERABLE_*`) se normalizan a las obligatorias (`RECUPERABLE_*`).

`spark.sql.files.ignoreCorruptFiles` permanece en `false` (`src/utils.get_spark`), y hay una prueba que lo verifica.

## Reglas de clasificación

| Situación observada | Clasificación | Resultado |
|---|---|---|
| 0 bytes / Parquet válido sin filas | NOT_RECOVERABLE_EMPTY_FILE | NOT_RECOVERED |
| No empieza con PAR1 | NOT_RECOVERABLE_UNSUPPORTED_FORMAT | NOT_RECOVERED |
| Pares `metadata/value` binarios (VARIANT): Spark 3.5 lee bytes sin poder validarlos | NOT_RECOVERABLE_UNSUPPORTED_FORMAT | READ_AS_RAW_BINARY_NOT_VALIDATED |
| Ambos lectores rechazan por codificación/tipo no soportado | NOT_RECOVERABLE_UNSUPPORTED_FORMAT | NOT_RECOVERED |
| Footer ilegible para ambos o truncado; páginas/niveles inconsistentes sin ningún row group recuperable; pérdida silenciosa sin alternativa | NOT_RECOVERABLE_CORRUPT_METADATA | NOT_RECOVERED |
| Parte de los row groups recuperados | PARTIALLY_RECOVERABLE | PARTIAL_ROW_GROUPS |
| Solo un lector acepta el archivo | PARTIALLY_RECOVERABLE | RECOVERED_ALTERNATE_READER / READ_SINGLE_READER_SPARK |
| Spark rechaza el tipo físico y el lector alternativo recupera el 100 % | RECUPERABLE_TYPE_CASTING | RECOVERED_ALTERNATE_READER |
| Columnas renombradas/extra (alias) | RECUPERABLE_SCHEMA_MISMATCH | RECOVERED_TO_BRONZE (taxi) / RECOVERED_ISOLATED_SYNTHETIC |
| Columnas ausentes → NULL tipado (nunca 0) | RECUPERABLE_MISSING_COLUMNS | idem |
| Conversión con valores no convertibles (try_cast → NULL + evidencia) | RECUPERABLE_TYPE_CASTING | idem |
| Ambos lectores decodifican todo (archivo de prueba sano) | READABLE_TEST_FILE (informativo) | READABLE |

Hay categorías que los archivos descargados no representan. Para ellas existen **controles sintéticos** en `raw/bad_parquet/synthetic_controls/SYNTH_*.parquet`, junto con `empty_file.parquet` y `csv_disfrazado.parquet`. Llevan `source_system = synthetic_control` y su salida canónica va a `audit/byron/<pid>/synthetic_canonical/`: **nunca a BRONZE**.

## Salidas

| Ruta | Contenido |
|---|---|
| `bronze/consolidated/<pid>/` | BRONZE de la Fase 2 + taxis recuperados en la Fase 3, con `recovery_category` normalizada; particionado `service_type/year/month` |
| `quarantine/files/<pid>/quarantine_register.{parquet,csv}` | process_id, archivo, ruta, servicio, origen, clasificación, motivo, excepción, fecha, etapa, acción recomendada, resultado, filas esperadas/recuperadas, SHA-256 |
| `quarantine/files/<pid>/evidence/*.json` | Evidencia completa por archivo: error Spark, resultado por row group del lector alternativo |
| `audit/byron/<pid>/recovery_register.{parquet,csv}` | Registro de todos los archivos evaluados (incluidos los TLC homologados por la Fase 2) |
| `audit/byron/<pid>/recovery_summary.json` | Conteos por clasificación/resultado y cobertura de las 7 categorías |
| `audit/byron/<pid>/cast_errors/` | Filas origen con valores no convertibles |
| `audit/byron/<pid>/recovery_stage/` | Parquet reescritos por el lector alternativo (solo row groups completos) |

Los originales nunca se mueven ni se copian a la cuarentena: se referencian por ruta y SHA-256. Los viajes se consultan en Databricks y no pasan por esta recuperación; aquí solo entran los 34 archivos de prueba locales.

## Diferencia entre lectores (Databricks frente a la versión local de desarrollo)
En Databricks quedan **26** archivos en cuarentena; durante el desarrollo local (Spark 3.5.3 y otra versión de
PyArrow) eran 27. No es un error: los lectores de Databricks decodifican distinto algunos archivos de Apache.
`nation.dict-malformed` ahora se lee completo con los dos lectores (25 filas) y queda certificado;
`ARROW-GH-45185` falla en la lectura de datos de Spark; `ARROW-RS-GH-11261` lo lee Spark (52 filas) pero PyArrow
lo rechaza, así que queda en cuarentena por validación cruzada. El notebook `02_diagnostico_reconstruccion` y el
informe muestran la tabla completa.

## Límites

- Una recuperación física no garantiza validez semántica: los datos de un solo lector requieren revisión (por eso son `PARTIALLY_RECOVERABLE`).
- El lector alternativo carga un row group a la vez en memoria; para archivos enormes con row groups gigantes esto podría requerir mucha RAM. Los archivos de prueba son pequeños.
- Fuente de los fixtures: https://github.com/apache/parquet-testing/tree/master/bad_data
