"""Fase 3 (Byron) - Lector alternativo independiente de Spark, basado en PyArrow.

Se ejecuta SIEMPRE en un subproceso (ver corrupt_file_recovery.run_alternate_reader): algunos archivos danados
han provocado caidas nativas (segfault) o reservas de memoria de varios GiB en lectores Parquet; si eso ocurre,
solo muere el subproceso y el pipeline continua con el siguiente archivo.

Uso:  python -m src.arrow_reader <archivo.parquet> <salida.parquet|->
Imprime un JSON en stdout con el resultado del footer y de cada grupo de filas (row group).
Solo se guardan los row groups COMPLETOS y validados (validate(full=True)); nunca se combinan columnas
de longitudes distintas ni se rellenan valores.
"""
import json
import sys


def _spark_compatible(table):
    """Convierte tipos que Spark 3.5 no lee (TIME) a texto ISO; devuelve (tabla, conversiones)."""
    import pyarrow as pa
    import pyarrow.compute as pc

    conversions = []
    cols, fields = [], []
    for field, col in zip(table.schema, table.columns):
        if pa.types.is_time(field.type):
            col = pc.cast(col, pa.string())
            conversions.append(f"{field.name}:{field.type}->string")
            field = pa.field(field.name, pa.string(), nullable=True)
        cols.append(col)
        fields.append(field)
    return pa.Table.from_arrays(cols, schema=pa.schema(fields)), conversions


def probe(path, out_path=None):
    import pyarrow as pa
    import pyarrow.parquet as pq

    res = {"reader": f"pyarrow {pa.__version__}", "footer_ok": False, "footer_error": None,
           "rows_expected": None, "row_groups_total": 0, "row_groups": [], "rows_recovered": 0,
           "recovered_path": None, "type_conversions": [], "schema": None}
    try:
        pf = pq.ParquetFile(path)
        meta = pf.metadata
    except Exception as exc:  # noqa: BLE001
        res["footer_error"] = f"{type(exc).__name__}: {exc}"[:2000]
        return res
    res.update(footer_ok=True, rows_expected=meta.num_rows, row_groups_total=meta.num_row_groups,
               schema=str(pf.schema_arrow)[:2000])
    good = []
    for i in range(meta.num_row_groups):
        rg = {"row_group": i, "rows_declared": meta.row_group(i).num_rows, "ok": False, "rows": 0, "error": None}
        try:
            t = pf.read_row_group(i)
            t.validate(full=True)  # comprueba longitudes, offsets y buffers de cada columna
            if t.num_rows != rg["rows_declared"]:
                raise ValueError(f"filas decodificadas {t.num_rows} != declaradas {rg['rows_declared']}")
            rg.update(ok=True, rows=t.num_rows)
            good.append(t)
        except Exception as exc:  # noqa: BLE001
            rg["error"] = f"{type(exc).__name__}: {exc}"[:1000]
        res["row_groups"].append(rg)
    if good:
        table = pa.concat_tables(good)
        res["rows_recovered"] = table.num_rows
        if out_path and out_path != "-":
            table, conv = _spark_compatible(table)
            res["type_conversions"] = conv
            pq.write_table(table, out_path)
            res["recovered_path"] = out_path
    return res


if __name__ == "__main__":
    print(json.dumps(probe(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else None), default=str))
