"""Fase 3 (Byron) - Controles SINTETICOS pequenos para las categorias de recuperacion que los archivos
descargados (TLC reales y Apache Parquet Testing) no representan.

Todos se escriben en <raw>/bad_parquet/synthetic_controls/ con prefijo SYNTH_ y la Fase 3 los marca con
source_system = 'synthetic_control'. Nunca se mezclan con los registros reales de taxis ni entran a BRONZE:
su salida canonica se guarda aparte en audit/byron/<process_id>/synthetic_canonical/.

Son deterministas (semilla fija): regenerarlos produce exactamente los mismos bytes, y si ya existen
no se sobrescriben.

| Archivo                                  | Categoria esperada                  |
|------------------------------------------|-------------------------------------|
| SYNTH_yellow_missing_columns.parquet     | RECUPERABLE_MISSING_COLUMNS         |
| SYNTH_yellow_renamed_columns.parquet     | RECUPERABLE_SCHEMA_MISMATCH         |
| SYNTH_yellow_type_casting.parquet        | RECUPERABLE_TYPE_CASTING            |
| SYNTH_partial_row_groups.parquet         | PARTIALLY_RECOVERABLE (2 de 3 RG)   |
| SYNTH_truncated_footer.parquet           | NOT_RECOVERABLE_CORRUPT_METADATA    |
(empty_file.parquet y csv_disfrazado.parquet, creados por download_bad_parquet.py, cubren
 NOT_RECOVERABLE_EMPTY_FILE y NOT_RECOVERABLE_UNSUPPORTED_FORMAT.)

Uso: python scripts/generar_controles_sinteticos.py [--config config/etl_config_databricks.yaml]
"""
import argparse
import io
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.utils import load_config  # noqa: E402

N = 60


def _yellow_base(n=N):
    t0 = datetime(2023, 1, 15, 8, 0, 0)
    pick = [t0 + timedelta(minutes=7 * i) for i in range(n)]
    return {
        "VendorID": pa.array([1 + i % 2 for i in range(n)], pa.int64()),
        "tpep_pickup_datetime": pa.array(pick, pa.timestamp("us")),
        "tpep_dropoff_datetime": pa.array([p + timedelta(minutes=12) for p in pick], pa.timestamp("us")),
        "passenger_count": pa.array([1.0] * n),
        "trip_distance": pa.array([round(1.5 + i * 0.1, 2) for i in range(n)]),
        "RatecodeID": pa.array([1.0] * n),
        "store_and_fwd_flag": pa.array(["N"] * n),
        "PULocationID": pa.array([132 if i % 5 == 0 else 100 + i for i in range(n)], pa.int64()),
        "DOLocationID": pa.array([200 - i for i in range(n)], pa.int64()),
        "payment_type": pa.array([1] * n, pa.int64()),
        "fare_amount": pa.array([round(8 + i * 0.5, 2) for i in range(n)]),
        "extra": pa.array([1.0] * n), "mta_tax": pa.array([0.5] * n),
        "tip_amount": pa.array([2.0] * n), "tolls_amount": pa.array([0.0] * n),
        "improvement_surcharge": pa.array([1.0] * n),
        "total_amount": pa.array([round(12.5 + i * 0.5, 2) for i in range(n)]),
        "congestion_surcharge": pa.array([2.5] * n), "airport_fee": pa.array([0.0] * n),
    }


def missing_columns():
    cols = _yellow_base()
    for c in ("airport_fee", "congestion_surcharge", "improvement_surcharge"):
        cols.pop(c)
    return pa.table(cols)


def renamed_columns():
    cols = _yellow_base()
    ren = {"VendorID": "vendorid", "PULocationID": "pulocationid", "airport_fee": "Airport_fee"}
    return pa.table({ren.get(k, k): v for k, v in cols.items()})


def type_casting():
    cols = _yellow_base()
    fare = [f"{v:.2f}" for v in cols["fare_amount"].to_pylist()]
    for i in (3, 17, 41):
        fare[i] = "N/A"           # no convertible a double: debe quedar evidencia de conversion fallida
    cols["fare_amount"] = pa.array(fare, pa.string())
    cols["passenger_count"] = pa.array([str(int(v)) for v in cols["passenger_count"].to_pylist()], pa.string())
    return pa.table(cols)


def partial_row_groups():
    """3 row groups; se corrompen los bytes comprimidos del 2do. Se generan en memoria y se valida
    que PyArrow detecte el dano solo en ese grupo antes de devolver los bytes."""
    t = pa.table({"id": pa.array(range(300), pa.int64()),
                  "value": pa.array([f"registro_{i:04d}" for i in range(300)])})
    buf = io.BytesIO()
    pq.write_table(t, buf, row_group_size=100, compression="snappy", use_dictionary=False,
                   write_statistics=True)
    data = bytearray(buf.getvalue())
    meta = pq.ParquetFile(io.BytesIO(bytes(data))).metadata
    col = meta.row_group(1).column(1)                       # columna 'value' del row group 1
    start = col.data_page_offset + 40                       # despues del encabezado de pagina
    for k in range(start, start + 64):
        data[k] = 0xFF
    pf = pq.ParquetFile(io.BytesIO(bytes(data)))
    status = []
    for i in range(pf.num_row_groups):
        try:
            pf.read_row_group(i).validate(full=True)
            status.append(True)
        except Exception:  # noqa: BLE001
            status.append(False)
    if status != [True, False, True]:
        raise RuntimeError(f"El control parcial no quedo como se esperaba: {status}")
    return bytes(data)


def truncated_footer():
    buf = io.BytesIO()
    pq.write_table(pa.table(_yellow_base()), buf)
    return buf.getvalue()[:-120]                             # sin footer ni bytes magicos finales


def _write(dest, content):
    if dest.exists():
        print(f"  existe (no se sobrescribe): {dest.name}")
        return
    tmp = dest.with_suffix(".part")
    if isinstance(content, pa.Table):
        pq.write_table(content, tmp)
    else:
        tmp.write_bytes(content)
    tmp.replace(dest)
    print(f"  creado: {dest.name} ({dest.stat().st_size} bytes)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=None)
    cfg = load_config(ap.parse_args().config)
    out = Path(cfg["resolved"]["bad_parquet"]) / "synthetic_controls"
    out.mkdir(parents=True, exist_ok=True)
    plan = {
        "SYNTH_yellow_missing_columns.parquet": missing_columns,
        "SYNTH_yellow_renamed_columns.parquet": renamed_columns,
        "SYNTH_yellow_type_casting.parquet": type_casting,
        "SYNTH_partial_row_groups.parquet": partial_row_groups,
        "SYNTH_truncated_footer.parquet": truncated_footer,
    }
    for name, fn in plan.items():
        _write(out / name, fn())
    (out / "README.md").write_text(__doc__, encoding="utf-8")
    print(f"Controles sinteticos en {out}")


if __name__ == "__main__":
    main()
