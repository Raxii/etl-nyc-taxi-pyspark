"""Fase 1 - Descarga automatizada e idempotente de los insumos.

Uso:  python -m src.download_data [--config config/etl_config_databricks.yaml] [--solo-tlc | --solo-bad]

- Descarga los Parquet de NYC TLC a raw/<servicio>/year=YYYY/month=MM/ sin modificarlos.
- Descarga la carpeta bad_data del repositorio apache/parquet-testing a raw/bad_parquet/.
- Crea dos archivos de control (vacio y CSV renombrado) para categorias que el repositorio no trae.
- Si un archivo ya existe con el mismo tamano que el remoto, no se vuelve a descargar.
"""
import argparse
import io
import shutil
import sys
import urllib.request
import zipfile
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from src.utils import PROJECT_ROOT, load_config  # noqa: E402

EXTRA_TEST_FILES = [
    "data/nation.dict-malformed.parquet",
    "data/nulls.snappy.parquet",
    "data/single_nan.parquet",
    "data/nested_structs.rust.parquet",
]


def _remote_size(url):
    try:
        req = urllib.request.Request(url, method="HEAD")
        with urllib.request.urlopen(req, timeout=30) as r:
            return int(r.headers.get("Content-Length", -1))
    except Exception:
        return -1


def download(url, dest, retries=3):
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    remote = _remote_size(url)
    if dest.exists() and dest.stat().st_size > 0 and (remote in (-1, dest.stat().st_size)):
        print(f"  [omitido] ya existe {dest.name} ({dest.stat().st_size/1e6:.1f} MB)")
        return "SKIPPED"
    tmp = dest.with_suffix(dest.suffix + ".part")
    for attempt in range(1, retries + 1):
        try:
            print(f"  [descargando] {url}")
            with urllib.request.urlopen(url, timeout=120) as r, open(tmp, "wb") as out:
                shutil.copyfileobj(r, out, length=1024 * 1024)
            tmp.replace(dest)  # escritura atomica: nunca queda un archivo a medias con el nombre final
            print(f"  [ok] {dest.name} ({dest.stat().st_size/1e6:.1f} MB)")
            return "DOWNLOADED"
        except Exception as exc:  # noqa: BLE001
            print(f"  [intento {attempt}/{retries}] error: {exc}")
    if tmp.exists():
        tmp.unlink()
    return "FAILED"


def download_tlc(cfg):
    raw = Path(cfg["resolved"]["raw"])
    base = cfg["sources"]["tlc_base_url"]
    results = {}
    for f in cfg["sources"]["files"]:
        svc, y, m = f["service"], int(f["year"]), int(f["month"])
        name = f"{svc}_tripdata_{y}-{m:02d}.parquet"
        dest = raw / svc / f"year={y}" / f"month={m:02d}" / name
        results[name] = download(f"{base}/{name}", dest)
    download(cfg["sources"]["zone_lookup_url"], Path(cfg["resolved"]["metadata"]) / "taxi_zone_lookup.csv")
    return results


def download_bad_parquet(cfg):
    dest = Path(cfg["resolved"]["bad_parquet"]) / "apache_parquet_testing"
    dest.mkdir(parents=True, exist_ok=True)
    if any(dest.glob("*.parquet")) and (dest / "README.md").exists():
        print("  [omitido] bad_parquet ya contiene los archivos de apache/parquet-testing")
    else:
        print("  [descargando] apache/parquet-testing (zip)")
        with urllib.request.urlopen(cfg["sources"]["parquet_testing_zip"], timeout=300) as r:
            zf = zipfile.ZipFile(io.BytesIO(r.read()))
        for member in zf.namelist():
            rel = member.split("/", 1)[1] if "/" in member else ""
            if not rel or member.endswith("/"):
                continue
            if rel.startswith("bad_data/") or rel in EXTRA_TEST_FILES:
                target = dest / rel.split("/", 1)[1] if rel.startswith("bad_data/") else dest / Path(rel).name
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(zf.read(member))
    # Archivos de control para categorias no cubiertas por el repositorio
    (dest / "empty_file.parquet").write_bytes(b"")
    (dest / "csv_disfrazado.parquet").write_text("col1,col2\n1,2\n", encoding="utf-8")
    print(f"  [ok] {len(list(dest.rglob('*.parquet')))} archivos en {dest}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=str(PROJECT_ROOT / "config" / "etl_config_databricks.yaml"))
    ap.add_argument("--solo-tlc", action="store_true")
    ap.add_argument("--solo-bad", action="store_true")
    args = ap.parse_args()
    cfg = load_config(args.config)
    if not args.solo_bad:
        print("== NYC TLC ==")
        res = download_tlc(cfg)
        failed = [k for k, v in res.items() if v == "FAILED"]
        if failed:
            print("ATENCION: no se pudieron descargar:", failed)
    if not args.solo_tlc:
        print("== Apache Parquet Testing ==")
        download_bad_parquet(cfg)


if __name__ == "__main__":
    main()
