"""Repositorio de origen en la nube: los Parquet originales viven en un Volume de Databricks.

* sync(): trae los archivos a la capa RAW sin modificarlos (Files API, transmision por bloques). Es idempotente:
  un archivo que ya esta completo no se vuelve a traer. Se registra tamano y SHA-256 de cada uno.
* cloud_counts(): cuenta las filas de cada archivo en la nube con el Databricks SQL Connector, para comprobar que
  Spark lee localmente exactamente lo mismo.
Despues de esto Spark lee los Parquet de RAW directamente: los viajes no pasan por Pandas.
Las credenciales salen solo de variables de entorno (.env) y nunca se imprimen ni se guardan.
"""
import hashlib
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

FILE_RE = re.compile(r"^(yellow|green|fhvhv)_tripdata_(\d{4})-(\d{2})\.parquet$")
VOLUME_RE = re.compile(r"^/Volumes/[A-Za-z0-9_]+/[A-Za-z0-9_]+/[A-Za-z0-9_/]+$")
BLOCK = 1 << 20


class DatabricksConfigError(RuntimeError):
    pass


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """El token no se reenvia a otro servidor."""
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, "redireccion no permitida", headers, fp)


def _env(*names):
    missing = [n for n in names if not os.environ.get(n)]
    if missing:
        raise DatabricksConfigError(f"Faltan variables en .env: {', '.join(missing)} (ver .env.example)")
    return [os.environ[n].strip() for n in names]


def _open(api_path):
    host, token = _env("DATABRICKS_SERVER_HOSTNAME", "DATABRICKS_TOKEN")
    url = "https://" + host.replace("https://", "").strip("/") + api_path
    req = urllib.request.Request(url, headers={"Authorization": f"Bearer {token}"})
    return urllib.request.build_opener(_NoRedirect).open(req, timeout=120)


def volume_path(cfg):
    path = cfg["sources"]["databricks_volume"].rstrip("/")
    if not VOLUME_RE.match(path):
        raise ValueError(f"Ruta de Volume no valida: {path!r}")
    return path


def list_volume(volume, open_url=_open):
    """{nombre: bytes} de los archivos del Volume."""
    files, token = {}, None
    while True:
        q = f"?page_token={urllib.parse.quote(token)}" if token else ""
        with open_url(f"/api/2.0/fs/directories{urllib.parse.quote(volume)}{q}") as r:
            page = json.load(r)
        files.update({x["name"]: int(x["file_size"]) for x in page.get("contents", []) if not x.get("is_directory")})
        token = page.get("next_page_token")
        if not token:
            return files


def raw_path(cfg, name):
    svc, year, month = FILE_RE.match(name).groups()
    return Path(cfg["resolved"]["raw"]) / svc / f"year={year}" / f"month={month}" / name


def sha256(path):
    with open(path, "rb") as fh:
        return hashlib.file_digest(fh, "sha256").hexdigest()


def download(volume, name, size, dest, open_url=_open, attempts=3):
    """Copia exacta: se escribe en .part y solo se renombra si llegaron todos los bytes."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".part")
    for attempt in range(1, attempts + 1):
        try:
            with open_url(f"/api/2.0/fs/files{urllib.parse.quote(volume)}/{name}") as r, open(tmp, "wb") as fh:
                while block := r.read(BLOCK):
                    fh.write(block)
            if tmp.stat().st_size != size:
                raise OSError(f"{name}: llegaron {tmp.stat().st_size} de {size} bytes")
            tmp.replace(dest)
            return
        except OSError:
            tmp.unlink(missing_ok=True)
            if attempt == attempts:
                raise
            time.sleep(5 * attempt)


def list_mounted(volume):
    """Dentro de Databricks el Volume es una carpeta local: se lista directamente."""
    return {e.name: e.stat().st_size for e in os.scandir(volume) if e.is_file()}


def _copy_mounted(volume, name, size, dest):
    """Copia exacta dentro de Databricks (Volume a Volume), con la misma regla .part que la descarga."""
    import shutil
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".part")
    shutil.copyfile(f"{volume}/{name}", tmp)
    got = tmp.stat().st_size
    if got != size:
        tmp.unlink(missing_ok=True)
        raise OSError(f"{name}: se copiaron {got} de {size} bytes")
    tmp.replace(dest)


def sync(cfg, log=print, open_url=_open):
    """Deja en RAW todos los archivos de sources.files. Detiene el proceso si falta alguno en el Volume."""
    volume = volume_path(cfg)
    mounted = "DATABRICKS_RUNTIME_VERSION" in os.environ and os.path.isdir(volume)
    wanted = [f"{f['service']}_tripdata_{f['year']}-{f['month']:02d}.parquet" for f in cfg["sources"]["files"]]
    remote = list_mounted(volume) if mounted else list_volume(volume, open_url)
    missing = [n for n in wanted if n not in remote]
    if missing:
        raise FileNotFoundError(f"No estan en {volume}: {', '.join(missing)}")
    rows = []
    for name in wanted:
        dest, size = raw_path(cfg, name), remote[name]
        status = "EXISTENTE"
        if not (dest.exists() and dest.stat().st_size == size):
            if mounted:
                _copy_mounted(volume, name, size, dest)
            else:
                download(volume, name, size, dest, open_url)
            status = "COPIADO"
        rows.append(dict(file_name=name, source=f"{volume}/{name}", raw_path=str(dest), bytes=size, sha256=sha256(dest),
                         status=status))
        log(f"  {status:<10} {name:<36} {size / 2**20:8.1f} MB")
    out = Path(cfg["resolved"]["audit"]) / "databricks_volume.json"
    out.write_text(json.dumps(dict(volume=volume, checked_at=datetime.now(timezone.utc).isoformat(), files=rows), indent=2),
                   encoding="utf-8")
    return rows


def cloud_counts(cfg):
    """Filas de cada archivo contadas EN la nube (SQL Connector + read_files)."""
    if "DATABRICKS_RUNTIME_VERSION" in os.environ:   # dentro de Databricks: la misma consulta con su Spark
        from pyspark.sql import SparkSession
        spark, volume = SparkSession.getActiveSession(), volume_path(cfg)
        return {n: int(spark.sql(f"SELECT COUNT(*) FROM read_files('{volume}/{n}', format => 'parquet')").first()[0])
                for n in (f"{f['service']}_tripdata_{f['year']}-{f['month']:02d}.parquet" for f in cfg["sources"]["files"])}
    from databricks import sql
    host, http_path, token = _env("DATABRICKS_SERVER_HOSTNAME", "DATABRICKS_HTTP_PATH", "DATABRICKS_TOKEN")
    volume, out = volume_path(cfg), {}
    with sql.connect(server_hostname=host.replace("https://", "").strip("/"), http_path=http_path, access_token=token) as conn:
        with conn.cursor() as cur:
            for f in cfg["sources"]["files"]:
                name = f"{f['service']}_tripdata_{f['year']}-{f['month']:02d}.parquet"
                cur.execute(f"SELECT COUNT(*) FROM read_files('{volume}/{name}', format => 'parquet')")
                out[name] = int(cur.fetchone()[0])
    return out
