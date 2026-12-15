"""Copia de los Parquet desde el Volume de Databricks a RAW, SIN conexion (servidor simulado)."""
import io
import json
from pathlib import Path

import pytest

from src import databricks_volume as dv

ROOT = Path(__file__).resolve().parent.parent
V = "/Volumes/c/s/archivos"
A, B = "yellow_tripdata_2023-01.parquet", "green_tripdata_2023-02.parquet"
DATA = {A: b"PAR1" + b"a" * 3_000_000 + b"PAR1", B: b"PAR1bPAR1"}


@pytest.fixture
def cfg(tmp_path):
    (tmp_path / "audit").mkdir()
    return {"sources": {"databricks_volume": V, "files": [dict(service="yellow", year=2023, month=1),
                                                           dict(service="green", year=2023, month=2)]},
            "resolved": {"raw": str(tmp_path / "raw"), "audit": str(tmp_path / "audit")}}


class Server:
    def __init__(self, data=DATA, cut=0):
        self.data, self.cut, self.calls = data, cut, []

    def __call__(self, path):
        self.calls.append(path)
        if "/fs/directories" in path:
            names = sorted(self.data)
            page = names[1:] if "page_token" in path else names[:1]
            body = {"contents": [{"name": n, "file_size": len(self.data[n])} for n in page]}
            if "page_token" not in path and len(names) > 1:
                body["next_page_token"] = "p2"
            return io.BytesIO(json.dumps(body).encode())
        blob = self.data[path.split("/")[-1]]
        if self.cut:
            self.cut -= 1
            blob = blob[:-5]
        return io.BytesIO(blob)


def test_copia_exacta_en_carpetas_particionadas_e_idempotente(cfg):
    s = Server()
    rows = dv.sync(cfg, log=lambda *_: None, open_url=s)
    dest = Path(cfg["resolved"]["raw"]) / "yellow" / "year=2023" / "month=01" / A
    assert dest.read_bytes() == DATA[A] and [r["status"] for r in rows] == ["COPIADO"] * 2
    antes = sum("/fs/files" in c for c in s.calls)
    again = dv.sync(cfg, log=lambda *_: None, open_url=s)
    assert [r["status"] for r in again] == ["EXISTENTE"] * 2 and sum("/fs/files" in c for c in s.calls) == antes
    assert [r["sha256"] for r in rows] == [r["sha256"] for r in again]


def test_copia_incompleta_se_reintenta_y_no_deja_restos(cfg, monkeypatch):
    monkeypatch.setattr(dv.time, "sleep", lambda s: None)
    dv.sync(cfg, log=lambda *_: None, open_url=Server(cut=2))
    assert not list(Path(cfg["resolved"]["raw"]).rglob("*.part"))
    cfg["resolved"]["raw"] += "2"
    with pytest.raises(OSError):
        dv.sync(cfg, log=lambda *_: None, open_url=Server(cut=9))
    assert not [p for p in Path(cfg["resolved"]["raw"]).rglob("*") if p.is_file()]


def test_archivo_faltante_detiene_el_proceso(cfg):
    with pytest.raises(FileNotFoundError, match="green_tripdata_2023-02"):
        dv.sync(cfg, log=lambda *_: None, open_url=Server({A: DATA[A]}))


def test_credenciales_solo_en_el_entorno(monkeypatch):
    monkeypatch.delenv("DATABRICKS_TOKEN", raising=False)
    with pytest.raises(dv.DatabricksConfigError, match="DATABRICKS_TOKEN"):
        dv._open("/x")
    for f in ["src/databricks_volume.py", "config/etl_config_databricks.yaml", ".env.example"]:
        assert "dapi" not in (ROOT / f).read_text(encoding="utf-8")


def test_los_viajes_no_pasan_por_pandas():
    for f in ["extract", "schema_recovery", "transformations", "quality_rules", "gold_aggregations", "databricks_volume"]:
        t = (ROOT / "src" / f"{f}.py").read_text(encoding="utf-8")
        assert "import pandas" not in t and "toPandas" not in t and "to_pandas" not in t, f
    # En la carga solo se pasa a Pandas el resultado (25 filas como maximo) de las consultas de validacion
    t = (ROOT / "src" / "load_delta.py").read_text(encoding="utf-8")
    assert "import pandas" not in t and t.count("toPandas") == 1 and ".limit(25).toPandas()" in t
