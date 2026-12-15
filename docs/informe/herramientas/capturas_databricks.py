"""Version para Databricks: lee databricks/notebooks/*.ipynb (exportados con sus resultados desde Databricks).
Genera, desde los notebooks ya ejecutados:
 - HTML de cada captura (título de la sección + celdas de código con su salida) en docs/informe/_cap/
 - PNG de los gráficos en docs/informe/imagenes/graf_*.png
Se ejecuta dentro del contenedor, en /workspace."""
import base64
import copy
from pathlib import Path

import nbformat
from nbconvert import HTMLExporter

NB = Path("databricks/notebooks")
CAP = Path("docs/informe/_cap"); CAP.mkdir(parents=True, exist_ok=True)
IMG = Path("docs/informe/imagenes")
nbs = {p.name[:2]: nbformat.read(p, as_version=4) for p in sorted(NB.glob("*.ipynb"))}

OCULTAR_FILAS = "table.dataframe tbody tr:nth-child(n+{}) {{display:none}}"


def cols(visibles):
    return "".join(f"table.dataframe tr>*:nth-child({i}){{display:none!important}}" for i in range(1, 20) if i not in visibles)


# nombre: (notebook, [celdas], css adicional)   — la primera celda markdown se reduce a su título
CAPTURAS = {
    "cap_05_raw_sha": ("01", [7, 8, 9], ""),
    "cap_07_conteos_nube": ("01", [15, 16], ""),
    "cap_06a_inventario": ("01", [12, 13], cols({1, 2, 3, 4, 5, 6, 7})),
    "cap_06b_inventario": ("01", [12, 13], cols({1, 5, 8, 9, 10, 11, 12, 13, 14, 15})),
    "cap_08_estados_lectura": ("01", [19, 20, 22], ""),
    "cap_09_carpetas": ("01", [24, 25], ""),
    "cap_10_diagnostico": ("02", [7, 8, 10], OCULTAR_FILAS.format(16)),
    "cap_11_matriz": ("02", [12, 13], OCULTAR_FILAS.format(24)),
    "cap_12_por_archivo": ("02", [16, 17], ""),
    "cap_13_bronze": ("02", [19, 20, 21], ""),
    "cap_14_clasificacion": ("02", [24, 25], ""),
    "cap_15_cuarentena": ("02", [28, 29], OCULTAR_FILAS.format(10) + cols({1, 2, 3, 4, 7})),
    "cap_15b_evidencias": ("02", [32, 33, 34], ""),
    "cap_16_transformacion": ("03", [9, 10, 14], ""),
    "cap_17_sospechosos": ("03", [16, 17], ""),
    "cap_18_reglas": ("03", [20, 21, 22], ""),
    "cap_19_metricas": ("03", [26, 27], ""),
    "cap_20_outliers": ("03", [30, 31], ""),
    "cap_21_gold": ("03", [33, 34, 35], ""),
    "cap_22_explain": ("03", [41, 42], ""),
    "cap_23_tablas_delta": ("04", [9, 10], ""),
    "cap_26_idempotencia": ("04", [22, 23], ""),
    "cap_27_claves": ("04", [25, 26], ""),
    "cap_28_resumen": ("05", [9, 10], ""),
    "cap_29_calidad_servicio": ("05", [14, 15, 17], ""),
    "cap_30_motivos": ("05", [19, 20], ""),
    "cap_31_efecto": ("05", [22, 23], ""),
    "cap_37_validaciones": ("05", [30, 31], ""),
}

# gráficos: nombre: (notebook, celda)
GRAFICOS = {
    "graf_01_viajes_archivo": ("01", 17), "graf_02_estado_lectura": ("01", 21),
    "graf_03_diagnostico": ("02", 9), "graf_04_disponibilidad": ("02", 14), "graf_05_bronze": ("02", 22),
    "graf_06_clasificacion": ("02", 26), "graf_07_destino_archivos": ("02", 30),
    "graf_08_conciliacion": ("03", 11), "graf_09_sospechosos": ("03", 18), "graf_10_reglas": ("03", 23),
    "graf_11_calidad_periodo": ("03", 28), "graf_12_atipicos": ("03", 32), "graf_13_serie_enero": ("03", 36),
    "graf_14_rutas": ("03", 37), "graf_15_capas": ("03", 40),
    "graf_16_filas_delta": ("04", 11), "graf_17_consulta1": ("04", 17),
    "graf_18_composicion": ("05", 12), "graf_19_calidad_servicio": ("05", 16), "graf_20_motivos": ("05", 21),
    "graf_21_efecto": ("05", 24), "graf_22_tiempos": ("05", 28),
}

ESTILO = """<style>
body{background:#fff!important} .jp-Notebook{padding:6px 10px!important}
.jp-Cell{padding:2px 4px!important} .jp-InputPrompt,.jp-OutputPrompt{min-width:44px!important;font-size:11px!important}
.jp-RenderedHTMLCommon table{font-size:11.5px!important}
.jp-OutputArea-output pre{font-size:11.5px!important}
.jp-RenderedImage{display:none!important}
%s</style></head>"""



LOCAL = {p.name[:2]: nbformat.read(p, as_version=4) for p in sorted(Path("notebooks").glob("*.ipynb"))}


def _clave(c):
    lineas = [l.strip() for l in c.source.strip().splitlines() if l.strip()]
    return (c.cell_type, lineas[0][:50] if lineas else "")


def m(k, i):
    """Indice del notebook local -> indice de la misma celda en el notebook exportado desde Databricks
    (se busca por contenido: Databricks agrega la celda %pip y el 02 una tabla de diferencias)."""
    objetivo = _clave(LOCAL[k].cells[i])
    for j, c in enumerate(nbs[k].cells):
        if _clave(c) == objetivo:
            return j
    return m(k, i - 1) + 1   # celda modificada al adaptarla a Databricks: va justo despues de la anterior


CAPTURAS = {n: (k, [m(k, i) for i in cs], css) for n, (k, cs, css) in CAPTURAS.items()}
GRAFICOS = {n: (k, m(k, i)) for n, (k, i) in GRAFICOS.items()}
exp = HTMLExporter(template_name="lab")
for nombre, (k, celdas, css) in CAPTURAS.items():
    nb = copy.deepcopy(nbs[k])
    sel = []
    for i in celdas:
        c = copy.deepcopy(nb.cells[i])
        if c.cell_type == "markdown":
            c.source = c.source.strip().splitlines()[0]          # solo el título de la sección
        else:
            c.outputs = [o for o in c.outputs if "image/png" not in o.get("data", {})]
            c.execution_count = None          # Databricks exporta el contador en 0
            for o in c.outputs:
                if "execution_count" in o:
                    o["execution_count"] = None
        sel.append(c)
    nb.cells = sel
    html, _ = exp.from_notebook_node(nb)
    (CAP / f"{nombre}.html").write_text(html.replace("</head>", ESTILO % css, 1), encoding="utf-8")

for nombre, (k, i) in GRAFICOS.items():
    png = [o["data"]["image/png"] for o in nbs[k].cells[i].outputs if "image/png" in o.get("data", {})]
    assert png, nombre
    (IMG / f"{nombre}.png").write_bytes(base64.b64decode(png[0]))

print(len(CAPTURAS), "capturas HTML |", len(GRAFICOS), "gráficos")
