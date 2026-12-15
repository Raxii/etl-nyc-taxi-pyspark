"""Capturas adicionales de la version Databricks (se ejecuta en el contenedor, desde /workspace):
 - cap_03_ejecucion: registro del notebook 00 (pipeline completo), primeras y ultimas lineas
 - cap_25a/b/c_consulta: las tres consultas obligatorias ejecutadas sobre las tablas Delta (notebook 04)"""
import copy
from pathlib import Path

import nbformat
from nbconvert import HTMLExporter

CAP = Path("docs/informe/_cap")
ESTILO = """<style>
body{background:#fff!important} .jp-Notebook{padding:6px 10px!important}
.jp-Cell{padding:2px 4px!important} .jp-InputPrompt,.jp-OutputPrompt{min-width:44px!important;font-size:11px!important}
.jp-RenderedHTMLCommon table{font-size:11.5px!important} .jp-OutputArea-output pre{font-size:11px!important}
.jp-RenderedImage{display:none!important}</style></head>"""
exp = HTMLExporter(template_name="lab")


def guardar(nombre, nb, celdas):
    nb = copy.deepcopy(nb)
    nb.cells = celdas
    for c in nb.cells:
        if c.cell_type == "code":
            c.execution_count = None
            for o in c.outputs:
                if "execution_count" in o:
                    o["execution_count"] = None
    html, _ = exp.from_notebook_node(nb)
    (CAP / f"{nombre}.html").write_text(html.replace("</head>", ESTILO, 1), encoding="utf-8")


# --- registro del pipeline completo (notebook 00)
nb00 = nbformat.read(CAP / "00_ejecutar_pipeline.ipynb", as_version=4)
celda = next(c for c in nb00.cells if c.cell_type == "code" and c.source.startswith("PASOS"))
texto = "".join(o.get("text", "") for o in celda.outputs if o.get("output_type") == "stream")
lineas = texto.splitlines()
clave = [l for l in lineas if "terminado en" in l or "archivos en RAW" in l or "=== Inicio" in l or "=== Fin" in l]
resumen = lineas[:11] + clave
celda = copy.deepcopy(celda)
celda.source = "# Pipeline completo: for nombre in PASOS: ejecutar(nombre)"
celda.outputs = [nbformat.v4.new_output("stream", name="stdout", text="\n".join(resumen) + "\n")]
guardar("cap_03_ejecucion", nb00, [celda])

# --- consultas obligatorias (notebook 04 de Databricks)
nb04 = nbformat.read("databricks/notebooks/04_carga_tablas_delta.ipynb", as_version=4)


def por_titulo(t):
    i = next(i for i, c in enumerate(nb04.cells) if c.cell_type == "markdown" and c.source.startswith(t))
    md = copy.deepcopy(nb04.cells[i])
    md.source = md.source.splitlines()[0]
    return [md, nb04.cells[i + 1]]


guardar("cap_25a_consulta1", nb04, por_titulo("### Consulta 1"))
guardar("cap_25b_consulta2", nb04, por_titulo("### Consulta 2"))
guardar("cap_25c_consulta3", nb04, por_titulo("### Consulta 3"))
print("4 capturas extra")
