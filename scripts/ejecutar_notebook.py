"""Ejecuta el notebook completo y conserva las salidas tras una corrida exitosa."""
from pathlib import Path
import os

import nbformat
from nbclient import NotebookClient

archivo = Path("notebooks/proyecto4.ipynb")
cuaderno = nbformat.read(archivo, as_version=4)
os.environ.pop("WEBLOGS_DEJAR_UI", None)
NotebookClient(cuaderno, timeout=900, kernel_name="python3").execute()
temporal = archivo.with_suffix(".tmp")
nbformat.write(cuaderno, temporal)
temporal.replace(archivo)
print(f"Notebook ejecutado y guardado en {archivo}")
