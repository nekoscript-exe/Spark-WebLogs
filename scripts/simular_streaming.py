"""Publica archivos completos a intervalos desde una carpeta de preparación."""
import argparse
import os
import shutil
import tempfile
from pathlib import Path
from time import sleep


def publicar(origen, entrada):
    origen, entrada = Path(origen), Path(entrada)
    entrada.mkdir(parents=True, exist_ok=True)
    destino = entrada / origen.name
    fd, temporal = tempfile.mkstemp(prefix=".pendiente-", dir=entrada)
    try:
        with os.fdopen(fd, "wb") as salida, origen.open("rb") as datos:
            shutil.copyfileobj(datos, salida)
            salida.flush()
            os.fsync(salida.fileno())
        # Crea el nombre visible de forma atómica y falla si ya existe.
        os.link(temporal, destino)
    finally:
        Path(temporal).unlink(missing_ok=True)
    return destino


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lotes", default="DATOS/lotes")
    parser.add_argument("--entrada", default="ENTRADA")
    parser.add_argument("--intervalo", type=float, default=12)
    parser.add_argument("--max-lotes", type=int)
    args = parser.parse_args()
    if args.intervalo < 0 or (args.max_lotes is not None and args.max_lotes < 1):
        parser.error("El intervalo debe ser no negativo y la cantidad de lotes positiva.")
    pendientes = sorted(Path(args.lotes).glob("lote-*.log"))[:args.max_lotes]
    if not pendientes:
        parser.error("No hay lotes preparados.")
    for indice, lote in enumerate(pendientes):
        if indice:
            sleep(args.intervalo)
        print("Llegó", publicar(lote, args.entrada), flush=True)
