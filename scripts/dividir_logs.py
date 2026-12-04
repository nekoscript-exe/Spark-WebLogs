"""Prepara archivos de tamaño fijo en un directorio nuevo."""
import argparse
import gzip
from itertools import islice
from pathlib import Path


def dividir(origen, destino, lineas_por_lote=100_000, max_lotes=None):
    if lineas_por_lote < 1 or (max_lotes is not None and max_lotes < 1):
        raise ValueError("La cantidad de líneas y lotes debe ser positiva.")
    destino = Path(destino)
    destino.mkdir(parents=True, exist_ok=False)
    cantidades = {}
    with gzip.open(origen, "rb") as entrada:
        while max_lotes is None or len(cantidades) < max_lotes:
            lote = list(islice(entrada, lineas_por_lote))
            if not lote:
                break
            nombre = f"lote-{len(cantidades) + 1:04d}.log"
            with (destino / nombre).open("xb") as salida:
                salida.writelines(lote)
            cantidades[nombre] = len(lote)
    return cantidades


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--origen", default="DATOS/access_log.gz")
    parser.add_argument("--destino", default="DATOS/lotes")
    parser.add_argument("--lineas", type=int, default=100_000)
    parser.add_argument("--max-lotes", type=int)
    args = parser.parse_args()
    cantidades = dividir(args.origen, args.destino, args.lineas, args.max_lotes)
    print(f"{len(cantidades)} archivos, {sum(cantidades.values())} líneas.")
    for nombre, cantidad in cantidades.items():
        print(nombre, cantidad)
