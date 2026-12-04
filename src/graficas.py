"""Gráficas de los resultados históricos."""
import matplotlib.pyplot as plt
from matplotlib.ticker import StrMethodFormatter


def grafica_rutas(filas):
    etiquetas = [
        f"{i}. {f['ruta'][:47]}{'…' if len(f['ruta']) > 47 else ''}"
        for i, f in enumerate(filas, 1)
    ]
    fig, ax = plt.subplots(figsize=(10, 4.6), layout="constrained")
    barras = ax.barh(etiquetas, [f["total_errores"] for f in filas], color="#176C8F")
    ax.bar_label(barras, fmt="{:,.0f}", padding=4)
    ax.margins(x=0.2)
    ax.invert_yaxis()
    ax.set(title="Rutas con más errores HTTP", xlabel="Errores 4xx y 5xx (peticiones)")
    ax.xaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))
    return fig


def grafica_horas(filas):
    fig, ax = plt.subplots(figsize=(10, 4), layout="constrained")
    horas = [f["hora"] for f in filas]
    ax.bar(horas, [f["total_peticiones"] for f in filas], color="#176C8F")
    ax.set(xticks=horas, title="Peticiones válidas por hora del día",
           xlabel="Hora local registrada (0–23)", ylabel="Peticiones")
    ax.yaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))
    return fig
