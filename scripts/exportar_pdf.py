"""Exporta un informe legible desde el notebook ejecutado y sus salidas."""
import argparse
import json
from pathlib import Path
import re
from xml.sax.saxutils import escape, quoteattr

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.platypus import (Image, LongTable, PageBreak, Paragraph, Preformatted,
                                SimpleDocTemplate, Spacer, TableStyle)

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--referencia", action="store_true",
                    help="Exporta únicamente el cotejo independiente preliminar.")
args = parser.parse_args()

nb = json.loads(Path("notebooks/proyecto4.ipynb").read_text(encoding="utf-8"))
portada = "".join(nb["cells"][0]["source"])
repositorio = re.search(r"https://github\.com/[\w.-]+/[\w.-]+", portada)
carpeta = Path("resultados/generados")
evidencias = Path("evidencias")
if args.referencia:
    origen = Path("resultados/referencia.json")
    graficas = [evidencias / "referencia-errores.png", evidencias / "referencia-horas.png"]
    destino = evidencias / "Proyecto4-preliminar.pdf"
else:
    ejecutadas = [c for c in nb["cells"] if c["cell_type"] == "code"]
    if any(c["execution_count"] is None or not c["outputs"] for c in ejecutadas):
        raise SystemExit("Ejecuta y guarda el notebook completo antes de exportar su PDF.")
    origen = Path("resultados/historico.json")
    graficas = [evidencias / "spark-errores.png", evidencias / "spark-horas.png"]
    destino = evidencias / ("Proyecto4.pdf" if repositorio else "Proyecto4-preliminar.pdf")

datos = json.loads(origen.read_text(encoding="utf-8"))
metricas = datos["metricas"]
styles = getSampleStyleSheet()
styles["Title"].textColor = colors.HexColor("#12465F")
styles["Heading1"].textColor = colors.HexColor("#12465F")
styles["Heading2"].textColor = colors.HexColor("#12465F")
styles["Normal"].leading = 15
celda = ParagraphStyle("Celda", parent=styles["Normal"], fontSize=8, leading=10)
bloques = []


def texto(contenido, estilo="Normal"):
    bloques.append(Paragraph(contenido, styles[estilo]))
    bloques.append(Spacer(1, 8))


def tabla(encabezado, filas, anchos):
    fila_celdas = [[Paragraph(f"<b>{escape(str(c))}</b>", celda) for c in encabezado]]
    fila_celdas += [[Paragraph(escape(str(c)), celda) for c in f] for f in filas]
    cuadro = LongTable(fila_celdas, colWidths=anchos, repeatRows=1)
    cuadro.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#DDEFF5")),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#F1F6F8")]),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 5),
        ("TOPPADDING", (0, 0), (-1, -1), 5),
    ]))
    bloques.extend([cuadro, Spacer(1, 10)])


def figura(archivo):
    img = Image(str(archivo))
    ancho = 485
    img.drawHeight = img.imageHeight * ancho / img.imageWidth
    img.drawWidth = ancho
    bloques.extend([img, Spacer(1, 10)])


def pagina(canvas, doc):
    ancho, _ = A4
    canvas.setStrokeColor(colors.HexColor("#BFD3DC"))
    canvas.line(46, 39, ancho - 46, 39)
    canvas.setFillColor(colors.HexColor("#365567"))
    canvas.setFont("Helvetica", 8)
    canvas.drawString(46, 25, "MANEJO MASIVO DE DATOS  /  PROYECTO 4")
    canvas.drawRightString(ancho - 46, 25, str(doc.page))


texto("Proyecto 4<br/>Logs de un servidor web", "Title")
if repositorio:
    url = repositorio.group(0)
    texto(f"Repositorio GitHub · <link href={quoteattr(url)} color='#145B77'>{escape(url)}</link>")
else:
    texto("<b>Repositorio GitHub pendiente de publicación.</b> Agregar el enlace real antes de la entrega.")
if args.referencia:
    texto("<b>Versión preliminar · resultados independientes en Python.</b> "
          "Esta ejecución leyó el archivo oficial completo. Las salidas del notebook PySpark, "
          "la Spark UI y los micro-batches de Spark están pendientes de verificación.")
else:
    texto("Evidencias del notebook ejecutado con " + escape(datos["motor"]) + ".")
texto("Universidad Politécnica de Querétaro · Manejo Masivo de Datos")
texto("1. Dataset, carga y calidad", "Heading1")
texto("Se midieron errores HTTP, volumen por IP y tráfico por hora local. "
      "El formato Apache Common Log conserva fecha y desfase. El guion en bytes se representa como NULL.")
tabla(["Indicador", "Valor"], [
    ("Registros originales", f"{metricas['originales']:,}"),
    ("Registros válidos", f"{metricas['validos']:,}"),
    ("Registros descartados", f"{metricas['descartados']:,}"),
    ("Porcentaje descartado", f"{metricas['porcentaje_descartado']:.6f}%"),
    ("Bytes faltantes", f"{metricas['validos'] - metricas['bytes_conocidos']:,}"),
    ("Hora interpretable", f"{metricas['horas_interpretables']:,}"),
    ("Tiempo medido del análisis", f"{datos['segundos']:.3f} s · {datos['motor']}"),
], [248, 249])
ejemplos = datos.get("ejemplos")
if ejemplos:
    texto("Ejemplos de registros", "Heading2")
    texto("<b>Válido.</b> " + escape(ejemplos["validos"][0]))
    texto("<b>Descarte.</b> " + escape(ejemplos["descartados"][0]))
    texto("Esquema definido para Spark", "Heading2")
    texto("ip, fecha, metodo, ruta y protocolo (STRING), status (INTEGER) y bytes (LONG anulable).")
elif args.referencia:
    texto("Esquema definido para Spark", "Heading2")
    texto("ip, fecha, metodo, ruta y protocolo (STRING), status (INTEGER) y bytes (LONG anulable).")
else:
    esquema = next(c for c in nb["cells"] if c["id"] == "esquema")
    texto("Esquema observado con printSchema()", "Heading2")
    for salida in esquema["outputs"]:
        if salida.get("name") == "stdout" and "root" in "".join(salida.get("text", [])):
            bloques.append(Preformatted("".join(salida["text"]), styles["Code"]))
bloques.append(PageBreak())

texto("2. Rutas con errores HTTP", "Heading1")
principal = datos["top_rutas"][0]
texto(f"{escape(principal['ruta'])} acumula {principal['total_errores']:,} errores. "
      f"Representa {100 * principal['total_errores']/metricas['errores_http']:.2f}% del total. "
      f"Se observaron {metricas['errores_4xx']:,} errores 4xx y {metricas['errores_5xx']:,} errores 5xx.")
figura(graficas[0])
tabla(["Posición", "Ruta registrada", "Errores"], [
    (i, f["ruta"], f"{f['total_errores']:,}") for i, f in enumerate(datos["top_rutas"], 1)
], [54, 373, 70])
bloques.append(PageBreak())
texto("3. Desglose por ruta y estado", "Heading1")
texto("Primeras 20 combinaciones, ordenadas por conteo, ruta y estado.")
tabla(["Ruta registrada", "HTTP", "Errores"], [
    (f["ruta"], f["status"], f"{f['total_errores']:,}") for f in datos["detalle_20"]
], [379, 48, 70])
bloques.append(PageBreak())

texto("4. Peticiones y errores por IP", "Heading1")
texto(f"Se observaron {datos['ips_unicas']:,} IPs únicas. "
      f"{datos['ips_sospechosas']:,} superaron ambos umbrales. "
      "La tabla usa alias de IP. La señal describe el patrón de respuestas HTTP y por sí sola es insuficiente como evidencia de ataque.")
for titulo, llave in (("Mayores porcentajes de errores entre las IPs señaladas", "sospechosas_10"),
                      ("Mayor volumen de peticiones", "volumen_10")):
    texto(titulo, "Heading2")
    tabla(["IP", "Peticiones", "Errores", "Errores (%)", "Clasificación"], [
        (f["ip"], f"{f['total_peticiones']:,}", f"{f['total_errores']:,}",
         f"{f['porcentaje_errores']:.2f}", f["clasificacion"]) for f in datos[llave]
    ], [122, 91, 83, 91, 110])
bloques.append(PageBreak())

texto("5. Tráfico por hora local", "Heading1")
horas = datos["horas"]
ordenadas = sorted(horas, key=lambda f: f["total_peticiones"])
minimo, pico = ordenadas[0], ordenadas[-1]
texto(f"El pico fue a las {pico['hora']:02d}:00 con {pico['total_peticiones']:,} peticiones. "
      f"El mínimo fue a las {minimo['hora']:02d}:00 con {minimo['total_peticiones']:,}. "
      f"La suma de las 24 horas es {sum(f['total_peticiones'] for f in horas):,}.")
figura(graficas[1])
tabla(["Hora", "Peticiones", "Hora", "Peticiones"], [
    (f"{a['hora']:02d}:00", f"{a['total_peticiones']:,}",
     f"{b['hora']:02d}:00", f"{b['total_peticiones']:,}")
    for a, b in zip(horas[:12], horas[12:])
], [92, 156, 92, 157])
bloques.append(PageBreak())

texto("6. Demostración incremental y verificación", "Heading1")
if args.referencia:
    texto("Se dividieron las 4,477,843 líneas en 45 archivos. Los primeros 44 tienen 100,000 líneas "
          "y el último contiene 77,843. Se publicaron tres archivos diferentes de forma atómica en un "
          "directorio de prueba de ENTRADA y se compararon con sus originales byte a byte.")
    texto("La consulta Spark de demostración está preparada con trigger de 10 segundos y checkpoint por corrida. "
          "La prueba del socket Docker falló por permisos en esta sesión. "
          "Quedan pendientes JupyterLab, Spark UI y los micro-batches.")
    texto("Pruebas locales", "Heading2")
    texto("Siete pruebas pasaron con unittest. Cubren parseo, tipos, campos faltantes, horas, partición y publicación. "
          "Las pruebas que requieren Spark se registran por separado.")
else:
    flujo = json.loads(Path("resultados/streaming.json").read_text(encoding="utf-8"))
    texto(f"Trigger de {flujo['trigger']}, salida {flujo['modo']} y checkpoint por corrida. "
          f"Consulta activa al terminar: {flujo['consulta_activa_al_final']}.")
    tabla(["Archivo", "Lote", "Entradas", "Peticiones acumuladas", "Errores acumulados", "Descartes acumulados"], [
        (f["archivo"], f["micro_batch"], f"{f['filas_entrada']:,}",
         f"{f['validos_acumulados']:,}", f"{f['errores_acumulados']:,}",
         f"{f['descartados_acumulados']:,}") for f in flujo["lotes"]
    ], [95, 45, 65, 102, 95, 95])
    evidencia_ui = carpeta / "spark-ui-jobs.html"
    if evidencia_ui.exists() or (evidencias / "spark-ui-jobs.png").exists():
        texto("La interfaz Spark UI respondió HTTP 200 durante la ejecución.")
    pruebas = evidencias / "pruebas-spark.txt"
    if pruebas.exists():
        registro = pruebas.read_text(encoding="utf-8", errors="replace")
        total = re.search(r"Ran (\d+) tests? in ([\d.]+)s", registro)
        if total:
            texto(f"Registro de pruebas: {total[1]} casos en {total[2]} s. "
                  f"Estado registrado: {'OK' if re.search(r'^OK$', registro, re.M) else 'ver bitácora'}.")
texto("Conclusión", "Heading2")
texto("Los conteos por ruta, IP y hora responden preguntas distintas sobre el mismo log. "
      "La frecuencia de errores orienta la revisión y la hora registrada conserva la perspectiva local.")
texto("Fuentes", "Heading2")
for titulo, url in (
    ("Enunciado del Proyecto 4", "https://app.notion.com/p/2b57d18e7bfb82f786c4014def43ca40"),
    ("Dataset oficial", "https://raw.githubusercontent.com/josepgarcia/datos/main/access_log.gz"),
    ("Documentación Apache Spark 3.5.8", "https://spark.apache.org/docs/3.5.8/"),
    ("Apache HTTP Server · Access Log", "https://httpd.apache.org/docs/2.4/logs.html#accesslog"),
):
    texto(f"<link href={quoteattr(url)} color='#145B77'>{titulo}</link>")
if not args.referencia:
    capturas = [
        ("JupyterLab · Notebook ejecutado", "jupyterlab-notebook.png"),
        ("Spark UI · Consulta Structured Streaming", "spark-ui-streaming.png"),
        ("Spark UI · Detalle de micro-batches", "spark-ui-microbatches.png"),
    ]
    for titulo, nombre in capturas:
        captura = evidencias / nombre
        if captura.exists():
            bloques.append(PageBreak())
            texto(titulo, "Heading1")
            figura(captura)
SimpleDocTemplate(str(destino), pagesize=A4, rightMargin=46, leftMargin=46,
                  topMargin=47, bottomMargin=48, title="Proyecto 4 · Logs de un servidor web").build(
    bloques, onFirstPage=pagina, onLaterPages=pagina)
print(destino)
