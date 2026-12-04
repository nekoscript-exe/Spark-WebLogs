# Spark-WebLogs

Proyecto 4 de Manejo Masivo de Datos. El notebook [proyecto4.ipynb](notebooks/proyecto4.ipynb) carga un log Apache con RDD, convierte las solicitudes válidas a DataFrame y analiza errores HTTP, IPs y tráfico horario. Una segunda ejecución simula la llegada de archivos con Structured Streaming.

## Dataset oficial

[access_log.gz del profesor](https://raw.githubusercontent.com/josepgarcia/datos/main/access_log.gz) contiene 4,477,843 líneas. El script verifica el CRC de gzip, SHA-256 y conteo. La huella de la copia local coincide con la descarga directa del repositorio del profesor. El archivo y sus lotes permanecen fuera de Git.

El formato es Apache Common Log. El log registra usuarios autenticados y rutas con comillas escapadas. El parser admite esas variantes y requiere una petición HTTP de tres componentes. Conserva el valor original de la ruta, incluidos parámetros y escapes, para que cada grupo sea trazable. Las líneas que no cumplen el contrato se cuentan como descartes. Los bytes ausentes quedan como `NULL` y la fecha permanece como texto. La hora del día se toma del reloj registrado en esa fecha.

## Estructura y arquitectura

| Ruta | Contenido |
| --- | --- |
| `notebooks/proyecto4.ipynb` | Entrada principal, código, tablas y gráficas |
| `src/parser.py`, `src/analytics.py` | Parser RDD, esquema, agregaciones y clasificación |
| `src/streaming.py`, `src/graficas.py` | Consulta incremental y gráficas |
| `scripts/` | Descarga, lotes, productor, verificación independiente, notebook y PDF |
| `tests/` | Pruebas locales y de PySpark |
| `DATOS/`, `ENTRADA/`, `checkpoints/` | Archivo oficial, preparación, llegada y progreso de cada corrida |
| `resultados/`, `evidencias/` | Métricas, figuras, bitácoras y PDF |
| `compose.yaml`, `Dockerfile` | JupyterLab y Spark en un nodo, con el proyecto montado |

```text
access_log.gz → sc.textFile → repartición → parser Python → DataFrame
                                                           ├─ rutas y códigos HTTP
                                                           ├─ clasificación y ranking de IPs
                                                           └─ tráfico por hora local

access_log.gz → DATOS/lotes* → publicación atómica → ENTRADA/<corrida>
                                                       ↓
                                  readStream.text → regex SQL → agregación acumulada
```

Un gzip convencional se descomprime secuencialmente. Se reparte el RDD de texto después de la lectura y se conservan en caché los resultados del parseo mientras se materializa el DataFrame. Ese DataFrame se reutiliza para las distintas agregaciones y se libera al cerrar el histórico. El ranking por ventana opera sobre una fila por IP.

## Instalación y ejecución

Desde la raíz, en una terminal con acceso a Docker Engine y Compose:

```bash
./scripts/descargar_datos.sh
./scripts/demo.sh iniciar
./scripts/demo.sh validar
./scripts/demo.sh notebook
./scripts/demo.sh pdf
```

La primera orden también verifica una copia instalada. Si GitHub queda inaccesible y ya tienes el archivo oficial, usa `./scripts/descargar_datos.sh ~/Descargas/access_log.gz` desde una copia limpia del proyecto. La verificación compara los bytes con la huella registrada.

`iniciar` reutiliza `lifelya-rdd-cuaderno:3.5.8` si está disponible. En un equipo limpio, Docker descarga la base pública oficial de Apache Spark 3.5.8 fijada por digest en el Dockerfile y en Compose. Se probó construir la imagen directamente sobre la base oficial e importar PySpark, JupyterLab y Matplotlib desde el contenedor resultante. Las versiones comprobadas son Python 3.10.12, Java 17.0.17, Spark/PySpark 3.5.8 y JupyterLab 4.4.10. Compose monta la raíz para persistir cambios en el anfitrión.

Para construir explícitamente con la base oficial, ejecuta desde un clon limpio:

```bash
docker compose build --pull cuaderno
./scripts/demo.sh iniciar
```

Docker necesita acceso a Docker Hub y PyPI durante la primera construcción. En Lifelya se comprobó la variante Linux amd64.

| Interfaz | URL prevista | Disponibilidad |
| --- | --- | --- |
| JupyterLab | http://127.0.0.1:8904/lab | Con el servicio arriba. `iniciar` muestra el enlace con token |
| Spark UI | http://127.0.0.1:4064/jobs/ | Mientras vive la SparkSession del notebook |

Los enlaces se publican solo en loopback. Si Docker indica un puerto ocupado, configura `WEBLOGS_JUPYTER_HOST_PORT` o `WEBLOGS_SPARK_HOST_PORT` en la terminal antes de iniciar. En JupyterLab abre `notebooks/proyecto4.ipynb`. También se puede abrir el notebook en la extensión Jupyter de VS Code y elegir el servidor de JupyterLab mediante su URL con token. Durante la ejecución por terminal conviene cerrar el editor del notebook para evitar guardar encima de sus resultados.

El comando `notebook` ejecuta en orden la muestra de 1,000 líneas, el histórico completo y la demo incremental. El CSV completo de errores por ruta y código y las IPs señaladas quedan en `resultados/generados/`. Las sesiones del histórico y Streaming se terminan al cerrar el notebook por terminal. Para dejar Spark UI visible durante una ejecución interactiva, agrega temporalmente `os.environ["WEBLOGS_DEJAR_UI"] = "1"` después de importar `os` en la primera celda de código. Ejecuta `spark.stop()` al terminar.

## Demostración y pruebas

| Comando | Acción |
| --- | --- |
| `./scripts/demo.sh validar` | Ejecuta unittest dentro del contenedor y guarda `evidencias/pruebas-spark.txt` |
| `./scripts/demo.sh vivo` | Publica tres archivos distintos de 100,000 líneas y espera tres micro-batches confirmados |
| `./scripts/demo.sh estado` | Consulta los recursos Compose del proyecto |
| `./scripts/demo.sh detener` | Retira el servicio y la red de este proyecto |
| `python3 scripts/dividir_logs.py` | Prepara el archivo completo en `DATOS/lotes/` nuevo |
| `python3 scripts/simular_streaming.py --lotes DATOS/lotes --entrada ENTRADA/observar --max-lotes 3` | Publica tres archivos para observar solo el productor |
| `python3 -m unittest discover -s tests -v` | Ejecuta las pruebas disponibles en el intérprete actual |

El notebook y `vivo` ejecutan juntos el productor y el consumidor. Cada corrida apunta a su propia subcarpeta de `ENTRADA/` y a un checkpoint nuevo. El productor escribe primero un temporal oculto y publica el archivo completo mediante un enlace atómico en el mismo directorio. El consumidor acepta un archivo por trigger de 10 segundos, contabiliza descartes y presenta los acumulados en modo `complete`. Se comprueba que cada archivo genera un micro-batch con el número esperado de filas. La hora −2 etiqueta descartes y −1 etiqueta peticiones válidas sin hora interpretable.

## Resultados comprobados

Spark 3.5.8 tardó **18.185 s** desde `textFile` hasta los agregados y las gráficas. La referencia independiente tardó **23.212 s** y coincidió en calidad, diez rutas principales, veinte pares ruta/estado, ambos rankings de IP y las 24 horas. Se validaron también los CSV completos, con 8,979 pares ruta/estado y 62 IPs que superan ambos umbrales.

| Indicador | Resultado |
| --- | ---: |
| Líneas originales | 4,477,843 |
| Válidas | 4,477,811 |
| Descartadas | 32 (0.000715%) |
| Bytes desconocidos | 348,822 |
| Errores 4xx / 5xx | 85,002 / 5 |
| Ruta con más errores | `/robots.txt` · 51,975 respuestas 404 |
| IPs únicas / señaladas | 333,919 / 62 |
| Mayor tráfico | 08:00 · 327,729 |
| Menor tráfico | 22:00 · 81,183 |

`/robots.txt` concentra el 61.14% de los errores. La clasificación por IP usa un umbral estricto y es una señal descriptiva. Las sumas por hora abarcan las 4,477,811 filas válidas. Los 45 lotes cubren el archivo completo. La demo del notebook y la de terminal procesaron cada una tres archivos. Los acumulados fueron 100,000, 200,000 y 300,000 peticiones, con 2,673, 5,856 y 7,659 errores respectivamente. Ambas terminaron con cero descartes. **Las 12 pruebas pasaron** en 8.061 s.

[Histórico Spark](resultados/historico.json) · [Referencia Python](resultados/referencia.json) · [Micro-batches](resultados/streaming.json) · [Validación y rúbrica](VALIDACION_FINAL.md) · [Guion de exposición](EXPOSICION.md)

## Evidencias y entrega

El notebook conserva las salidas reales de sus diez celdas de código. Las dos gráficas y las capturas se obtuvieron de la ejecución. Los ejemplos públicos usan alias de IP y las rutas ocultan parámetros de consulta. Los descartes se presentan sin el texto bruto. El cotejo exacto usa los JSON sin anonimizar en `resultados/generados/`, que permanece fuera de Git. Para reconstruir esa referencia local, ejecuta `python3 scripts/verificar_datos.py`.

| Evidencia | Archivo |
| --- | --- |
| Notebook en el navegador | [JupyterLab](evidencias/jupyterlab-notebook.png) |
| Interfaz de Spark | [Jobs](evidencias/spark-ui-jobs.png) · [SQL](evidencias/spark-ui-sql.png) |
| Consulta incremental | [Consulta finalizada](evidencias/spark-ui-streaming.png) · [Tres micro-batches](evidencias/spark-ui-microbatches.png) |
| Gráficas de Spark | [Errores HTTP](evidencias/spark-errores.png) · [Tráfico por hora](evidencias/spark-horas.png) |
| Verificación | [Cotejo](evidencias/cotejo-spark.txt) · [12 pruebas](evidencias/pruebas-spark.txt) |

La portada del notebook enlaza este repositorio. `./scripts/demo.sh pdf` genera el [PDF definitivo](evidencias/Proyecto4.pdf) a partir de las salidas guardadas. El PDF se entrega en Classroom. En la exposición, abre Spark UI mientras el kernel está activo y usa la demo integrada del notebook para ver la pestaña de Structured Streaming.

## Colaboración

La distribución es provisional. Cada integrante trabaja con su cuenta, en una rama independiente y con cambios revisables.

| Rama propuesta | Módulos y trabajo |
| --- | --- |
| `infra-parser` | Docker, parser e integridad del dataset |
| `dataframe-errores` | Esquema, calidad y resultados por ruta y código |
| `ips-trafico` | Clasificación, ventana y tráfico horario |
| `streaming-documentacion` | Lotes, progreso incremental y evidencia |

Clona el repositorio y crea una rama a partir de `main`. El nombre de rama del ejemplo corresponde a la primera fila. Quienes participen sin acceso de escritura pueden hacer fork y abrir un Pull Request al repositorio original.

```bash
git clone https://github.com/nekoscript-exe/Spark-WebLogs.git
cd Spark-WebLogs
git switch -c infra-parser
./scripts/descargar_datos.sh
./scripts/demo.sh iniciar
./scripts/demo.sh validar
git status
git add <archivos_modificados>
git commit -m "Valida variantes del formato Apache"
git push -u origin infra-parser
```

Abre un Pull Request desde esa rama hacia `main`. Describe el aporte, las pruebas ejecutadas y cualquier cambio en resultados. Para evitar conflictos de salida en el notebook, cada rama puede revisar su código y regenerar el notebook completo después de integrar los módulos. El equipo debe conservar los commits reales de cada persona.

## Fuentes

- [Enunciado del profesor. Proyecto 4](https://app.notion.com/p/2b57d18e7bfb82f786c4014def43ca40)
- [Apache Spark 3.5.8. SparkContext.textFile](https://spark.apache.org/docs/3.5.8/api/python/reference/api/pyspark.SparkContext.textFile.html)
- [Apache Spark 3.5.8. Structured Streaming](https://spark.apache.org/docs/3.5.8/structured-streaming-programming-guide.html)
- [Apache HTTP Server 2.4. Access Log](https://httpd.apache.org/docs/2.4/logs.html#accesslog)
