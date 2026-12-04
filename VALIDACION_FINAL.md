# Validación final · Spark-WebLogs

**Ubicación** · `/home/azael/Proyectos/Spark-WebLogs` en Lifelya.

**Estado** · Validación técnica completa. El notebook conserva las salidas de las diez celdas de código y ninguna contiene errores de ejecución. El repositorio público y el PDF definitivo están disponibles. [Repositorio](https://github.com/nekoscript-exe/Spark-WebLogs) · [PDF](evidencias/Proyecto4.pdf)

## Entorno y reproducibilidad

| Componente | Verificación |
| --- | --- |
| Lifelya | Ubuntu 26.04.1 LTS, Git 2.53.0, Docker 29.10.1 y Compose 5.8.1 |
| Contenedor | Python 3.10.12, Java 17.0.17, Spark/PySpark 3.5.8, JupyterLab 4.4.10 y Matplotlib 3.10.7 |
| JupyterLab | HTTP 200 en http://127.0.0.1:8904/lab con sesión autenticada |
| Spark UI | HTTP 200 en http://127.0.0.1:4064/jobs/. Las capturas muestran Jobs y SQL; la interfaz está disponible mientras vive la sesión Spark |
| Base pública | Construcción verificada desde `apache/spark:3.5.8-scala2.12-java17-python3-ubuntu` en Linux amd64. La configuración fija el digest |
| Dataset | CRC y 4,477,843 líneas. SHA-256 coincide con la descarga directa del profesor |
| Git | Repositorio público `nekoscript-exe/Spark-WebLogs`. Rama predeterminada `main` con seguimiento de `origin/main` |

La aplicación reutilizó la base local de DataFrames para la corrida original. La prueba separada de la base pública importó Spark, JupyterLab y Matplotlib. El README explica la construcción en un equipo que no tiene las imágenes de las prácticas.

```bash
cd ~/Proyectos/Spark-WebLogs
./scripts/descargar_datos.sh
./scripts/demo.sh iniciar
./scripts/demo.sh validar
./scripts/demo.sh notebook
./scripts/demo.sh vivo
./scripts/demo.sh estado
```

## Histórico ejecutado

| Medida | Resultado Spark |
| --- | ---: |
| Muestra inicial | 1,000 válidas de 1,000 |
| Líneas originales | 4,477,843 |
| Válidas | 4,477,811 |
| Descartadas | 32 · 0.000715% |
| Valores de bytes ausentes | 348,822 |
| Filas válidas con hora interpretable | 4,477,811 |
| Errores 4xx / 5xx | 85,002 / 5 |
| Ruta líder | `/robots.txt` · 51,975 respuestas 404 (61.14% de los errores) |
| IPs únicas / marcadas | 333,919 / 62 |
| IP de mayor volumen, con alias | IP-012 · 158,614 peticiones, 880 errores |
| Pico / mínimo | 08:00 con 327,729 / 22:00 con 81,183 |
| Tiempo Spark hasta agregados y gráficas | 18.185 s |
| Tiempo de referencia Python | 23.212 s |
| Pruebas en el contenedor | 12 de 12 aprobadas en 8.061 s. Revisión posterior, 12 de 12 en 7.265 s |

Spark y Python coincidieron en conteos, las diez rutas principales, el desglose de los primeros veinte pares ruta/estado, ambos rankings de IP y las 24 horas. El CSV completo de Spark contiene 8,979 pares ruta/estado. Como comprobación, al reagrupar el CSV se obtienen las mismas diez rutas. El CSV de IP contiene exactamente las 62 IPs que superaron ambos umbrales. Las peticiones por hora suman las 4,477,811 filas válidas. El gzip se leyó en una partición y el RDD se repartió en ocho antes del parseo.

[Histórico público de Spark](resultados/historico.json) · [Referencia Python](resultados/referencia.json) · [Cotejo](evidencias/cotejo-spark.txt) · [Bitácora de pruebas](evidencias/pruebas-spark.txt)

## Structured Streaming

El notebook y el comando `vivo` procesaron tres archivos distintos de 100,000 líneas por corrida. Se comprobaron los tres commits de cada checkpoint y el cierre de ambas consultas. El trigger fue de 10 segundos y la salida acumulada usó el modo `complete`.

| Micro-batch | Filas del archivo | Peticiones acumuladas | Errores acumulados | Descartes acumulados |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 100,000 | 100,000 | 2,673 | 0 |
| 1 | 100,000 | 200,000 | 5,856 | 0 |
| 2 | 100,000 | 300,000 | 7,659 | 0 |

[JSON de la demo de terminal](resultados/streaming.json) · [Salida de consola](evidencias/streaming-vivo.txt) · [Consulta finalizada en Spark UI](evidencias/spark-ui-streaming.png) · [Detalle gráfico de los tres lotes](evidencias/spark-ui-microbatches.png)

Las dos capturas de Streaming provienen de una repetición corta para registrar la interfaz en vivo. El histórico completo se conservó tal como se ejecutó originalmente.

## Rúbrica del proyecto

| Criterio | Implementación y prueba | Evidencia observada | Estado |
| --- | --- | --- | --- |
| Parseo con regex · 30% | [Parser](src/parser.py), [RDD y esquema](src/analytics.py), pruebas de parser y `test_conteos_gzip` | `sc.textFile` leyó el gzip. Se conservaron 4,477,811 filas y se contabilizaron 32 descartes | Validado |
| Top de errores · 20% | `errores_por_ruta`, `test_rangos_http`, `test_agregaciones_y_empates` | Top 10, desglose por estado y [gráfica](evidencias/spark-errores.png) | Validado |
| Detección de IPs · 25% | `por_ip`, `clasificar_ips`, `test_umbrales` | Window Function sobre una fila por IP, 62 señales y casos límite probados | Validado |
| Tráfico por hora · 15% | `con_hora`, `trafico_por_hora`, `test_hora_literal_y_limites` | Tabla ordenada de 24 horas, conteo conciliado y [gráfica](evidencias/spark-horas.png) | Validado |
| Structured Streaming · 10% | [Consulta](src/streaming.py), [división](scripts/dividir_logs.py), [publicación](scripts/simular_streaming.py) | Tres archivos, tres micro-batches, 300,000 peticiones, checkpoint y cierre | Validado |

[Enunciado oficial de Notion](https://app.notion.com/p/2b57d18e7bfb82f786c4014def43ca40)

## Evidencia y publicación

Se conservaron el notebook, los resúmenes JSON de Spark y Python, las gráficas, las pruebas y las capturas de JupyterLab y Spark UI. La revisión del notebook corrigió el formato a 0.000715%, sustituyó IPs por alias y ocultó texto bruto de los descartes. Los resultados numéricos y las salidas de Spark se conservaron. Los archivos pesados, checkpoints, salidas sin anonimizar y el borrador anterior del PDF quedan fuera de Git.

El enlace real del repositorio aparece al inicio del notebook y del PDF. La exportación se reproduce con `./scripts/demo.sh pdf`. Cada integrante debe contribuir con su propia cuenta para el requisito de colaboración.
