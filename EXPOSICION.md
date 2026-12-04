# Guion de exposición · 7 minutos

Antes de entrar, abre el notebook con sus salidas Spark guardadas. En otra pestaña deja Spark UI y prepara la sección de Streaming. Las cifras son las del notebook ejecutado con Spark 3.5.8 y coinciden con la referencia independiente. Conserva a mano la captura con los tres micro-batches para mostrarla después del lote final.

| Tiempo | Qué mostrar | Qué explicar |
| --- | --- | --- |
| 0:00–0:45 | Portada y un registro del archivo | «Procesamos un registro real de accesos. Cada línea resume una petición y su respuesta. Queríamos ubicar las rutas con más fallos, el patrón por IP y los horarios con más visitas.» |
| 0:45–1:55 | Muestra, regex y conteos | «Probamos primero mil líneas. Spark descomprime el gzip con `sc.textFile`. El archivo genera una partición inicial y repartimos el texto después. La regex admite usuarios autenticados y comillas escapadas. De 4,477,843 líneas, 4,477,811 entraron al análisis y 32 se descartaron, el 0.000715%. El histórico tardó 18.185 segundos desde la lectura hasta los agregados y las gráficas.» |
| 1:55–2:35 | Esquema y filas del DataFrame | «El RDD aporta las filas y el esquema da tipos definidos a Spark. Guardamos la fecha original. Si Apache escribió un guion en bytes, conservamos un NULL. El DataFrame persistido alimenta varias consultas.» |
| 2:35–3:25 | Tabla, barras y desglose HTTP | «Primero contamos errores por ruta. Después vemos qué código aporta ese volumen. `/robots.txt` acumuló 51,975 respuestas 404, cerca del 61% de los errores. En todo el archivo hubo 85,002 respuestas 4xx y cinco 5xx.» |
| 3:25–4:15 | Tabla de IPs y los tres umbrales de prueba | «Agrupamos antes de aplicar la ventana. Eso deja una fila por IP y permite ordenar porcentajes dentro de la clasificación. De 333,919 IPs, 62 superaron simultáneamente 100 peticiones y 50% de errores. La señal indica dónde revisar. Por sí sola es insuficiente como evidencia de ataque.» |
| 4:15–5:00 | Gráfica por hora | «Leemos el reloj como está escrito. La hora pico fue 08:00, con 327,729 peticiones, y la mínima fue 22:00, con 81,183. Las 24 barras suman todas las filas válidas.» |
| 5:00–6:30 | Ejecutar la celda de Streaming. Mostrar la consola y Spark UI | «Ahora simulamos la llegada de datos anteriores. Publicamos tres archivos completos en ENTRADA, uno por vez. Spark lee texto con un trigger de diez segundos y agrega tráfico, errores y descartes. El checkpoint guarda el avance de esta corrida.» Señalar los tres acumulados de 100,000, 200,000 y 300,000 peticiones. Los errores acumulados fueron 2,673, 5,856 y 7,659. En esta demo hubo cero descartes. |
| 6:30–7:00 | Resumen de resultados | «El histórico ubica los errores y los horarios de actividad de todo el archivo. El flujo muestra cómo actualizar esos conteos a medida que llega cada lote. Usamos los mismos criterios de calidad en ambos caminos.» |

## Preguntas técnicas

**¿Por qué repartir después de leer?** Un archivo gzip convencional se lee de forma secuencial desde el bloque comprimido. La repartición distribuye la siguiente etapa de parseo.

**¿Qué pasa con exactamente cien peticiones o exactamente 50% de errores?** Ambos casos quedan como habitual. Solo se marca cuando las dos comparaciones se cumplen de forma estricta.

**¿Cómo sabemos que todas las filas quedaron contabilizadas?** Comparamos el total original, los válidos y los descartes. La referencia independiente leyó el archivo completo con otro parser y el cotejo verificó los siete campos y la hora para cada línea.

**¿Por qué usan Window Function después de agrupar?** Los totales ya están resumidos por IP. La ventana establece un orden determinista dentro de cada clasificación sobre ese conjunto más pequeño.

**¿Por qué el trigger no garantiza un lote cada diez segundos exactos?** Spark programa el chequeo con ese intervalo. Si el procesamiento tarda más o no han llegado archivos, cambia el momento en que se observa un nuevo lote.

**¿Cómo evitan que Spark tome un archivo incompleto?** El productor copia a un temporal oculto. Después de cerrar y sincronizar, crea de una sola vez el nombre visible. Cada archivo tiene un nombre distinto.

**¿Qué guarda el checkpoint?** El progreso de la fuente y el estado de la consulta. Cada ejecución de exposición usa uno nuevo para repetir el escenario con archivos distintos.
