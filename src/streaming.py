"""Structured Streaming de archivos con agregados acumulados."""
import argparse
import json
from pathlib import Path
from time import monotonic
from uuid import uuid4

from pyspark.sql import functions as F

from scripts.dividir_logs import dividir
from scripts.simular_streaming import publicar
from src.analytics import con_hora, crear_spark, es_error
from src.parser import CAMPOS, PATRON_JAVA


def parsear_stream(lineas):
    tokens = lineas.select(*[
        F.regexp_extract("value", PATRON_JAVA, indice).alias(campo)
        for indice, campo in enumerate(CAMPOS, 1)
    ])
    tipados = tokens.withColumns({
        "status": F.expr("try_cast(status as int)"),
        "bytes_num": F.expr("try_cast(bytes as bigint)"),
    })
    valido = (F.col("status").isNotNull()
              & ((F.col("bytes") == "-") | F.col("bytes_num").isNotNull()))
    return con_hora(tipados.withColumn("valido", valido).drop("bytes")
                    .withColumnRenamed("bytes_num", "bytes"))


def iniciar_flujo(spark, entrada, checkpoint, guardar_lote):
    lineas = spark.readStream.option("maxFilesPerTrigger", 1).text(str(entrada))
    log = parsear_stream(lineas)
    grupo = F.when(~F.col("valido"), -2).otherwise(F.coalesce("hora", F.lit(-1)))
    acumulado = log.groupBy(grupo.alias("hora")).agg(
        F.count("*").alias("total_lineas"),
        F.count(F.when(F.col("valido"), 1)).alias("total_peticiones"),
        F.count(F.when(F.col("valido") & es_error(F.col("status")), 1))
        .alias("total_errores"),
    )
    return (acumulado.writeStream.outputMode("complete")
            .trigger(processingTime="10 seconds")
            .option("checkpointLocation", str(checkpoint))
            .foreachBatch(guardar_lote).start())


def ejecutar_demo(spark, origen="DATOS/access_log.gz", archivos=3,
                  lineas_por_lote=100_000, plazo=160):
    """Publica cada lote tras comprobar el anterior y termina con un límite de espera."""
    if archivos < 2:
        raise ValueError("La demostración requiere al menos dos archivos.")
    corrida = f"demo-{uuid4().hex[:10]}"
    entrada = Path("ENTRADA") / corrida
    lotes = Path("DATOS/lotes_demo") / corrida
    checkpoint = Path("checkpoints") / corrida
    cantidades = dividir(origen, lotes, lineas_por_lote, archivos)
    if len(cantidades) != archivos:
        raise ValueError("El archivo de origen no alcanza para los lotes solicitados.")
    entrada.mkdir(parents=True, exist_ok=False)
    capturas = {}

    def mostrar(df, identificador):
        filas = [fila.asDict() for fila in df.orderBy("hora").collect()]
        capturas[identificador] = {
            "hora_y_calidad": filas,
            "lineas_acumuladas": sum(f["total_lineas"] for f in filas),
            "validos_acumulados": sum(f["total_peticiones"] for f in filas),
            "errores_acumulados": sum(f["total_errores"] for f in filas),
            "descartados_acumulados": sum(f["total_lineas"] for f in filas if f["hora"] == -2),
        }

    consulta = iniciar_flujo(spark, entrada, checkpoint, mostrar)
    evidencia = []
    vencimiento = monotonic() + plazo
    try:
        for nombre, cantidad in cantidades.items():
            publicar(lotes / nombre, entrada)
            print(f"Llegó {entrada / nombre}", flush=True)
            anteriores = {fila["micro_batch"] for fila in evidencia}
            while monotonic() < vencimiento:
                progresos = [p for p in consulta.recentProgress
                             if p["batchId"] not in anteriores and p["numInputRows"] > 0]
                if progresos:
                    progreso = progresos[0]
                    n = progreso["batchId"]
                    assert progreso["numInputRows"] == cantidad
                    fila = {"archivo": nombre, "micro_batch": n,
                            "filas_entrada": cantidad,
                            "duracion_ms": progreso["durationMs"]["triggerExecution"],
                            **capturas[n]}
                    assert fila["lineas_acumuladas"] == sum(
                        f["filas_entrada"] for f in evidencia
                    ) + cantidad
                    assert fila["validos_acumulados"] + fila["descartados_acumulados"] == fila["lineas_acumuladas"]
                    evidencia.append(fila)
                    print(f"Micro-batch {n} | entrada {cantidad:,} | "
                          f"peticiones {fila['validos_acumulados']:,} | "
                          f"errores {fila['errores_acumulados']:,} | "
                          f"descartes {fila['descartados_acumulados']:,}", flush=True)
                    break
                if consulta.awaitTermination(1):
                    raise RuntimeError("La consulta terminó antes de completar los lotes.")
            else:
                raise TimeoutError(f"El flujo no confirmó {nombre} dentro del plazo.")
    finally:
        consulta.stop()
    assert len(evidencia) == archivos and not consulta.isActive
    return {"corrida": corrida, "trigger": "10 seconds", "checkpoint": str(checkpoint),
            "modo": "complete", "consulta_activa_al_final": consulta.isActive,
            "lotes": evidencia}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archivos", type=int, default=3)
    parser.add_argument("--lineas", type=int, default=100_000)
    args = parser.parse_args()
    spark = crear_spark("Spark-WebLogs / Streaming", ui=False)
    try:
        resultado = ejecutar_demo(spark, archivos=args.archivos, lineas_por_lote=args.lineas)
        destino = Path("resultados/generados") / f"{resultado['corrida']}.json"
        destino.parent.mkdir(parents=True, exist_ok=True)
        destino.write_text(json.dumps(resultado, indent=2) + "\n", encoding="utf-8")
        print(f"Evidencia en {destino}")
    finally:
        spark.stop()
