"""Análisis histórico con Spark local."""
import os

from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F, types as T

from src.parser import PATRON_HORA, parsear

ESQUEMA = T.StructType([
    T.StructField("ip", T.StringType(), False),
    T.StructField("fecha", T.StringType(), False),
    T.StructField("metodo", T.StringType(), False),
    T.StructField("ruta", T.StringType(), False),
    T.StructField("protocolo", T.StringType(), False),
    T.StructField("status", T.IntegerType(), False),
    T.StructField("bytes", T.LongType(), True),
])


def crear_spark(nombre="Spark-WebLogs", ui=True):
    spark = (SparkSession.builder.appName(nombre)
             .master(os.getenv("WEBLOGS_MASTER", "local[4]"))
             .config("spark.driver.memory", "4g")
             .config("spark.sql.shuffle.partitions", "12")
             .config("spark.ui.enabled", str(ui).lower())
             .config("spark.ui.port", os.getenv("WEBLOGS_SPARK_PORT", "4064"))
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def es_error(status):
    return status.between(400, 599)


def con_hora(df):
    hora = F.regexp_extract("fecha", PATRON_HORA, 1)
    return df.withColumn("hora", F.when(hora != "", hora.cast("int")))


def _evaluar(linea):
    fila = parsear(linea)
    return (True, fila) if fila is not None else (False, linea)


def _conteos_particion(filas):
    total = validos = 0
    for valido, _ in filas:
        total += 1
        validos += int(valido)
    yield total, validos


def calidad(df):
    return df.agg(
        F.count("*").alias("validos"),
        F.count("bytes").alias("bytes_conocidos"),
        F.count("hora").alias("horas_interpretables"),
        F.count(F.when(es_error(F.col("status")), 1)).alias("errores_http"),
        F.count(F.when(F.col("status").between(400, 499), 1)).alias("errores_4xx"),
        F.count(F.when(F.col("status").between(500, 599), 1)).alias("errores_5xx"),
        F.min("status").alias("status_min"),
        F.max("status").alias("status_max"),
    ).first().asDict()


def cargar_historico(spark, archivo, particiones=8):
    """Devuelve DataFrame persistido, métrica de calidad y ejemplos de descarte."""
    bruto = spark.sparkContext.textFile(str(archivo))
    iniciales = bruto.getNumPartitions()
    evaluado = (bruto.repartition(particiones).map(_evaluar)
                .persist(StorageLevel.MEMORY_AND_DISK))
    df = None
    try:
        conteos = evaluado.mapPartitions(_conteos_particion).collect()
        original = sum(total for total, _ in conteos)
        validos = sum(n for _, n in conteos)
        invalidos = (evaluado.filter(lambda par: not par[0]).values().take(3)
                     if original > validos else [])
        registros = evaluado.filter(lambda par: par[0]).values()
        df = con_hora(spark.createDataFrame(registros, ESQUEMA)).persist(
            StorageLevel.MEMORY_AND_DISK
        )
        metricas = calidad(df)
        descartados = original - validos
        assert metricas["validos"] == validos
        return df, {
            **metricas, "originales": original, "descartados": descartados,
            "porcentaje_descartado": 100 * descartados / original if original else 0,
            "particiones_gzip": iniciales, "particiones_parseo": particiones,
        }, invalidos
    except BaseException:
        if df is not None:
            df.unpersist()
        raise
    finally:
        evaluado.unpersist()


def errores_por_ruta(df):
    errores = df.filter(es_error(F.col("status")))
    top = (errores.groupBy("ruta").agg(F.count("*").alias("total_errores"))
           .orderBy(F.desc("total_errores"), "ruta").limit(10))
    detalle = (errores.groupBy("ruta", "status")
               .agg(F.count("*").alias("total_errores"))
               .orderBy(F.desc("total_errores"), "ruta", "status"))
    return top, detalle


def clasificar_ips(totales):
    return (totales
            .withColumn("porcentaje_errores",
                        100.0 * F.col("total_errores") / F.col("total_peticiones"))
            .withColumn("clasificacion", F.when(
                (F.col("total_peticiones") > 100)
                & (F.col("total_errores") * 2 > F.col("total_peticiones")),
                "sospechosa").otherwise("habitual")))


def por_ip(df):
    totales = df.groupBy("ip").agg(
        F.count("*").alias("total_peticiones"),
        F.count(F.when(es_error(F.col("status")), 1)).alias("total_errores"),
    )
    ips = clasificar_ips(totales)
    ventana = Window.partitionBy("clasificacion").orderBy(
        F.desc("porcentaje_errores"), F.desc("total_peticiones"), "ip"
    )
    return ips.withColumn("orden", F.row_number().over(ventana))


def trafico_por_hora(df):
    horas = df.sparkSession.range(24).select(F.col("id").cast("int").alias("hora"))
    trafico = (df.filter(F.col("hora").isNotNull()).groupBy("hora")
               .agg(F.count("*").alias("total_peticiones")))
    return horas.join(trafico, "hora", "left").fillna(0).orderBy("hora")
