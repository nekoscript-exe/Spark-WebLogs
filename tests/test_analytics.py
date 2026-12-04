import gzip
from importlib.util import find_spec
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from test_parser import LINEA

CON_SPARK = find_spec("pyspark") is not None
if CON_SPARK:
    from pyspark.sql import functions as F

    from src.analytics import (ESQUEMA, cargar_historico, clasificar_ips, con_hora,
                               crear_spark, errores_por_ruta, es_error, por_ip,
                               trafico_por_hora)
    from src.parser import parsear
    from src.streaming import parsear_stream


@unittest.skipUnless(CON_SPARK, "PySpark no está instalado en este intérprete")
class SparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = crear_spark("Spark-WebLogs / pruebas", ui=False)

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_rangos_http(self):
        estados = [200, 399, 400, 499, 500, 599, 600]
        df = self.spark.createDataFrame([(s,) for s in estados], ["status"])
        actual = df.filter(es_error(F.col("status"))).orderBy("status").collect()
        self.assertEqual([f.status for f in actual], [400, 499, 500, 599])

    def test_umbrales(self):
        df = self.spark.createDataFrame(
            [("cien", 100, 70), ("mitad", 102, 51), ("estricto", 101, 51)],
            ["ip", "total_peticiones", "total_errores"])
        clasificacion = {f.ip: f.clasificacion for f in clasificar_ips(df).collect()}
        self.assertEqual(clasificacion, {
            "cien": "habitual", "mitad": "habitual", "estricto": "sospechosa",
        })

    def test_agregaciones_y_empates(self):
        a = parsear(LINEA)
        b = parsear(LINEA.replace("GET / ", "GET /z ").replace("403", "500"))
        c = parsear(LINEA.replace("14:", "15:").replace("403", "200"))
        df = con_hora(self.spark.createDataFrame([a, b, c], ESQUEMA))
        top, detalle = errores_por_ruta(df)
        self.assertEqual([(x.ruta, x.total_errores) for x in top.collect()], [("/", 1), ("/z", 1)])
        self.assertEqual([x.status for x in detalle.collect()], [403, 500])
        ip = por_ip(df).collect()
        self.assertEqual(len(ip), 1)
        self.assertEqual((ip[0].total_peticiones, ip[0].total_errores, ip[0].orden), (3, 2, 1))
        horas = trafico_por_hora(df).collect()
        self.assertEqual([r.hora for r in horas], list(range(24)))
        self.assertEqual([r.total_peticiones for r in horas[14:16]], [2, 1])
        self.assertEqual(sum(r.total_peticiones for r in horas), 3)

    def test_conteos_gzip(self):
        with TemporaryDirectory() as temporal:
            archivo = Path(temporal) / "muestra.gz"
            with gzip.open(archivo, "wt") as salida:
                salida.write(f"{LINEA}\nbasura\n{LINEA[:-3]}-\n")
            df, calidad, invalidos = cargar_historico(self.spark, archivo, 2)
            try:
                self.assertEqual(calidad["originales"], calidad["validos"] + calidad["descartados"])
                self.assertEqual((calidad["originales"], calidad["validos"]), (3, 2))
                self.assertEqual(calidad["bytes_conocidos"], 1)
                self.assertEqual(invalidos, ["basura"])
                self.assertEqual(calidad["particiones_gzip"], 1)
            finally:
                df.unpersist()

    def test_paridad_regex_stream(self):
        datos = [LINEA, LINEA[:-3] + "-", LINEA[:-3] + str(2**63), "invalida",
                 LINEA.replace("HTTP/1.1", "HTTP/2"), LINEA.replace("14:", "28:"),
                 LINEA.replace("GET / ", f"GET /{'x' * 8000} ")]
        df = self.spark.createDataFrame(list(enumerate(datos)), ["indice", "value"])
        # El índice se codifica en el orden del único bloque local de esta prueba.
        filas = parsear_stream(df.coalesce(1)).collect()
        for linea, fila in zip(datos, filas):
            esperado = parsear(linea)
            self.assertEqual(fila.valido, esperado is not None)
            if esperado is not None:
                self.assertEqual(tuple(fila[c] for c in ESQUEMA.fieldNames()), esperado)
