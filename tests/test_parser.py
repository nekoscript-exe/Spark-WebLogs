import gzip
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from scripts.dividir_logs import dividir
from scripts.simular_streaming import publicar
from scripts.verificar_datos import decodificar, interpretar_hora
from src.parser import hora_local, parsear

FECHA = "15/Jul/2009:14:58:59 -0700"
LINEA = f'192.0.2.1 - - [{FECHA}] "GET / HTTP/1.1" 403 202'


class ParserTests(unittest.TestCase):
    def test_registro_y_tipos(self):
        fila = parsear(LINEA)
        self.assertEqual(fila, ("192.0.2.1", FECHA, "GET", "/", "HTTP/1.1", 403, 202))
        self.assertIs(type(fila[-2]), int)
        self.assertIs(type(fila[-1]), int)
        self.assertEqual(decodificar(LINEA), fila)

    def test_variantes_observadas(self):
        usuario = LINEA.replace("- - [", "- The Associates [")
        sin_usuario = LINEA.replace("- - [", '- "" [')
        ruta = r'/displaytitle.php?id=361\"%20and%20\"x'
        escapada = LINEA.replace("GET / ", f"GET {ruta} ")
        for variante in (usuario, sin_usuario, escapada):
            with self.subTest(variante=variante):
                self.assertIsNotNone(parsear(variante))
                self.assertEqual(parsear(variante), decodificar(variante))
        self.assertEqual(parsear(escapada)[3], ruta)

    def test_bytes_nulos_y_cero(self):
        self.assertIsNone(parsear(LINEA[:-3] + "-")[-1])
        self.assertEqual(parsear(LINEA[:-3] + "0")[-1], 0)
        self.assertEqual(parsear(LINEA[:-3] + "0000")[-1], 0)

    def test_rango_long(self):
        self.assertEqual(parsear(LINEA[:-3] + str(2**63 - 1))[-1], 2**63 - 1)
        self.assertIsNone(parsear(LINEA[:-3] + str(2**63)))
        self.assertIsNone(parsear(LINEA[:-3] + "9" * 4500))

    def test_registros_invalidos(self):
        invalidos = ("", "texto", LINEA + " basura", LINEA[:-4], LINEA[:-3] + "abc",
                     LINEA.replace("HTTP/1.1", ""), LINEA.replace("403", "NaN"),
                     LINEA.replace(f"[{FECHA}]", "[]"), LINEA.replace("GET /", "GET"))
        for invalido in invalidos:
            with self.subTest(invalido=invalido):
                self.assertIsNone(parsear(invalido))
                self.assertIsNone(decodificar(invalido))

    def test_hora_literal_y_limites(self):
        casos = {FECHA: 14, FECHA.replace("-0700", "+1200"): 14,
                 FECHA.replace("14:58:59", "00:00:00"): 0,
                 FECHA.replace("14:58:59", "23:59:59"): 23,
                 FECHA.replace("14:", "24:"): None,
                 FECHA.replace("58:", "60:"): None, "fecha rota": None}
        for fecha, esperado in casos.items():
            with self.subTest(fecha=fecha):
                self.assertEqual(hora_local(fecha), esperado)
                self.assertEqual(interpretar_hora(fecha), esperado)


class ArchivosTests(unittest.TestCase):
    def test_particion_y_publicacion_sin_sobrescribir(self):
        with TemporaryDirectory() as temporal:
            base = Path(temporal)
            origen = base / "log.gz"
            with gzip.open(origen, "wb") as salida:
                salida.write(b"uno\ndos\ntres\n")
            lotes = base / "lotes"
            self.assertEqual(dividir(origen, lotes, 2),
                             {"lote-0001.log": 2, "lote-0002.log": 1})
            preparar = lotes / "lote-0001.log"
            entrada = base / "ENTRADA"
            publicado = publicar(preparar, entrada)
            self.assertEqual(publicado.read_bytes(), b"uno\ndos\n")
            with self.assertRaises(FileExistsError):
                publicar(preparar, entrada)
            self.assertEqual(list(entrada.iterdir()), [publicado])
