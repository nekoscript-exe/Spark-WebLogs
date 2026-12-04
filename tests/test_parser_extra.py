import unittest
from src.parser import parsear, hora_local

FECHA = "15/Jul/2009:14:58:59 -0700"


class ParserExtraTests(unittest.TestCase):

    def test_post_con_parametros(self):
        ruta = "/buscar?q=spark&page=2"
        linea = f'192.0.2.10 - - [{FECHA}] "POST {ruta} HTTP/1.1" 200 512'

        self.assertEqual(
            parsear(linea),
            ("192.0.2.10", FECHA, "POST", ruta, "HTTP/1.1", 200, 512)
        )

    def test_protocolo_invalido(self):
        linea = f'192.0.2.10 - - [{FECHA}] "GET / FTP/1.1" 200 512'
        self.assertIsNone(parsear(linea))

    def test_segundos_invalidos(self):
        fecha = "15/Jul/2009:14:58:60 -0700"
        self.assertIsNone(hora_local(fecha))


if __name__ == "__main__":
    unittest.main()
