"""Contrato del log compartido por el histórico y el flujo."""
import re

_INICIO = r'^(\S+) - [^\r\n]+? \[([^\]\r\n]+)\] "([^\s"]+) '
_RUTA = r'(?:\\\S|[^\s"\\])'
_FIN = r' (HTTP/[0-9]+(?:\.[0-9]+)?)" ([0-9]{3}) (-|[0-9]+)'

PATRON = _INICIO + f"({_RUTA}+)" + _FIN + "$"
# El espacio delimita la ruta. Java puede consumirla sin retroceder por cada carácter.
PATRON_JAVA = _INICIO + f"({_RUTA}++)" + _FIN + r"\z"
PATRON_HORA = (
    r"^[0-9]{2}/[A-Za-z]{3}/[0-9]{4}:([01][0-9]|2[0-3]):"
    r"[0-5][0-9]:[0-5][0-9] [+-][0-9]{4}$"
)
CAMPOS = ("ip", "fecha", "metodo", "ruta", "protocolo", "status", "bytes")
_MAX_LONG = str(2**63 - 1)
_LOG = re.compile(PATRON, re.ASCII)
_HORA = re.compile(PATRON_HORA)


def parsear(linea):
    """Devuelve una tupla tipada o None para un descarte."""
    match = _LOG.fullmatch(linea)
    if match is None:
        return None
    ip, fecha, metodo, ruta, protocolo, status, bytes_texto = match.groups()
    if bytes_texto == "-":
        cantidad = None
    else:
        digitos = bytes_texto.lstrip("0") or "0"
        if (len(digitos), digitos) > (len(_MAX_LONG), _MAX_LONG):
            return None
        cantidad = int(digitos)
    return ip, fecha, metodo, ruta, protocolo, int(status), cantidad


def hora_local(fecha):
    match = _HORA.fullmatch(fecha)
    return int(match[1]) if match else None
