"""Vistas de publicación para datos de logs."""
import re

_CONSULTA = re.compile(r"\?|%3f|#", re.IGNORECASE)
_DIRECCION = re.compile(r"(?:[\w.+-]+(?:@|%40)[\w.-]+|\b(?:[0-9]{1,3}\.){3}[0-9]{1,3}\b)", re.IGNORECASE)


class VistaPublica:
    """Asigna alias durante una ejecución y oculta parámetros de URLs."""

    def __init__(self):
        self.alias = {}

    def ip(self, valor):
        if valor in ("100 peticiones", "50% de errores", "ambos superados"):
            return valor
        if valor not in self.alias:
            self.alias[valor] = f"IP-{len(self.alias) + 1:03d}"
        return self.alias[valor]

    def registro(self, fila):
        visible = fila.copy()
        if "ip" in visible:
            visible["ip"] = self.ip(visible["ip"])
        if "ruta" in visible:
            partes = _CONSULTA.split(visible["ruta"], maxsplit=1)
            ruta = _DIRECCION.sub("[redactado]", partes[0])
            visible["ruta"] = ruta + ("?[redactado]" if len(partes) > 1 else "")
        return visible

    def historico(self, datos):
        visible = {k: v for k, v in datos.items() if k != "ejemplos"}
        for campo in ("top_rutas", "detalle_20", "sospechosas_10", "volumen_10"):
            visible[campo] = [self.registro(fila) for fila in datos[campo]]
        return visible
