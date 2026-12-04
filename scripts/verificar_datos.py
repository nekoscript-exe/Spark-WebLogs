"""Verificación independiente del gzip con biblioteca estándar y sin regex."""
import argparse
from collections import Counter
import gzip
import json
from pathlib import Path
from time import perf_counter


def _token(valor):
    return bool(valor) and not any(c in " \t\r\n\f\v" for c in valor)


def _numero(valor):
    return valor.isascii() and valor.isdecimal()


def decodificar(linea):
    cabecera, comillas, resto = linea.partition('] "')
    peticion, cierre, respuesta = resto.rpartition('" ')
    ip, separador, identidad_y_fecha = cabecera.partition(" - ")
    usuario, corchete, fecha = identidad_y_fecha.rpartition(" [")
    piezas = peticion.split(" ")
    respuesta = respuesta.split(" ")
    if not (comillas and cierre and separador and corchete and usuario and fecha
            and "]" not in fecha and _token(ip)
            and len(piezas) == 3 and all(_token(p) for p in piezas)
            and len(respuesta) == 2):
        return None
    metodo, ruta, protocolo = piezas
    if '"' in metodo:
        return None
    if '"' in ruta or "\\" in ruta:
        caracteres = iter(ruta)
        for caracter in caracteres:
            if caracter == "\\":
                if next(caracteres, None) is None:
                    return None
            elif caracter == '"':
                return None
    version = protocolo.removeprefix("HTTP/").split(".")
    status, bytes_texto = respuesta
    if (not protocolo.startswith("HTTP/") or len(version) > 2
            or not all(_numero(v) for v in version)
            or len(status) != 3 or not _numero(status)):
        return None
    cantidad = None
    if bytes_texto != "-":
        digitos = bytes_texto.lstrip("0") or "0"
        if not _numero(bytes_texto) or len(digitos) > 19:
            return None
        cantidad = int(digitos)
        if cantidad > 2**63 - 1:
            return None
    return ip, fecha, metodo, ruta, protocolo, int(status), cantidad


def interpretar_hora(fecha):
    dia, dos_puntos, reloj_zona = fecha.partition(":")
    reloj, espacio, zona = reloj_zona.partition(" ")
    partes = dia.split("/")
    campos = reloj.split(":")
    if (not dos_puntos or not espacio or len(partes) != 3 or len(campos) != 3
            or list(map(len, partes)) != [2, 3, 4] or not _numero(partes[0])
            or not (partes[1].isascii() and partes[1].isalpha()) or not _numero(partes[2])
            or len(zona) != 5 or zona[0] not in "+-" or not _numero(zona[1:])
            or not all(len(c) == 2 and _numero(c) for c in campos)):
        return None
    hora, minuto, segundo = map(int, campos)
    return hora if hora < 24 and minuto < 60 and segundo < 60 else None


def verificar(archivo):
    inicio = perf_counter()
    originales = descartados = bytes_nulos = 0
    rutas, detalle, ips, errores_ip, horas, codigos = (Counter() for _ in range(6))
    ejemplos = {"validos": [], "descartados": []}
    with gzip.open(archivo, "rt", encoding="utf-8", errors="replace", newline="") as datos:
        for raw in datos:
            originales += 1
            linea = raw.rstrip("\r\n")
            fila = decodificar(linea)
            if fila is None:
                descartados += 1
                if len(ejemplos["descartados"]) < 3:
                    ejemplos["descartados"].append(linea)
                continue
            if len(ejemplos["validos"]) < 3:
                ejemplos["validos"].append(linea)
            ip, fecha, _, ruta, _, status, cantidad = fila
            codigos[status] += 1
            ips[ip] += 1
            bytes_nulos += cantidad is None
            hora = interpretar_hora(fecha)
            if hora is not None:
                horas[hora] += 1
            if 400 <= status < 600:
                errores_ip[ip] += 1
                rutas[ruta] += 1
                detalle[ruta, status] += 1
    validos = sum(codigos.values())
    errores_http = sum(rutas.values())
    assert originales == validos + descartados
    assert sum(ips.values()) == validos
    assert sum(errores_ip.values()) == sum(detalle.values()) == errores_http
    conteos_ip = [{
        "ip": ip, "total_peticiones": total, "total_errores": errores_ip[ip],
        "porcentaje_errores": 100.0 * errores_ip[ip] / total,
        "clasificacion": "sospechosa" if total > 100 and errores_ip[ip] * 2 > total else "habitual",
    } for ip, total in ips.items()]
    sospechosas = sorted((f for f in conteos_ip if f["clasificacion"] == "sospechosa"),
                         key=lambda f: (-f["porcentaje_errores"], -f["total_peticiones"], f["ip"]))
    volumen = sorted(conteos_ip, key=lambda f: (-f["total_peticiones"], f["ip"]))
    return {
        "motor": "Python / biblioteca estándar",
        "metricas": {
            "originales": originales, "validos": validos, "descartados": descartados,
            "porcentaje_descartado": 100 * descartados / originales if originales else 0,
            "bytes_conocidos": validos - bytes_nulos, "horas_interpretables": sum(horas.values()),
            "errores_http": errores_http, "errores_4xx": sum(n for s, n in codigos.items() if 400 <= s < 500),
            "errores_5xx": sum(n for s, n in codigos.items() if 500 <= s < 600),
            "status_min": min(codigos, default=None), "status_max": max(codigos, default=None),
        },
        "ejemplos": ejemplos,
        "top_rutas": [{"ruta": ruta, "total_errores": n}
                      for ruta, n in sorted(rutas.items(), key=lambda x: (-x[1], x[0]))[:10]],
        "detalle_20": [{"ruta": ruta, "status": status, "total_errores": n}
                       for (ruta, status), n in sorted(
                           detalle.items(), key=lambda x: (-x[1], x[0][0], x[0][1]))[:20]],
        "ips_unicas": len(ips),
        "ips_sospechosas": len(sospechosas),
        "sospechosas_10": sospechosas[:10],
        "volumen_10": volumen[:10],
        "horas": [{"hora": h, "total_peticiones": horas[h]} for h in range(24)],
        "segundos": round(perf_counter() - inicio, 3),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--origen", default="DATOS/access_log.gz")
    parser.add_argument("--salida", type=Path, default=Path("resultados/generados/referencia-local.json"))
    args = parser.parse_args()
    resultado = verificar(args.origen)
    args.salida.parent.mkdir(parents=True, exist_ok=True)
    args.salida.write_text(json.dumps(resultado, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(resultado["metricas"], f"en {resultado['segundos']} s")
