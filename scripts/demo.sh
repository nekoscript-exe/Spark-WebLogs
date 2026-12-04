#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export WEBLOGS_UID="${WEBLOGS_UID:-$(id -u)}" WEBLOGS_GID="${WEBLOGS_GID:-$(id -g)}"
compose=(docker compose -f compose.yaml)
case "${1:-}" in
    iniciar)
        if ! docker info --format '{{.ServerVersion}}'; then
            printf 'Docker no está disponible desde esta terminal.\n' >&2
            exit 1
        fi
        if ! docker image inspect lifelya-spark-weblogs:3.5.8 >/dev/null 2>&1; then
            if [[ -z "${SPARK_WEBLOGS_BASE:-}" ]] &&
                docker image inspect lifelya-rdd-cuaderno:3.5.8 >/dev/null 2>&1; then
                export SPARK_WEBLOGS_BASE=lifelya-rdd-cuaderno:3.5.8
            fi
            "${compose[@]}" build
        fi
        "${compose[@]}" up -d --no-build
        puerto="${WEBLOGS_JUPYTER_HOST_PORT:-8904}"
        curl -fsS --retry 15 --retry-connrefused --retry-delay 1 "http://127.0.0.1:$puerto/login" -o /dev/null
        printf 'JupyterLab responde en http://127.0.0.1:%s/lab\n' "$puerto"
        "${compose[@]}" exec -T cuaderno jupyter server list
        ;;
    validar)
        "${compose[@]}" exec -T cuaderno python3 -c 'import pyspark; print("PySpark", pyspark.__version__)'
        "${compose[@]}" exec -T cuaderno python3 -m unittest discover -s tests -v \
            2>&1 | tee evidencias/pruebas-spark.txt
        ;;
    vivo)
        "${compose[@]}" exec -T cuaderno python3 -m src.streaming \
            2>&1 | tee evidencias/streaming-vivo.txt
        ;;
    notebook)
        "${compose[@]}" exec -T cuaderno python3 scripts/ejecutar_notebook.py
        ;;
    pdf)
        "${compose[@]}" exec -T cuaderno python3 scripts/exportar_pdf.py
        ;;
    estado)
        "${compose[@]}" ps
        ;;
    detener)
        "${compose[@]}" down
        ;;
    *)
        printf 'Uso: %s {iniciar|validar|vivo|notebook|pdf|estado|detener}\n' "$0" >&2
        exit 2
        ;;
esac
