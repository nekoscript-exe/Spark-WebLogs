#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p DATOS
archivo=DATOS/access_log.gz
url=https://raw.githubusercontent.com/josepgarcia/datos/main/access_log.gz
sha=078835b03b613d220ae5b13dbc4db35df559f9ab6bcc006b9288758a7ec59fbb
verificar() {
    gzip -t "$1"
    printf '%s  %s\n' "$sha" "$1" | sha256sum -c -
    lineas=$(gzip -dc "$1" | wc -l)
    printf 'Líneas: %s\n' "$lineas"
    test "$lineas" -eq 4477843
}
if [[ -e "$archivo" ]]; then
    verificar "$archivo"
    exit
fi
temporal=$(mktemp DATOS/access_log.XXXXXX.tmp)
trap 'rm -f -- "$temporal"' EXIT
if [[ $# -eq 1 ]]; then
    cp -- "$1" "$temporal"
else
    curl --fail --location --retry 3 "$url" -o "$temporal"
fi
verificar "$temporal"
mv -T -- "$temporal" "$archivo"
