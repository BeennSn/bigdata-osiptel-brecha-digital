#!/usr/bin/env bash

set -euo pipefail

ORIGEN="$(realpath "${1:?Indicar ruta de resultados}")"
DESTINO="/srv/osiptel/analitica"

echo "=== PUBLICACION ANALITICA COMPARTIDA ==="

python3 - "$ORIGEN" <<'PY'
import json
import sys
from pathlib import Path

base = Path(sys.argv[1])

kpis = json.loads(
    (base / "consumo/kpis.json").read_text()
)

pred = json.loads(
    (base / "inferencia/predicciones.json").read_text()
)

assert len(kpis["kpis"]) == 5
assert len(kpis["tablas"]) == 12
assert len(pred["predicciones"]) == 25

print("Resultados validados correctamente")
PY

RUN=$(mktemp -d "$DESTINO/ejecucion.XXXXXXXX")

install -m 640 \
    "$ORIGEN/consumo/kpis.json" \
    "$RUN/kpis.json"

install -m 640 \
    "$ORIGEN/inferencia/predicciones.json" \
    "$RUN/predicciones.json"

chmod 2750 "$RUN"

test "$(stat -c %G "$RUN")" = osiptel
test "$(stat -c %G "$RUN/kpis.json")" = osiptel
test "$(stat -c %G "$RUN/predicciones.json")" = osiptel

ln -s "$(basename "$RUN")" "$RUN/enlace"

mv -Tf "$RUN/enlace" "$DESTINO/actual"

echo "=== PUBLICACION COMPARTIDA COMPLETADA ==="

ls -l "$DESTINO/actual/"
