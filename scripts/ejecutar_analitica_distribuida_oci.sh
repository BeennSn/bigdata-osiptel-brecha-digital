#!/usr/bin/env bash

set -euo pipefail

PAQUETE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

PUBLICAR=false

case "${1:-}" in
    --publicar)
        PUBLICAR=true
        shift
        ;;
    "")
        ;;
    *)
        echo "Uso: $0 [--publicar]"
        exit 2
        ;;
esac

test "$#" -eq 0

IMAGEN="osiptel-spark-axel:4.3-py311-estable"
RED="osiptel-bigdata_osiptel_net"

SALIDA="$PAQUETE/results/pipeline_distribuido"

mkdir -p "$SALIDA"

RUN=$(mktemp -d "$SALIDA/ejecucion.XXXXXXXX")

chmod 2770 "$RUN"

HDFS_BASE="hdfs://namenode:8020/user/spark/osiptel_analitica_cluster"
HDFS_RUN="$HDFS_BASE/results/$(basename "$RUN")"

LOG="$RUN/pipeline_distribuido.log"

echo "=== PIPELINE DISTRIBUIDO OSIPTEL ==="
echo "Inicio UTC: $(date -u)"
echo "Salida local: $RUN"
echo "Salida HDFS: $HDFS_RUN"

printf '%s\n' "$HDFS_RUN" > "$RUN/hdfs_uri.txt"

docker run --rm \
  --name osiptel-pipeline-distribuido \
  --hostname osiptel-pipeline-distribuido \
  --network "$RED" \
  --pull=never \
  --cpus=1 \
  --memory=2g \
  --group-add "$(id -g)" \
  --mount "type=bind,source=$PAQUETE/src,target=/codigo,readonly" \
  --mount "type=bind,source=$RUN,target=/salida" \
  -e "HDFS_BASE=$HDFS_BASE" \
  -e "HDFS_RUN=$HDFS_RUN" \
  -e PYSPARK_PYTHON=/opt/py311/bin/python \
  -e PYSPARK_DRIVER_PYTHON=/opt/py311/bin/python \
  --entrypoint /bin/bash \
  "$IMAGEN" \
  -lc '
    set -euo pipefail
    umask 002

    NACIONAL="hdfs://namenode:8020/data/gold/osiptel_historico_nacional_f1/v2_b6e4155ae58e8f9106d8"

    TERRITORIAL="hdfs://namenode:8020/data/gold/osiptel_historico_territorial_f1/v2_b6e4155ae58e8f9106d8"

    HOGARES="hdfs://namenode:8020/data/mart_documental_curado/f4_hogares_internet_narrativa_verificados/v1_17b651ac372a96fb18fa"

    MODELO="$HDFS_BASE/models/random_forest_operativo"

    spark_distribuido() {
      /opt/spark/bin/spark-submit \
        --master spark://spark-master:7077 \
        --deploy-mode client \
        --driver-memory 1g \
        --executor-memory 512m \
        --executor-cores 1 \
        --conf spark.cores.max=3 \
        --conf spark.dynamicAllocation.enabled=false \
        --conf spark.scheduler.minRegisteredResourcesRatio=1.0 \
        --conf spark.driver.host=osiptel-pipeline-distribuido \
        --conf spark.driver.bindAddress=0.0.0.0 \
        --conf spark.hadoop.dfs.replication=3 \
        --conf spark.hadoop.fs.defaultFS=file:/// \
        "$@"
    }

    echo "=== FASE 1: INFERENCIA DISTRIBUIDA ==="

    spark_distribuido \
      /codigo/analitica/inferencia.py \
      --gold "$TERRITORIAL" \
      --modelo "$MODELO" \
      --salida /salida/inferencia \
      --salida-parquet "$HDFS_RUN/inferencia/fact_predicciones"

    test -s /salida/inferencia/predicciones.json

    echo "=== FASE 2: MODELO DIMENSIONAL Y KPIS ==="

    spark_distribuido \
      /codigo/analitica/consumo.py \
      --nacional "$NACIONAL" \
      --territorial "$TERRITORIAL" \
      --hogares "$HOGARES" \
      --predicciones "$HDFS_RUN/inferencia/fact_predicciones" \
      --salida /salida/consumo \
      --salida-parquet "$HDFS_RUN/consumo"

    test -s /salida/consumo/kpis.json

' 2>&1 | tee "$LOG"

echo "=== FASE 3: VALIDACION DE RESULTADOS ==="

python3 - "$RUN" <<'PY' 2>&1 | tee -a "$LOG"
import json
import sys
from pathlib import Path

base = Path(sys.argv[1])

pred = json.loads(
    (base / "inferencia/predicciones.json").read_text()
)

kpis = json.loads(
    (base / "consumo/kpis.json").read_text()
)

assert pred["estado"] == "INFERENCIA_COMPLETADA"
assert kpis["estado"] == "CONSUMO_COMPLETADO"

assert len(pred["predicciones"]) == 25
assert pred["territorios"] == 25
assert len(kpis["tablas"]) == 12
assert len(kpis["kpis"]) == 5
assert pred["modelo"] == kpis["modelo"]

print("25 predicciones: OK")
print("12 tablas dimensionales: OK")
print("5 KPIs: OK")
print("Identidad del modelo: OK")
print("VALIDACION COMPLETADA")
PY

ln -s "$(basename "$RUN")" "$RUN/enlace"
mv -Tf "$RUN/enlace" "$SALIDA/actual"

if "$PUBLICAR"; then

    echo "=== FASE 4: PUBLICACION AL DASHBOARD ===" | tee -a "$LOG"

    readlink -f /srv/osiptel/analitica/actual         > "$RUN/dashboard_anterior.txt"

    bash "$PAQUETE/scripts/publicar_analitica_oci.sh" "$RUN"         2>&1 | tee -a "$LOG"

    python3 - "$RUN" <<'VERIFY' 2>&1 | tee -a "$LOG"
import json
import sys
from pathlib import Path
from urllib.request import urlopen

base = Path(sys.argv[1])

for endpoint, clave, archivo in [
    ("predicciones", "predicciones",
     "inferencia/predicciones.json"),
    ("kpis", "reporte",
     "consumo/kpis.json")
]:
    with urlopen(
        f"http://127.0.0.1:8767/api/{endpoint}",
        timeout=15
    ) as respuesta:
        assert respuesta.status == 200
        datos = json.load(respuesta)

    esperado = json.loads((base / archivo).read_text())

    if isinstance(datos.get(clave), dict):
        datos = datos[clave]

    assert datos == esperado, endpoint

    print(endpoint, "| HTTP 200 | CONTENIDO VALIDADO")

print("DASHBOARD DISTRIBUIDO VALIDADO")
VERIFY

else
    echo "Publicacion omitida. Usar --publicar para actualizar el dashboard."
fi

echo "=== PIPELINE DISTRIBUIDO COMPLETADO ===" | tee -a "$LOG"
echo "Fin UTC: $(date -u)" | tee -a "$LOG"
echo "Resultados locales: $SALIDA/actual"
echo "Resultados HDFS: $HDFS_RUN"
echo "Evidencia: $LOG"
