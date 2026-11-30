
#!/usr/bin/env bash

set -euo pipefail

PAQUETE="$(realpath "${1:?Indicar ruta del paquete analitico}")"
IMAGEN="osiptel-spark-axel:4.3-py311-estable"
RED="osiptel-bigdata_osiptel_net"

test -f "$PAQUETE/scripts/ejecutar_analitica.sh"
test -d "$PAQUETE/models/random_forest_operativo"

mkdir -p "$PAQUETE/results"
mkdir -p "$PAQUETE/../logs"

chmod 2770 "$PAQUETE/results"

LOG="$PAQUETE/../logs/pipeline_$(date -u +%Y%m%d_%H%M%S).log"

echo "=== PIPELINE ANALITICO EN ORACLE OCI ==="
echo "Imagen: $IMAGEN"
echo "Paquete: $PAQUETE"
echo "Registro: $LOG"

docker run --rm \
  --pull=never \
  --network "$RED" \
  --group-add "$(id -g)" \
  --mount "type=bind,source=$PAQUETE,target=$PAQUETE,readonly" \
  --mount "type=bind,source=$PAQUETE/results,target=$PAQUETE/results" \
  --workdir "$PAQUETE" \
  --entrypoint /bin/bash \
  "$IMAGEN" \
  -lc '
    set -e
    umask 002

    export PYSPARK_PYTHON=python3.11
    export PYSPARK_DRIVER_PYTHON=python3.11
    export PATH="/opt/spark/bin:$PATH"

    export SPARK_CONF_DIR=$(mktemp -d)

    printf "%s\n" \
      "spark.hadoop.fs.defaultFS file:///" \
      "spark.ui.enabled false" \
      > "$SPARK_CONF_DIR/spark-defaults.conf"

    export OSIPTEL_F1_NACIONAL="hdfs://namenode:8020/data/gold/osiptel_historico_nacional_f1/v2_b6e4155ae58e8f9106d8"

    export OSIPTEL_F1_TERRITORIAL="hdfs://namenode:8020/data/gold/osiptel_historico_territorial_f1/v2_b6e4155ae58e8f9106d8"

    export OSIPTEL_F4="hdfs://namenode:8020/data/mart_documental_curado/f4_hogares_internet_narrativa_verificados/v1_17b651ac372a96fb18fa"

    export OSIPTEL_MODELO="file://$PWD/models/random_forest_operativo"

    export SPARK_MASTER="local[2]"

    bash scripts/ejecutar_analitica.sh

' 2>&1 | tee "$LOG"

echo "=== PUBLICANDO RESULTADOS AL DASHBOARD ==="

bash "$PAQUETE/scripts/publicar_analitica_oci.sh" \
    "$PAQUETE/results/pipeline_analitico/actual" \
    2>&1 | tee -a "$LOG"

echo "=== EJECUCION OCI FINALIZADA CORRECTAMENTE ==="
echo "Evidencia: $LOG"
