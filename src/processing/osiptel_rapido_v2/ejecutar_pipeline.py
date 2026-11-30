#!/usr/bin/env python3
"""Un solo comando para validar o publicar las 4 fuentes YA existentes en Silver.

Se ejecuta en host Oracle (Ubuntu), llama al Spark del contenedor y mantiene
bitacora de corrida. NO ingiere automaticamente archivos nuevos subidos.
"""
import argparse
import fcntl
import json
import os
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
RUN_DIR = Path(os.getenv("OSIPTEL_RUN_DIR", "/srv/osiptel/evidence/osiptel_multifuente_automatizado"))
SCRIPT_IN_CONTAINER = "/workspace/scripts/" + HERE.name + "/procesar_4_fuentes_spark.py"
SPARK_CONTAINER = "osiptel-bigdata-spark-1"


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def atomic_json(path, obj):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, indent=2, ensure_ascii=False), encoding="utf8")
    tmp.replace(path)


def run(mode, timeout):
    RUN_DIR.mkdir(parents=True, exist_ok=True)
    lockfile = RUN_DIR / ".pipeline.lock"
    with lockfile.open("w") as lf:
        try:
            fcntl.flock(lf, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise SystemExit("Ya existe otra ejecucion del pipeline; no se inicia una segunda.")
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        log_path = RUN_DIR / ("ejecucion_%s_%s.log" % (timestamp, mode.lstrip("-")))
        state_path = RUN_DIR / "estado_actual.json"
        state = dict(fase="EJECUTANDO", modo=mode, inicio_utc=now(),
                     fin_utc=None, exit_code=None, log=str(log_path),
                     nota="F1 Gold validado; F2 F3 F4 son PRELIMINARES")
        atomic_json(state_path, state)
        cmd = ["docker", "exec", SPARK_CONTAINER, "timeout", "-s", "TERM", "-k", "15s",
               str(timeout) + "s", "/opt/spark/bin/spark-submit", SCRIPT_IN_CONTAINER, mode]
        print("COMANDO:", " ".join(cmd), flush=True)
        print("BITACORA:", log_path, flush=True)
        start = time.monotonic()
        try:
            with log_path.open("w", encoding="utf8") as log:
                process = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                           universal_newlines=True, bufsize=1)
                try:
                    # El comando timeout aplica fuera del contenedor solamente al proceso
                    # docker; la cancelacion es segura porque el job Spark no sobrescribe.
                    # Se usa /usr/bin/timeout para cancelar tanto docker exec como proceso.
                    # Aqui se emite salida a medida que Spark la produce.
                    while True:
                        if time.monotonic() - start > timeout:
                            process.terminate()
                            try:
                                process.wait(timeout=8)
                            except subprocess.TimeoutExpired:
                                process.kill()
                            raise TimeoutError("Tiempo maximo agotado: %d s" % timeout)
                        line = process.stdout.readline()
                        if line:
                            log.write(line)
                            log.flush()
                            print(line, end="", flush=True)
                        elif process.poll() is not None:
                            break
                    exit_code = process.wait()
                finally:
                    if process.poll() is None:
                        process.terminate()
                state["exit_code"] = exit_code
                state["fase"] = "COMPLETADO" if exit_code == 0 else "ERROR"
        except Exception as exc:
            state["exit_code"] = 1
            state["fase"] = "ERROR"
            state["error"] = str(exc)
            print("ERROR:", exc, file=sys.stderr, flush=True)
        finally:
            state["fin_utc"] = now()
            atomic_json(state_path, state)
        print("ESTADO_FINAL:", state["fase"], "| codigo:", state["exit_code"], flush=True)
        return state["exit_code"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--preflight", action="store_true")
    group.add_argument("--publish", action="store_true")
    parser.add_argument("--timeout", type=int, default=300)
    args = parser.parse_args()
    sys.exit(run("--preflight" if args.preflight else "--publish", args.timeout))
