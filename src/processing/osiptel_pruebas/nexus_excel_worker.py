#!/usr/bin/env python3
"""Worker F1 limitado: una ejecucion Spark por vez; log y estado persistentes.

Solo procesa un identificador generado por el servidor; no acepta comandos externos.
"""
import argparse
import fcntl
import hashlib
import json
import os
import re
import subprocess
import sys
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.getenv('OSIPTEL_RUN_DIR', '/srv/osiptel/evidence/nexus_public_demo'))
JOBS = ROOT / 'web_jobs'
QUARANTINE = ROOT / 'cuarentena_upload'
PREPARER = Path('/srv/osiptel/scripts/osiptel_demo_f1/preparar_excel.py')
SPARK_SCRIPT = '/workspace/scripts/osiptel_demo_f1/pipeline_demo_f1_spark.py'
CONTAINER = 'osiptel-bigdata-spark-1'
MAX_XLSX = 20 * 1024 * 1024


def atom(path, data):
    temp = path.with_name('.' + path.name + '.new')
    temp.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding='utf-8')
    os.chmod(temp, 0o600)
    os.replace(temp, path)


def state(path, current, phase, detail='', **kwargs):
    current.update(fase=phase, detalle=detail,
                   actualizado_utc=datetime.now(timezone.utc).isoformat(timespec='seconds'), **kwargs)
    atom(path, current)


def digest(path):
    h = hashlib.sha256()
    with path.open('rb') as f:
        for b in iter(lambda: f.read(1024 * 1024), b''):
            h.update(b)
    return h.hexdigest()


def zip_check(path):
    if not zipfile.is_zipfile(path):
        raise ValueError('El archivo cargado no es un XLSX valido')
    with zipfile.ZipFile(path) as z:
        names = set(z.namelist())
        if not {'[Content_Types].xml', 'xl/workbook.xml'}.issubset(names):
            raise ValueError('No es un libro XLSX de Office')
        files = z.infolist()
        if len(files) > 3000 or sum(x.file_size for x in files) > 300 * 1024 * 1024:
            raise ValueError('Libro XLSX demasiado complejo')
        if any(x.file_size > 260 * 1024 * 1024 or
               x.filename.startswith('/') or '..' in Path(x.filename).parts for x in files):
            raise ValueError('Contenido XLSX inseguro o demasiado grande')


def run(args, timeout, log_path):
    with log_path.open('ab') as f:
        f.write(('\nEXEC ' + args[0] + ' a las ' + datetime.now(timezone.utc).isoformat() + '\n').encode())
        f.flush()
        proc = subprocess.run(args, stdout=f, stderr=subprocess.STDOUT, timeout=timeout,
                              check=False)
        if proc.returncode:
            raise RuntimeError('Proceso fallo (codigo %d); revisar bitacora privada' % proc.returncode)


def execute(job):
    state_path = JOBS / (job + '.json')
    current = json.loads(state_path.read_text(encoding='utf-8'))
    name = current.get('archivo', '')
    if not re.fullmatch(r'[0-9a-f]{12}_[^/\\]{1,130}\.xlsx', name, re.I):
        raise ValueError('Nombre de archivo invalido')
    pdf = QUARANTINE / name
    if not pdf.is_file() or pdf.is_symlink() or not (0 < pdf.stat().st_size <= MAX_XLSX):
        raise ValueError('Archivo Excel ausente, simbolico o demasiado grande')
    log_path = JOBS / (job + '.pipeline.log')
    lock_path = JOBS / 'pipeline_excel.lock'
    with lock_path.open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            state(state_path, current, 'OCUPADO', 'Ya existe otro pipeline F1 en ejecucion')
            return
        state(state_path, current, 'PREPARANDO', 'Comprobando formato XLSX y preparando CSV')
        zip_check(pdf)
        sha = digest(pdf)
        # Solo archivos del esquema F1; el preparador comprueba encabezados y datos.
        run([sys.executable, str(PREPARER), '--input', str(pdf)], 300, log_path)
        prep_root = ROOT / 'excel_f1' / sha[:20]
        csv_path = prep_root / 'conexiones_fuente1.csv'
        meta_path = prep_root / 'preparacion.json'
        if not csv_path.is_file() or not meta_path.is_file():
            raise RuntimeError('Preparacion no genero CSV y manifiesto')
        meta = json.loads(meta_path.read_text(encoding='utf-8'))
        if meta.get('sha256_origen') != sha or meta.get('filas_procesadas', 0) < 1:
            raise RuntimeError('Manifiesto de Excel inconsistente')
        # Rutas temporales unicas por SHA + job para evitar mezclar cargas.
        prefix = '/tmp/nexus_' + job
        xlsx_in = prefix + '.xlsx'
        csv_in = prefix + '.csv'
        json_in = prefix + '.json'
        state(state_path, current, 'PROCESANDO_SPARK', 'Publicando Bronze, Silver y Gold aislados mediante Spark')
        run(['docker', 'cp', str(pdf), CONTAINER + ':' + xlsx_in], 90, log_path)
        run(['docker', 'cp', str(csv_path), CONTAINER + ':' + csv_in], 90, log_path)
        run(['docker', 'cp', str(meta_path), CONTAINER + ':' + json_in], 90, log_path)
        try:
            run(['docker', 'exec', CONTAINER, 'timeout', '650s',
                 '/opt/spark/bin/spark-submit', SPARK_SCRIPT, '--mode', 'publish',
                 '--excel', xlsx_in, '--csv', csv_in, '--meta', json_in], 690, log_path)
            outcomes = [line.split('=', 1)[1] for line in log_path.read_text(
                encoding='utf-8', errors='replace').splitlines() if line.startswith('RESULTADO_NEXUS=')]
            if len(outcomes) != 1:
                raise RuntimeError('Spark no emitio un resultado inequívoco')
            result = json.loads(outcomes[0])
            if result.get('estado') != 'DEMO_BRONZE_SILVER_GOLD_VERIFICADO' or result.get('sha256') != sha:
                raise RuntimeError('Spark no confirmo las tres capas')
            # No exponemos rutas internas del host ni las bitacoras en la API publica.
            public = {k: result[k] for k in ('estado', 'sha256', 'filas',
                       'periodos', 'total_conexiones_historicas', 'grupos_gold', 'silver', 'gold') if k in result}
            state(state_path, current, 'COMPLETADO', 'Tres capas publicadas y verificadas', resultado=public)
        finally:
            # Solo se borran los archivos temporales de ESTE trabajo dentro de Spark.
            try:
                subprocess.run(['docker', 'exec', CONTAINER, 'rm', '-f',
                                xlsx_in, csv_in, json_in], timeout=35,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            except (OSError, subprocess.TimeoutExpired):
                pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--job', required=True)
    job = parser.parse_args().job
    if not re.fullmatch('[0-9a-f]{32}', job):
        raise SystemExit('Identificador de ejecucion invalido')
    state_path = JOBS / (job + '.json')
    if not state_path.is_file():
        raise SystemExit('Ejecucion no encontrada')
    current = json.loads(state_path.read_text(encoding='utf-8'))
    try:
        execute(job)
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired, zipfile.BadZipFile) as exc:
        # El usuario recibe mensajes sin rutas, trazas, ni archivos privados.
        msg = ('Tiempo maximo agotado' if isinstance(exc, subprocess.TimeoutExpired) else
               str(exc)[:220])
        state(state_path, current, 'ERROR', 'No se completo el pipeline', error=msg)
        print('ERROR_JOB:', repr(exc), file=sys.stderr, flush=True)


if __name__ == '__main__':
    main()
