#!/usr/bin/env python3
"""NEXUS publico: navegador de datos + demo F1 aislada + PDF controlado.

Reemplaza unicamente panel_nexus_public.py. No cambia el panel interno 8767,
Spark oficial, datasets historicos ni la configuracion de Funnel.
"""
import json
import os
import re
import secrets
import subprocess
import sys
import threading
import time
from collections import deque
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import panel_pruebas_nexus as base
from panel_pruebas_nexus import Handler as NexusHandler, ThreadingHTTPServer, send, OUT, QUARANTINE

PORT = int(os.environ.get('OSIPTEL_TEST_PANEL_PORT', '8769'))
ROOT = Path(os.environ.get('OSIPTEL_RUN_DIR', '/srv/osiptel/evidence/nexus_public_demo'))
JOBS = ROOT / 'web_jobs'
MAX_PDF = 15 * 1024 * 1024
MAX_XLSX = 20 * 1024 * 1024
MAX_QUARANTINE = 200 * 1024 * 1024
LIMIT_LOCK = threading.Lock()
UPLOADS = deque()
PDF_EVALS = deque()
PDF_INGESTS = deque()
XLSX_RUNS = deque()
PDF_SEMAPHORE = threading.BoundedSemaphore(1)
JOB_ID = re.compile(r'^[0-9a-f]{32}$')
PDF_NAME = re.compile(r'^[0-9a-f]{12}_[^/\\]{1,130}\.pdf$', re.I)
XLSX_NAME = re.compile(r'^[0-9a-f]{12}_[^/\\]{1,130}\.xlsx$', re.I)
WORKER = Path(__file__).with_name('nexus_excel_worker.py')

# Se modifica unicamente el HTML en memoria de este proceso publico.
# Los botones internos de administracion no deben aparecer como acciones ejecutables anonimas.
original_html = base.HTML
original_html = re.sub(
    r'<details><summary>Acciones administrativas del pipeline \(pueden escribir datos\)</summary>.*?</details>',
    '<div class="controls"><a class="btn alt" href="/demo#pruebas">Ver 6 pruebas y procesar archivos</a></div>',
    original_html, count=1, flags=re.S)
original_html = original_html.replace(
    '</nav>',
    '<a class="navlink" href="/demo" title="Nueva ingesta">'
    '<span>↥</span><span>Procesar archivos</span></a></nav>', 1)
base.HTML = original_html

DEMO_PAGE = r'''<!doctype html>
<html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>OSIPTEL NEXUS | Ingesta y validacion</title>
<style>
:root{font-family:system-ui,-apple-system,Segoe UI,sans-serif;color-scheme:dark;background:#0c1625;color:#eaf4fa}
*{box-sizing:border-box}body{max-width:1100px;margin:auto;padding:22px 18px 64px}
a{color:#75e7d1}header{display:flex;align-items:center;justify-content:space-between;gap:18px;flex-wrap:wrap}
h1{font-size:clamp(1.6rem,4vw,2.4rem);margin:24px 0 8px}.muted{color:#aabccb}.hint{font-size:.9rem;color:#b9ccd9}
section{background:#172739;border:1px solid #2e455a;border-radius:14px;padding:20px;margin-top:18px}
h2{font-size:1.22rem;margin:0 0 10px}button{background:#47d7ba;color:#091822;border:0;border-radius:9px;padding:12px 16px;font-weight:750;cursor:pointer;margin:6px 7px 6px 0}
button:disabled{opacity:.4;cursor:default}input{max-width:100%;padding:10px;border:1px solid #6e8491;border-radius:8px;color:#edf7ff;background:#0e1c2d}
code{overflow-wrap:anywhere}pre{white-space:pre-wrap;overflow-wrap:anywhere;background:#0e1c2d;border-radius:8px;padding:14px;line-height:1.45;min-height:2em}
.tag{display:inline-block;background:#244453;border-radius:25px;padding:5px 11px;margin:4px 4px 4px 0;font-size:.88rem}
.ok{color:#8bffdb}.warn{color:#ffcf83}.steps{display:flex;flex-wrap:wrap;gap:12px}.steps span{background:#0e1c2d;border-radius:10px;padding:10px 13px;flex:1;min-width:140px}
</style></head><body>
<header><strong>OSIPTEL NEXUS · Laboratorio de ingesta</strong><a href="/">← Volver al observatorio</a></header>
<h1>Procesar archivos nuevos</h1><p class="muted">Prueba trazable de Excel F1 y de documentos PDF. Las publicaciones de demostracion no sustituyen los indicadores oficiales.</p>
<section id="excel"><h2>1. Excel de conexiones de Internet fijo (F1)</h2>
<p class="hint">Se admite un archivo .xlsx compatible con hoja <code>Dataset</code> y encabezados de OSIPTEL. Maximo 20 MB. El resultado se guarda en un espacio HDFS aislado por SHA-256.</p>
<input type="file" id="excelFile" accept=".xlsx,application/vnd.openxmlformats-officedocument.spreadsheetml.sheet">
<div><button id="excelBtn" onclick="sendExcel()">Subir y ejecutar Bronze → Silver → Gold</button></div>
<div class="steps"><span id="stepUpload">Carga: pendiente</span><span id="stepBronze">Bronze: pendiente</span><span id="stepSilver">Silver: pendiente</span><span id="stepGold">Gold: pendiente</span></div>
<p class="hint" id="excelState">Sin ejecucion</p><pre id="excelResult">Selecciona un Excel compatible con F1.</pre></section>
<section id="pdf"><h2>2. PDF documental (F2, F3, F4)</h2>
<p class="hint">El PDF se evalua antes de ingestar. Solo los documentos con una clasificacion unica valida y extraccion completa pueden ingresar a Bronze y Silver. Gold requiere una revision humana posterior; no hay aprobacion automatica.</p>
<input type="file" id="pdfFile" accept=".pdf,application/pdf">
<div><button id="pdfBtn" onclick="evalPdf()">Subir y evaluar PDF</button><button id="ingestBtn" onclick="ingestPdf()" disabled>Procesar PDF → Bronze y Silver</button></div>
<p class="hint" id="pdfState">Sin documento</p><pre id="pdfResult">Ningun PDF evaluado.</pre></section>
<section id="pruebas"><h2>3. Seis pruebas de integracion</h2>
<p class="hint">Estas pruebas verifican infraestructura, HDFS, Spark, idempotencia, decisiones e interfaz. No equivalen a procesar un archivo nuevo. Se muestran los resultados existentes; la ejecucion administrativa sigue restringida.</p>
<button onclick="refreshTests()">Actualizar resultados registrados</button><p id="testState" class="muted">Consultando...</p><pre id="tests">Sin resultados.</pre></section>
<p class="hint">Servicio publico sin inicio de sesion. No cargues documentos confidenciales. Las ejecuciones y tamaños estan limitados para proteger el servidor.</p>
<script>
const TOKEN=__DEMO_TOKEN__;
let excelJob=localStorage.getItem('nexus_demo_excel_job')||'', pdfName='';
const $=id=>document.getElementById(id);
async function api(url,opt={}){
 const headers={...(opt.headers||{})};if(opt.method==='POST')headers['X-CSRF']=TOKEN;
 const r=await fetch(url,{...opt,headers});let x;try{x=await r.json()}catch(e){throw Error('HTTP '+r.status)}
 if(!r.ok)throw Error(x.error||x.mensaje||'HTTP '+r.status);return x;
}
function result(id,obj){$(id).textContent=typeof obj==='string'?obj:JSON.stringify(obj,null,2)}
function updateSteps(s){
 const fase=s.fase||'';const done=s.resultado?.estado==='DEMO_BRONZE_SILVER_GOLD_VERIFICADO';
 $('stepUpload').textContent='Carga: completada';
 $('stepBronze').textContent='Bronze: '+(done?'verificado':(fase==='PROCESANDO_SPARK'?'en proceso':'pendiente'));
 $('stepSilver').textContent='Silver: '+(done?'verificado':(fase==='PROCESANDO_SPARK'?'en proceso':'pendiente'));
 $('stepGold').textContent='Gold: '+(done?'verificado':(fase==='PROCESANDO_SPARK'?'en proceso':'pendiente'));
}
async function sendExcel(){
 const f=$('excelFile').files[0];if(!f||!f.name.toLowerCase().endsWith('.xlsx')){result('excelResult','Selecciona un .xlsx compatible');return}
 $('excelBtn').disabled=true;$('excelState').textContent='Subiendo archivo...';
 try{
   const u=await api('/api/upload?filename='+encodeURIComponent(f.name),{method:'POST',body:f,headers:{'Content-Type':'application/octet-stream'}});
   $('excelState').textContent='Archivo en cuarentena. Solicitando ejecucion...';
   const x=await api('/api/demo/excel/run?file='+encodeURIComponent(u.archivo),{method:'POST'});
   excelJob=x.job;localStorage.setItem('nexus_demo_excel_job',excelJob);
   await pollExcel();
 }catch(e){$('excelState').textContent='Error: '+e.message;result('excelResult',e.message);$('excelBtn').disabled=false}
}
async function pollExcel(){
 if(!excelJob)return;
 try{
   const s=await api('/api/demo/excel/status?job='+encodeURIComponent(excelJob));
   $('excelState').textContent='Ejecucion '+excelJob.slice(0,12)+' · '+s.fase;
   result('excelResult',s.resultado||s.error||s.detalle||s);
   updateSteps(s);
   if(s.fase==='COMPLETADO'||s.fase==='ERROR'||s.fase==='OCUPADO'){$('excelBtn').disabled=false;return}
   setTimeout(pollExcel,3000);
 }catch(e){$('excelState').textContent='Error consultando ejecucion: '+e.message;$('excelBtn').disabled=false}
}
async function evalPdf(){
 const f=$('pdfFile').files[0];if(!f||!f.name.toLowerCase().endsWith('.pdf')){result('pdfResult','Selecciona un PDF');return}
 $('pdfBtn').disabled=true;$('ingestBtn').disabled=true;$('pdfState').textContent='Subiendo PDF...';
 try{
   const u=await api('/api/upload?filename='+encodeURIComponent(f.name),{method:'POST',body:f,headers:{'Content-Type':'application/octet-stream'}});
   pdfName=u.archivo;
   $('pdfState').textContent='Evaluando PDF...';
   const x=await api('/api/evaluar-pdf?file='+encodeURIComponent(pdfName),{method:'POST'});
   $('pdfState').textContent='Evaluacion completada. Puedes solicitar ingesta, si las validaciones lo permiten.';
   result('pdfResult',x);$('ingestBtn').disabled=false;
 }catch(e){$('pdfState').textContent='Error: '+e.message;result('pdfResult',e.message)}
 finally{$('pdfBtn').disabled=false}
}
async function ingestPdf(){
 if(!pdfName)return;$('ingestBtn').disabled=true;
 try{
   const x=await api('/api/nuevo/ingestar?file='+encodeURIComponent(pdfName),{method:'POST'});
   result('pdfResult',x);$('pdfState').textContent='Ingesta documental solicitada. Consultando estado...';pollPdf();
 }catch(e){$('pdfState').textContent='No se pudo ingresar PDF: '+e.message;result('pdfResult',e.message)}
}
async function pollPdf(){
 if(!pdfName)return;
 try{
   const s=await api('/api/nuevo/estado?file='+encodeURIComponent(pdfName));
   const st=s.proceso||{};$('pdfState').textContent='PDF: '+(st.estado||'sin estado');
   result('pdfResult',st);
   if(st.estado==='SOLICITADO'||st.estado==='EJECUTANDO')setTimeout(pollPdf,4000);
 }catch(e){$('pdfState').textContent='Error de estado: '+e.message}
}
async function refreshTests(){
 try{const x=await api('/api/pruebas');const r=x.reporte;
 if(!r){$('testState').textContent='No hay reporte de seis pruebas generado.';result('tests','Puedes ejecutar las pruebas desde el acceso administrativo.');return}
 const ok=(r.pruebas||[]).filter(v=>v.estado==='OK').length;
 $('testState').textContent='Resultado registrado: '+ok+'/6 OK · '+(r.estado||'Sin estado');
 result('tests',(r.pruebas||[]).map(v=>((v.estado==='OK'?'✓':'✕')+' '+v.prueba+' · '+v.estado+(v.error?' · '+v.error:''))).join('\n'));
 }catch(e){$('testState').textContent='Error: '+e.message}
}
refreshTests();if(excelJob){$('excelBtn').disabled=true;pollExcel()}
</script></body></html>'''


def quota(queue, limit):
    now = time.monotonic()
    with LIMIT_LOCK:
        while queue and now - queue[0] > 3600:
            queue.popleft()
        if len(queue) >= limit:
            return False
        queue.append(now)
        return True


def get_json(path):
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return None


def dump_json(path, payload):
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    temp = path.with_name('.' + path.name + '.' + secrets.token_hex(5))
    temp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding='utf-8')
    os.chmod(temp, 0o600)
    os.replace(temp, path)


def serve_html(handler, content):
    raw = content.encode('utf-8')
    handler.send_response(200)
    handler.send_header('Content-Type', 'text/html; charset=utf-8')
    handler.send_header('Cache-Control', 'no-store')
    handler.send_header('X-Content-Type-Options', 'nosniff')
    handler.send_header('Content-Security-Policy', "frame-ancestors 'self'")
    handler.send_header('Content-Length', str(len(raw)))
    handler.end_headers()
    handler.wfile.write(raw)


class PublicHandler(NexusHandler):
    def do_GET(self):
        u = urlparse(self.path)
        route = u.path
        if route == '/demo':
            return serve_html(self, DEMO_PAGE.replace('__DEMO_TOKEN__', json.dumps(base.TOKEN)))
        if route == '/api/demo/excel/status':
            job = parse_qs(u.query).get('job', [''])[0]
            if not JOB_ID.fullmatch(job):
                return send(self, 400, {'error': 'Identificador invalido'})
            state = get_json(JOBS / (job + '.json'))
            if state is None:
                return send(self, 404, {'error': 'Ejecucion no encontrada'})
            allowed = ('job', 'fase', 'detalle', 'resultado', 'error')
            return send(self, 200, {k: state[k] for k in allowed if k in state})
        if route == '/api/nuevo/estado':
            # El procesador original valida el nombre y consulta un estado aislado.
            return super().do_GET()
        if route == '/api/run-status':
            return send(self, 200, {'estado': {'tarea': 'demo_publica', 'fase': 'ACCESO PUBLICO'},
                                     'log': 'Acciones administrativas generales deshabilitadas'})
        if route == '/api/uploads':
            return send(self, 200, {'archivos': []})
        if route not in ('/', '/api/kpis', '/api/predicciones', '/api/pruebas',
                         '/api/decisiones', '/api/evaluacion-pdf'):
            return send(self, 403, {'error': 'Consulta restringida'})
        return super().do_GET()

    def do_POST(self):
        u = urlparse(self.path)
        route = u.path
        if route not in ('/api/upload', '/api/evaluar-pdf', '/api/nuevo/ingestar',
                         '/api/demo/excel/run'):
            return send(self, 403, {'error': 'Operacion administrativa bloqueada'})
        if self.headers.get('X-CSRF') != base.TOKEN:
            return send(self, 403, {'error': 'Token de solicitud no valido'})
        if route == '/api/upload':
            name = parse_qs(u.query).get('filename', [''])[0].strip()
            name = os.path.basename(name).replace('\\', '_')
            suffix = Path(name).suffix.lower()
            if not name or len(name) > 130 or suffix not in ('.pdf', '.xlsx'):
                return send(self, 400, {'error': 'Solo se admiten PDF y XLSX'})
            try:
                size = int(self.headers.get('Content-Length', '-1'))
            except ValueError:
                size = -1
            if size < 1 or size > (MAX_PDF if suffix == '.pdf' else MAX_XLSX):
                return send(self, 413, {'error': 'Limite: PDF 15 MB; Excel 20 MB'})
            QUARANTINE.mkdir(parents=True, exist_ok=True)
            total = sum(p.stat().st_size for p in QUARANTINE.iterdir()
                        if p.is_file() and not p.is_symlink())
            if total + size > MAX_QUARANTINE:
                return send(self, 507, {'error': 'Cuota total de cuarentena agotada'})
            if not quota(UPLOADS, 20):
                return send(self, 429, {'error': 'Limite de cargas por hora'})
            return super().do_POST()
        if route == '/api/evaluar-pdf':
            name = parse_qs(u.query).get('file', [''])[0]
            if not PDF_NAME.fullmatch(name):
                return send(self, 400, {'error': 'Identificador PDF invalido'})
            pdf = QUARANTINE / name
            if not pdf.is_file() or pdf.is_symlink():
                return send(self, 404, {'error': 'PDF no encontrado'})
            with pdf.open('rb') as reader:
                head = reader.read(5)
            if pdf.stat().st_size > MAX_PDF or head != b'%PDF-':
                return send(self, 415, {'error': 'Contenido PDF no valido'})
            if not quota(PDF_EVALS, 30):
                return send(self, 429, {'error': 'Limite de evaluaciones por hora'})
            if not PDF_SEMAPHORE.acquire(blocking=False):
                return send(self, 429, {'error': 'Hay otra evaluacion en curso'})
            try:
                return super().do_POST()
            finally:
                PDF_SEMAPHORE.release()
        if route == '/api/nuevo/ingestar':
            name = parse_qs(u.query).get('file', [''])[0]
            if not PDF_NAME.fullmatch(name):
                return send(self, 400, {'error': 'Identificador PDF invalido'})
            # Evitar que documentos distintos lancen varios Spark jobs simultaneamente.
            pdf_states = ROOT / 'pdf_nuevos_controlados'
            with LIMIT_LOCK:
                for prior in pdf_states.glob('*.json') if pdf_states.is_dir() else []:
                    current = get_json(prior) or {}
                    if current.get('estado') in ('SOLICITADO', 'EJECUTANDO') and \
                            time.time() - prior.stat().st_mtime < 900:
                        return send(self, 409, {'error': 'Ya hay una ingesta PDF activa'})
            if not quota(PDF_INGESTS, 3):
                return send(self, 429, {'error': 'Limite de 3 ingestas PDF por hora'})
            # La ruta heredada exige evaluacion SHA-256, familia F2-F4,
            # extraccion completa y no duplicacion. Nunca autorizar /api/nuevo/aprobar.
            return super().do_POST()
        if route == '/api/demo/excel/run':
            name = parse_qs(u.query).get('file', [''])[0]
            if not XLSX_NAME.fullmatch(name):
                return send(self, 400, {'error': 'Identificador XLSX invalido'})
            path = QUARANTINE / name
            if not path.is_file() or path.is_symlink() or not (0 < path.stat().st_size <= MAX_XLSX):
                return send(self, 404, {'error': 'Excel en cuarentena no encontrado o demasiado grande'})
            if not WORKER.is_file():
                return send(self, 503, {'error': 'Procesador Excel no instalado'})
            with LIMIT_LOCK:
                # Se usa el mismo cerrojo para evitar dos solicitudes simultaneas.
                for old in JOBS.glob('*.json') if JOBS.is_dir() else []:
                    st = get_json(old) or {}
                    if st.get('fase') in ('SOLICITADO', 'PREPARANDO', 'PROCESANDO_SPARK') \
                            and time.time() - old.stat().st_mtime < 1200:
                        return send(self, 409, {'error': 'Ya existe una ejecucion de Excel activa'})
                now = time.monotonic()
                while XLSX_RUNS and now - XLSX_RUNS[0] > 3600:
                    XLSX_RUNS.popleft()
                if len(XLSX_RUNS) >= 3:
                    return send(self, 429, {'error': 'Limite de 3 pipelines Excel por hora'})
                XLSX_RUNS.append(now)
                job = secrets.token_hex(16)
                dump_json(JOBS / (job + '.json'), {'job': job, 'archivo': name, 'fase': 'SOLICITADO',
                                                  'detalle': 'En cola para procesamiento'})
                try:
                    with (JOBS / (job + '.worker.log')).open('ab') as log:
                        subprocess.Popen([sys.executable, str(WORKER), '--job', job],
                                         cwd=str(WORKER.parent), stdout=log,
                                         stderr=subprocess.STDOUT, start_new_session=True,
                                         close_fds=True)
                except OSError as exc:
                    dump_json(JOBS / (job + '.json'), {'job': job, 'fase': 'ERROR',
                                                     'error': 'No se pudo iniciar el procesador'})
                    return send(self, 503, {'error': 'No se pudo iniciar la ejecucion'})
            return send(self, 202, {'job': job, 'mensaje': 'Pipeline solicitado'})


if __name__ == '__main__':
    OUT.mkdir(parents=True, exist_ok=True)
    JOBS.mkdir(parents=True, exist_ok=True)
    server = ThreadingHTTPServer(('127.0.0.1', PORT), PublicHandler)
    print('NEXUS publico: http://127.0.0.1:%d/ | /demo' % PORT, flush=True)
    server.serve_forever()
