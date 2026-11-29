#!/usr/bin/env python3
"""Panel local en http://127.0.0.1:8767, sin dependencias web externas."""
import hashlib
import re
import json
import os
import secrets
import subprocess
import sys
import uuid
from datetime import datetime,timezone
from http.server import BaseHTTPRequestHandler,ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs,urlparse,unquote

HERE=Path(__file__).resolve().parent
OUT=HERE/'salida'
KPIS=Path(os.getenv(
    'OSIPTEL_KPIS_JSON',
    '/srv/osiptel/analitica/actual/kpis.json'
))
PREDICCIONES=Path(os.getenv(
    'OSIPTEL_PREDICCIONES_JSON',
    '/srv/osiptel/analitica/actual/predicciones.json'
))
RUN=Path(os.getenv('OSIPTEL_RUN_DIR','/srv/osiptel/evidence/osiptel_cierre_curado'))
QUARANTINE=RUN/'cuarentena_upload'
PORT=int(os.getenv('OSIPTEL_TEST_PANEL_PORT','8767'))
TOKEN=secrets.token_urlsafe(32)
MAX_SIZE=600*1024*1024

sys.path.insert(0,str(HERE.parent))
from osiptel_ingesta_pdf_v1 import web_routes as rutas_nuevas

HTML=r'''<!DOCTYPE html>
<html lang="es">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta name="theme-color" content="#080d19">
<title>OSIPTEL NEXUS · Observatorio de Conectividad</title>
<style>
:root{color-scheme:dark;--bg:#080d19;--panel:#101b2d;--panel2:#131f32;--panel3:#0d1727;--bd:rgba(163,198,233,.13);--soft:#90a6bf;--ink:#e9f4ff;--mint:#36dfbe;--cyan:#65c6ff;--violet:#b7a5ff;--red:#ff837f;--amber:#ffce82;--shadow:0 20px 60px rgba(0,0,0,.18);font-family:Inter,ui-sans-serif,system-ui,-apple-system,'Segoe UI',sans-serif;font-synthesis:none;scroll-behavior:smooth}
*{box-sizing:border-box}html{scroll-behavior:smooth}body{margin:0;background:radial-gradient(ellipse 80% 50% at 73% -15%,rgba(38,93,130,.17),transparent 65%),var(--bg);color:var(--ink);font-size:14px;line-height:1.5}button,input,select,textarea{font:inherit}button{cursor:pointer}button:disabled{opacity:.5;cursor:wait}a{color:var(--cyan);text-decoration:none}a:hover{text-decoration:underline}p{line-height:1.65;margin:8px 0}h1,h2,h3,h4{margin:0;letter-spacing:-.028em}h1{font-size:clamp(24px,2.6vw,35px);font-weight:730;line-height:1.15}h2{font-size:18px;font-weight:670}h3{font-size:15px;font-weight:650}h4{font-size:13px}.muted{color:var(--soft)}.small{font-size:12px}.eyebrow{font-size:10px;letter-spacing:.19em;font-weight:760;text-transform:uppercase;color:var(--mint)}.tiny-label{font-size:11px;letter-spacing:.07em;text-transform:uppercase;font-weight:670;color:var(--soft)}.iconline{display:inline-flex;gap:8px;align-items:center}.sr-only{position:absolute;width:1px;height:1px;overflow:hidden;clip:rect(0,0,0,0)}
.app{display:flex;min-height:100vh}.sidebar{width:242px;flex:0 0 242px;background:#090f1d;border-right:1px solid var(--bd);padding:29px 17px 22px;display:flex;flex-direction:column;position:sticky;top:0;align-self:flex-start;height:100vh;overflow-y:auto}.brand{padding:3px 9px 27px;display:flex;gap:13px;align-items:center}.mark{width:40px;height:40px;border-radius:12px;display:grid;place-items:center;background:linear-gradient(135deg,rgba(54,223,190,.18),rgba(93,151,255,.16));border:1px solid rgba(54,223,190,.24);box-shadow:inset 0 0 25px rgba(54,223,190,.08)}.mark svg{width:25px;height:25px}.brandtitle{font-size:17px;font-weight:800;letter-spacing:.03em}.brandsub{font-size:10px;color:#86a3bc;letter-spacing:.18em;text-transform:uppercase;font-weight:700}.nav-heading{font-size:10px;font-weight:720;letter-spacing:.15em;color:#68819f;text-transform:uppercase;padding:20px 16px 9px}.navlink{display:flex;align-items:center;gap:11px;width:100%;border-radius:10px;padding:11px 13px;color:#94a7c3;font-size:13px;font-weight:560;transition:background .15s,color .15s}.navlink:hover,.navlink.active{color:var(--ink);text-decoration:none;background:rgba(68,112,154,.13)}.navlink.active{box-shadow:inset 3px 0 0 var(--mint)}.navlink svg{width:17px;height:17px;stroke-width:1.8;flex-shrink:0}.nav-footer{margin-top:auto;padding:18px 11px 8px;border-top:1px solid var(--bd)}.sysstate{display:flex;gap:9px;align-items:center;font-size:11px;color:#9db5cb;font-weight:650}.live-dot{width:8px;height:8px;background:var(--mint);border-radius:50%;box-shadow:0 0 0 4px rgba(54,223,190,.1),0 0 13px rgba(54,223,190,.4)}.nav-footnote{margin:11px 0 0;color:#6c829b;font-size:11px;line-height:1.65}
.main{flex:1;min-width:0;padding:33px min(3.2vw,52px) 70px;max-width:1820px;margin:0 auto}.topline{display:flex;justify-content:space-between;gap:15px;align-items:center;margin-bottom:26px}.breadcrumb{display:flex;gap:9px;align-items:center;color:#8197b1;font-size:12px}.breadcrumb b{color:#cbd9e7;font-weight:650}.statuspills{display:flex;gap:8px;align-items:center;flex-wrap:wrap}.pill{border:1px solid rgba(170,204,233,.17);background:rgba(34,54,79,.42);border-radius:99px;color:#a7bed2;padding:7px 11px;font-size:11px;display:inline-flex;gap:6px;align-items:center}.pill.green{border-color:rgba(54,223,190,.2);color:#84ebd6;background:rgba(54,223,190,.06)}.pill .live-dot{width:5px;height:5px;box-shadow:none}.date{color:#a5b9ce;font-size:12px}.hero{position:relative;overflow:hidden;min-height:173px;padding:29px 31px;display:flex;align-items:center;justify-content:space-between;gap:18px;background:linear-gradient(108deg,#122d3f 0%,#112437 43%,#17273d 100%);border:1px solid rgba(89,170,195,.25);border-radius:18px;margin-bottom:20px;box-shadow:var(--shadow)}.hero::after{content:"";position:absolute;width:460px;height:300px;right:-70px;top:-120px;border:1px solid rgba(81,213,213,.16);border-radius:50%;box-shadow:0 0 0 40px rgba(55,165,168,.025),0 0 0 100px rgba(100,140,220,.035)}.hero::before{content:"";position:absolute;right:100px;bottom:-115px;width:290px;height:290px;background:radial-gradient(circle,rgba(39,229,198,.14),transparent 68%)}.hero>*{position:relative;z-index:1}.hero h1{max-width:660px;margin:10px 0}.hero p{color:#a9c6d8;max-width:650px;margin:7px 0;font-size:13px}.hero-art{width:180px;height:115px;flex:0 0 180px;opacity:.9}.hero-art svg{width:100%;height:100%}
.metric-row{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin-bottom:19px}.metric{background:linear-gradient(145deg,rgba(24,39,61,.94),rgba(14,24,41,.96));border:1px solid var(--bd);border-radius:15px;padding:18px 20px;min-width:0;min-height:128px;position:relative;overflow:hidden}.metric::before{content:"";position:absolute;height:2px;left:18px;right:18px;top:0;background:linear-gradient(90deg,var(--mint),transparent);opacity:.7}.metric.purple::before{background:linear-gradient(90deg,var(--violet),transparent)}.metric.blue::before{background:linear-gradient(90deg,var(--cyan),transparent)}.metric.orange::before{background:linear-gradient(90deg,var(--amber),transparent)}.metric-top{display:flex;justify-content:space-between;align-items:center;gap:8px}.metric-icon{color:#71e6d1;background:rgba(54,223,190,.08);width:29px;height:29px;display:grid;place-items:center;border-radius:8px}.metric-icon svg{width:16px;height:16px}.metric label{display:block;font-size:11px;font-weight:630;color:#9cb2c9;letter-spacing:.012em}.metric strong{display:block;margin:8px 0 2px;font-size:clamp(22px,2.1vw,32px);font-variant-numeric:tabular-nums;font-weight:750;line-height:1.15;letter-spacing:-.045em;overflow-wrap:anywhere}.metric small,.metric .small{color:#839ab2;font-size:11px}
.grid-main{display:grid;grid-template-columns:minmax(0,1.55fr) minmax(265px,.95fr);gap:15px;margin-bottom:18px}.panel{background:linear-gradient(155deg,rgba(20,32,51,.97),rgba(13,24,41,.98));border:1px solid var(--bd);border-radius:16px;padding:22px;min-width:0;box-shadow:0 9px 32px rgba(0,0,0,.075)}.panel-head{display:flex;justify-content:space-between;gap:10px;align-items:flex-start;margin-bottom:16px}.panel-head h2{margin-bottom:5px}.panel-head .muted{font-size:12px;margin:0}.section-block{margin-bottom:18px;scroll-margin-top:24px}.section-title{display:flex;gap:12px;align-items:center;margin-bottom:14px}.section-title .line{height:1px;background:var(--bd);flex:1}.section-title span{font-size:11px;letter-spacing:.15em;text-transform:uppercase;color:#7d9ab3;font-weight:750}.section-title h2{font-size:20px;letter-spacing:-.03em}.badge{display:inline-flex;border:1px solid rgba(54,223,190,.18);background:rgba(54,223,190,.07);border-radius:7px;color:#7de3d1;padding:4px 9px;font-size:10px;font-weight:730;text-transform:uppercase;letter-spacing:.055em}
.map-shell{background:radial-gradient(ellipse at 48% 43%,rgba(39,91,124,.27),rgba(6,17,32,.4) 72%);border:1px solid rgba(128,173,216,.1);border-radius:13px;overflow:hidden;position:relative;min-height:390px;display:flex;align-items:center;justify-content:center}.map-shell::after{pointer-events:none;content:"";inset:0;position:absolute;background:linear-gradient(transparent 97%,rgba(88,157,186,.045) 98%),linear-gradient(90deg,transparent 97%,rgba(88,157,186,.045) 98%);background-size:31px 31px;opacity:.65}.map-badge{position:absolute;top:13px;left:14px;border-radius:6px;padding:5px 9px;background:rgba(6,18,33,.8);border:1px solid rgba(164,204,221,.14);color:#83bbcc;font-size:10px;letter-spacing:.1em;text-transform:uppercase;font-weight:780;z-index:2}.map-svg{height:min(55vh,470px);min-height:340px;max-width:100%;width:100%;position:relative;z-index:1}.peru-base{fill:rgba(22,78,103,.68);stroke:#49aec4;stroke-width:1.8;stroke-linejoin:round;filter:drop-shadow(0 0 14px rgba(55,200,212,.11))}.map-marker{cursor:pointer;outline:none;transition:r .15s,opacity .15s}.map-marker:hover,.map-marker:focus{stroke:var(--ink);stroke-width:3}.map-marker.selected{stroke:#fff;stroke-width:3.3;filter:drop-shadow(0 0 8px rgba(255,255,255,.5))}.map-text{fill:#789ab1;font:10px system-ui;letter-spacing:.11em}.map-cross{stroke:#325674;stroke-dasharray:3 8;stroke-width:1;opacity:.46}.map-foot{display:flex;gap:13px;align-items:center;flex-wrap:wrap;color:#7f9cb4;font-size:10px;margin-top:11px}.legend-dot{height:8px;width:8px;border-radius:50%;display:inline-block;margin-right:4px}.map-controls{display:flex;gap:9px;flex-wrap:wrap;margin:12px 0}.search,.select,input,textarea{background:#0a1627;color:var(--ink);border:1px solid rgba(148,181,211,.19);border-radius:9px;padding:11px 12px;min-width:0;outline:none;max-width:100%}input:focus,select:focus,textarea:focus{border-color:#44bda9;box-shadow:0 0 0 2px rgba(54,223,190,.1)}.search{flex:1;min-width:130px}.select{width:175px}textarea{width:100%;min-height:95px;resize:vertical}input[type=file]{width:100%;font-size:12px}input::placeholder,textarea::placeholder{color:#70859a}input[type=file]::file-selector-button{border:0;background:#1c4151;color:#b4f4e7;border-radius:6px;padding:8px;cursor:pointer;margin-right:10px}
.geo-detail{border:1px solid rgba(89,174,186,.16);background:linear-gradient(135deg,rgba(32,74,89,.23),rgba(17,40,57,.12));border-radius:12px;padding:16px;margin-bottom:18px}.geo-detail .name{font-size:21px;font-weight:760;letter-spacing:-.045em;margin:4px 0}.geo-number{font-size:31px;color:var(--mint);font-weight:790;font-variant-numeric:tabular-nums;letter-spacing:-.05em;line-height:1.18}.geo-mini{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px;margin-top:15px;padding-top:13px;border-top:1px solid var(--bd)}.geo-mini span{display:block;color:#8ca7bf;font-size:10px}.geo-mini b{display:block;font-size:13px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;margin-top:3px}.rank-row{display:flex;align-items:center;gap:10px;border-radius:9px;padding:10px 7px;border-bottom:1px solid rgba(128,159,192,.09);cursor:pointer}.rank-row:hover{background:rgba(75,122,159,.11)}.rank-index{width:24px;height:24px;display:grid;place-items:center;color:#7fa2bb;border-radius:7px;background:#13253b;font-size:11px;font-weight:750}.rank-name{flex:1;font-weight:630;font-size:12px}.rank-value{font-size:12px;font-variant-numeric:tabular-nums;font-weight:720}.positive{color:var(--mint)!important}.negative,.fail{color:var(--red)!important}.ok{color:var(--mint)!important}
.grid-two{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:15px;margin-bottom:17px}.chart-grid{display:grid;grid-template-columns:minmax(0,1fr) minmax(0,1fr);gap:12px}.stat{border:1px solid rgba(137,180,205,.12);background:rgba(8,22,37,.53);border-radius:10px;padding:14px;min-width:0}.stats{display:grid;grid-template-columns:repeat(auto-fit,minmax(175px,1fr));gap:10px;margin:10px 0}.stat label{display:block;font-size:11px;color:#93adc3}.stat strong{font-size:23px;letter-spacing:-.035em}.grid4{display:grid;gap:9px}.barrow{display:grid;grid-template-columns:minmax(95px,145px) 1fr 70px;gap:10px;align-items:center;font-size:11px;margin:11px 0}.barrow>span{color:#c3d4e5;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}.barrow b{text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap;font-size:11px}.bartrack{height:9px;border-radius:99px;background:#1b2e45;overflow:hidden}.fill{height:100%;border-radius:99px;background:linear-gradient(90deg,#2b938d,#56e4ca)}.fill.rural{background:linear-gradient(90deg,#ad6c50,#ffc589)}.fill.lima{background:linear-gradient(90deg,#576cba,#97b3ff)}.fill.nacional{background:linear-gradient(90deg,#338c95,#65caff)}.tablebox{overflow:auto;max-width:100%}table{width:100%;border-collapse:collapse;text-align:left;font-size:11px}th,td{padding:11px 11px;border-bottom:1px solid rgba(156,179,213,.1);white-space:nowrap}th{color:#829bb7;font-size:10px;letter-spacing:.05em;text-transform:uppercase;font-weight:720}td{color:#c2d0e1}tr:hover td{background:rgba(61,99,135,.07)}.tablebox.wide{max-height:420px;overflow:auto}.tablebox.wide thead{position:sticky;top:0;background:#112037;z-index:1}.hint{border:1px solid rgba(255,206,130,.2);background:rgba(255,206,130,.048);border-radius:11px;padding:14px;color:#dbc8a6;font-size:12px;line-height:1.6}.hint strong{color:#f0d3a4}details{margin-top:12px}summary{font-size:12px;color:#b5d1e4;cursor:pointer;font-weight:650;list-style-position:inside}details>div{margin-top:10px}pre{padding:13px;color:#c1d8e9;background:#081426;border:1px solid rgba(123,163,195,.13);border-radius:9px;font:11px/1.6 ui-monospace,'SFMono-Regular',Consolas,monospace;max-height:340px;overflow:auto;white-space:pre-wrap;overflow-wrap:anywhere}.decision{padding:15px;border-radius:12px;background:linear-gradient(90deg,rgba(25,57,72,.33),rgba(16,30,49,.7));border:1px solid var(--bd);border-left:3px solid var(--mint);margin:0 0 9px}.decision b{font-size:13px}.decision p{font-size:11px;line-height:1.65}.tag{display:inline-flex;padding:4px 7px;font-size:9px;border-radius:5px;background:rgba(255,206,130,.12);color:#ffd496;font-weight:800;letter-spacing:.06em}.tag.low{background:rgba(99,169,255,.13);color:#91c6ff}.tag.warn{background:rgba(255,131,127,.13);color:#ff9b9a}
.controls{display:flex;gap:9px;align-items:center;flex-wrap:wrap;margin:13px 0}.btn,button{border:1px solid rgba(56,219,192,.29);background:#31d1b4;color:#081a22;border-radius:9px;padding:10px 15px;font-size:12px;font-weight:760;transition:filter .18s,transform .18s}.btn:hover,button:hover{filter:brightness(1.1)}button:active{transform:scale(.985)}.btn.alt,button.alt{background:#172c43;color:#bce8ed;border-color:rgba(134,196,210,.16)}button.ghost{background:transparent;border-color:var(--bd);color:#a5c0d5}button.danger{background:#482b38;color:#ffb5b5;border-color:#704251}.btn-small{padding:7px 9px;font-size:11px}.meta-strip{display:flex;gap:12px;flex-wrap:wrap;align-items:center;color:#87a5bd;font-size:11px}.meta-strip code{background:#091726;padding:4px 8px;border-radius:6px;color:#7fe4d1}.divider{height:1px;background:var(--bd);margin:15px 0}.foot{border-top:1px solid var(--bd);padding:18px 0;color:#7790a7;font-size:11px;display:flex;justify-content:space-between;gap:12px}.header-actions{display:flex;gap:10px;align-items:center}.section-sub{font-size:12px;color:var(--soft);margin:0 0 14px}.kpis .stat{background:rgba(12,31,45,.74);border-radius:12px;padding:14px}.kpis .stat strong{color:#e4faff}.kpis .stats{margin:0}.panel-internal{border-radius:11px;padding:15px;background:#101d30;border:1px solid var(--bd)}
@media(max-width:1290px){.sidebar{width:205px;flex-basis:205px}.metric-row{grid-template-columns:repeat(2,1fr)}.grid-main{grid-template-columns:minmax(0,1.4fr) minmax(250px,1fr)}}
@media(max-width:1030px){.sidebar{width:72px;flex-basis:72px;padding:24px 9px}.brand{padding:0 7px 27px}.brandcopy,.nav-heading,.navlink span,.nav-footer{display:none}.navlink{justify-content:center;padding:12px}.navlink.active{box-shadow:inset 0 -2px 0 var(--mint)}.main{padding:24px 22px 60px}.hero-art{width:120px;flex-basis:120px}.grid-main{grid-template-columns:1fr}.grid-two{grid-template-columns:1fr 1fr}}
@media(max-width:680px){.app{display:block}.sidebar{position:sticky;top:0;z-index:10;display:flex;width:100%;height:auto;flex-basis:auto;flex-direction:row;align-items:center;padding:6px 10px;overflow:auto;background:#09111ee9;backdrop-filter:blur(16px);border-right:0;border-bottom:1px solid var(--bd)}.brand{padding:4px 10px 4px 0}.mark{width:34px;height:34px}.sidebar nav{display:flex;align-items:center;gap:2px}.navlink{padding:9px 10px;white-space:nowrap}.main{padding:18px 13px 45px}.topline{margin-bottom:15px}.topline .date{display:none}.hero{min-height:140px;padding:22px}.hero-art{display:none}.metric-row{grid-template-columns:repeat(2,minmax(0,1fr));gap:9px}.metric{padding:15px;min-height:112px}.metric strong{font-size:24px}.grid-two{grid-template-columns:1fr}.panel{padding:16px}.map-svg{height:380px}.topline .pill:last-child{display:none}.barrow{grid-template-columns:102px 1fr 64px;gap:7px}.foot{flex-direction:column}.panel-head{flex-wrap:wrap}.map-controls .select{width:100%}.search{width:100%}}
@media(prefers-reduced-motion:reduce){*,html{scroll-behavior:auto!important;transition:none!important}}

</style>
</head>
<body>
<div class="app">
  <aside class="sidebar" aria-label="Navegación del observatorio">
    <div class="brand"><div class="mark" aria-hidden="true"><svg viewBox="0 0 32 32" fill="none" stroke="#51e8cb" stroke-width="1.9"><path d="M16 3 28 9v14L16 29 4 23V9z"/><path d="M16 3v13l12-7M16 16 4 9m12 7v13"/><circle cx="16" cy="16" r="3" fill="#51e8cb" stroke="none"/></svg></div><div class="brandcopy"><div class="brandtitle">OSIPTEL <span style="color:var(--mint)">NEXUS</span></div><div class="brandsub">Data Intelligence</div></div></div>
    <nav>
      <div class="nav-heading">Observatorio</div>
      <a class="navlink active" href="#vision" title="Vista general"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="3" width="7" height="7" rx="1"/><rect x="14" y="3" width="7" height="7" rx="1"/><rect x="3" y="14" width="7" height="7" rx="1"/><rect x="14" y="14" width="7" height="7" rx="1"/></svg><span>Vista general</span></a>
      <a class="navlink" href="#mapa" title="Mapa territorial"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><polygon points="3,5 9,2 15,5 21,2 21,19 15,22 9,19 3,22"/><path d="M9 2v17M15 5v17"/></svg><span>Mapa territorial</span></a>
      <a class="navlink" href="#indicadores" title="Indicadores"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M4 20V12m6 8V4m5 16V9m5 11v-6"/></svg><span>Indicadores</span></a>
      <a class="navlink" href="#predicciones" title="Predicciones"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m3 18 6-6 4 3 8-10M16 5h5v5"/></svg><span>Predicciones</span></a>
      <div class="nav-heading">Investigación</div>
      <a class="navlink" href="#decisiones-seccion" title="Decisiones"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="m9 12 2 2 4-4"/><rect x="3" y="3" width="18" height="18" rx="3"/></svg><span>Decisiones</span></a>
      <a class="navlink" href="#evidencia" title="Evidencia PDF"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8zM14 2v6h6M8 13h8M8 17h8"/></svg><span>Evidencia PDF</span></a>
      <a class="navlink" href="#operaciones" title="Operaciones"><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="3"/><path d="M12 2v3m0 14v3M2 12h3m14 0h3M4.93 4.93l2.12 2.12m9.9 9.9 2.12 2.12M19.07 4.93l-2.12 2.12m-9.9 9.9-2.12 2.12"/></svg><span>Operaciones</span></a>
    </nav>
    <div class="nav-footer"><div class="sysstate"><span class="live-dot"></span><span id="sidebarStatus">API en verificación</span></div><div class="nav-footnote">F1 · F2 · F3 · F4<br>HDFS / Apache Spark / RF<br>Acceso local · túnel SSH</div></div>
  </aside>
  <main class="main" id="vision">
    <div class="topline"><div class="breadcrumb"><span>OSIPTEL</span><span>›</span><b>Centro de inteligencia territorial</b></div><div class="statuspills"><span class="pill green"><span class="live-dot"></span> Conexión local segura</span><span class="pill" id="lastRefresh">Sin sincronizar</span></div></div>
    <section class="hero"><div><div class="eyebrow">Plataforma de observación · Perú</div><h1>Inteligencia para cerrar<br><span style="color:#58e4cd">la brecha digital.</span></h1><p>Telecomunicaciones, evidencia documental e inferencia predictiva sobre datos publicados. Una vista integrada para explorar tendencias y orientar revisiones.</p></div><div class="hero-art" aria-hidden="true"><svg viewBox="0 0 180 120" fill="none"><path d="M10 101 47 64l28 19 36-44 33 27 29-48" stroke="#48e2c8" stroke-width="2.5"/><path d="M10 101 47 64l28 19 36-44 33 27 29-48V120H10z" fill="url(#faden)"/><circle cx="47" cy="64" r="4" fill="#67d4d4"/><circle cx="111" cy="39" r="4" fill="#67d4d4"/><circle cx="173" cy="18" r="5" fill="#a4f3dc"/><path d="M0 105H180M0 75H180M0 45H180M0 15H180" stroke="#7bc7dd" stroke-opacity=".14" stroke-dasharray="4 6"/><defs><linearGradient id="faden" x1="0" y1="10" x2="0" y2="116"><stop stop-color="#55f8d2" stop-opacity=".22"/><stop offset="1" stop-color="#55f8d2" stop-opacity="0"/></linearGradient></defs></svg></div></section>

    <div class="metric-row" aria-label="Indicadores principales">
      <div class="metric"><div class="metric-top"><label>Conexiones observadas · F1</label><div class="metric-icon">↗</div></div><strong id="predObservado">—</strong><div class="small muted" id="periodoF1">Último cierre disponible</div></div>
      <div class="metric blue"><div class="metric-top"><label>Conexiones estimadas · RF</label><div class="metric-icon">◎</div></div><strong id="predEstimado">—</strong><div class="small muted">Inferencia, no dato confirmado</div></div>
      <div class="metric purple"><div class="metric-top"><label>Variación nacional estimada</label><div class="metric-icon">⌁</div></div><strong id="predVariacion">—</strong><div class="small muted">Cambio trimestral estimado</div></div>
      <div class="metric orange"><div class="metric-top"><label>Brecha Lima – rural · F4</label><div class="metric-icon">◷</div></div><strong id="gap">—</strong><div class="small muted">Puntos porcentuales en hogares</div></div>
    </div>

    <div class="section-title"><span>01 · Panorama territorial</span><div class="line"></div></div>
    <section class="grid-main section-block" id="mapa">
      <div class="panel"><div class="panel-head"><div><h2>Explorador geográfico del Perú</h2><p class="muted">Selecciona un territorio para explorar su estimación de conexiones.</p></div><span class="badge">Vista interactiva</span></div>
        <div class="map-controls"><label for="geoSearch" class="sr-only">Buscar departamento</label><input class="search" id="geoSearch" placeholder="Buscar departamento…" autocomplete="off"><label for="geoMetric" class="sr-only">Medida del mapa</label><select class="select" id="geoMetric"><option value="variacion">Variación estimada</option><option value="observadas">Conexiones observadas</option><option value="estimadas">Conexiones estimadas</option></select><button class="ghost btn-small" id="geoClear" type="button">Ver todos</button></div>
        <div class="map-shell"><div class="map-badge">PERÚ / 25 territorios de referencia</div><svg class="map-svg" id="peruSvg" viewBox="0 0 500 565" role="img" aria-label="Mapa del Perú con marcadores territoriales seleccionables"><path class="peru-base" d="M 416.1,147.0 L 390.0,145.7 L 386.1,149.6 L 362.3,154.6 L 329.1,172.3 L 327.0,184.5 L 319.6,193.5 L 322.5,207.6 L 305.0,215.1 L 305.0,226.1 L 297.4,230.8 L 309.4,254.2 L 325.6,270.1 L 319.4,281.2 L 338.7,282.7 L 349.6,296.6 L 375.2,297.3 L 399.0,281.9 L 397.1,321.4 L 410.3,324.4 L 426.6,319.9 L 451.7,361.8 L 445.5,370.6 L 443.5,411.0 L 432.2,424.0 L 437.3,433.6 L 430.7,442.4 L 443.2,464.2 L 417.1,505.6 L 402.2,512.2 L 373.1,497.3 L 370.6,486.7 L 313.1,460.5 L 261.1,432.1 L 238.7,416.1 L 226.7,394.6 L 231.5,387.1 L 206.9,353.0 L 150.9,253.3 L 139.1,241.4 L 129.9,222.3 L 107.4,205.3 L 86.8,194.8 L 96.1,183.2 L 82.1,158.4 L 91.1,140.1 L 114.2,123.7 L 117.7,134.6 L 109.4,140.7 L 110.2,150.3 L 122.2,148.2 L 133.9,151.0 L 146.0,164.1 L 162.4,153.4 L 167.9,135.9 L 185.7,113.3 L 220.6,103.0 L 252.2,75.8 L 261.2,58.9 L 257.2,39.2 L 264.9,36.7 L 284.2,49.0 L 293.5,61.3 L 306.9,68.0 L 324.0,95.2 L 345.6,98.5 L 361.5,91.6 L 372.0,96.1 L 389.4,93.9 L 411.6,106.1 L 392.9,132.5 L 401.6,133.1 L 416.1,147.0 Z"/><g id="peruPins"></g><text x="75" y="42" class="map-text">OCÉANO PACÍFICO</text></svg></div>
        <div class="map-foot"><span><i class="legend-dot" style="background:var(--mint)"></i> Crecimiento estimado</span><span><i class="legend-dot" style="background:var(--red)"></i> Disminución estimada</span><span><i class="legend-dot" style="background:#7b98ac"></i> Sin dato coincidente</span></div>
        <p class="small muted" style="margin-top:8px">Base cartográfica Natural Earth. Marcadores en posiciones representativas; no muestran límites departamentales. Datos de predicción tomados de la API local.</p>
      </div>
      <div class="panel"><div class="panel-head"><div><h2>Lectura territorial</h2><p class="muted">Datos publicados del modelo predictivo.</p></div><span class="badge" id="geoState">Sin selección</span></div>
        <div class="geo-detail"><div class="tiny-label">Territorio seleccionado</div><div class="name" id="geoName">Todo el Perú</div><div class="tiny-label">Variación estimada</div><div class="geo-number" id="geoValue">—</div><div class="geo-mini"><div><span>Observado</span><b id="geoObs">—</b></div><div><span>Estimado</span><b id="geoPred">—</b></div><div><span>Diferencia</span><b id="geoDiff">—</b></div><div><span>Registros</span><b id="geoCount">—</b></div></div></div>
        <h3 style="margin-bottom:4px">Territorios por cambio estimado</h3><p class="small muted">Ordenados de mayor caída a mayor crecimiento.</p><div id="geoRanking" style="margin-top:12px"><p class="small muted">Esperando predicciones publicadas.</p></div>
      </div>
    </section>

    <div class="section-title" id="indicadores"><span>02 · Indicadores y tendencias</span><div class="line"></div></div>
    <section class="panel section-block kpis"><div class="panel-head"><div><h2>Indicadores estratégicos</h2><p class="muted">Capa de consumo calculada con Apache Spark.</p></div><span class="badge">Capa Gold / analítica</span></div><div class="stats" id="kpiTarjetas"><p class="muted">Esperando indicadores.</p></div><p class="small muted" id="kpiEstado">Esperando resultados.</p><details><summary>Ver ficha técnica de los indicadores y decisiones asociadas</summary><div class="tablebox wide"><table><thead><tr><th>Indicador</th><th>Fórmula</th><th>Frecuencia</th><th>Responsable propuesto</th><th>Decisión</th></tr></thead><tbody id="kpiFicha"></tbody></table></div></details></section>

    <div class="grid-two section-block">
      <section class="panel"><div class="panel-head"><div><h2>Acceso a internet en hogares</h2><p class="muted" id="ineiInfo">INEI · porcentajes por ámbito corroborados en documentos.</p></div><span class="badge">F4 · Hogares</span></div><div class="grid4" id="ineibars"><p class="small muted">Esperando datos.</p></div><div class="divider"></div><div class="meta-strip"><span>Hogares rurales</span><strong id="rural">—</strong><span id="periodoF4">—</span></div><details><summary>Serie histórica INEI</summary><div class="tablebox wide"><table><thead><tr><th>Trimestre</th><th>Nacional</th><th>Lima</th><th>Resto urbano</th><th>Rural</th></tr></thead><tbody id="ineitbl"></tbody></table></div></details></section>
      <section class="panel"><div class="panel-head"><div><h2>Cambios en conexiones fijas</h2><p class="muted">Stock de conexiones F1; no mide cobertura geográfica.</p></div><span class="badge">F1 · Conexiones</span></div><div class="geo-detail" style="padding:12px"><span class="tiny-label">Variación nacional F1</span><div class="geo-number" id="f1" style="font-size:25px">—</div></div><h3>Territorios para revisión</h3><div class="tablebox wide" style="max-height:280px"><table><thead><tr><th>Departamento</th><th>Antes</th><th>Después</th><th>Variación</th><th>Diferencia</th></tr></thead><tbody id="regiones"></tbody></table></div><p class="small muted" id="regionNote"></p></section>
    </div>

    <section class="panel section-block" id="panelPredicciones"><span id="predicciones" class="sr-only"></span><div class="panel-head"><div><h2>Proyección territorial · Random Forest</h2><p class="muted" id="predMeta">Esperando resultados de inferencia.</p></div><span class="badge">Machine Learning</span></div>
      <div class="stats"><div class="stat"><label>Territorios procesados</label><strong id="predTerritorios">—</strong></div><div class="stat"><label>Actualización de modelo</label><strong style="font-size:14px">Predicción publicada</strong><div class="small muted" id="predEstado">Sin actualización</div></div></div>
      <div class="grid-two" style="margin:15px 0 8px"><div><h3>Variación estimada por territorio</h3><p class="small muted">Rojo: caída estimada. Verde: crecimiento estimado.</p><div id="predBarras" style="max-height:420px;overflow-y:auto;padding-right:7px"></div></div><div><h3>Detalle de predicciones</h3><div class="tablebox wide"><table><thead><tr><th>Departamento</th><th>Observado</th><th>Estimado</th><th>Diferencia</th><th>Variación</th></tr></thead><tbody id="predTabla"></tbody></table></div></div></div>
      <div class="hint" id="predAdvertencia">Las estimaciones no representan valores confirmados.</div>
    </section>

    <div class="section-title" id="decisiones-seccion"><span>03 · Decisiones y trazabilidad</span><div class="line"></div></div>
    <section class="grid-two section-block"><div class="panel"><div class="panel-head"><div><h2>Decisiones sugeridas</h2><p class="muted">Hallazgos y límites de interpretación de los datos reales.</p></div><span class="badge">Análisis</span></div><div id="decisiones" class="small muted">Actualiza los indicadores desde HDFS para generar el reporte verificable.</div></div>
      <div class="panel"><div class="panel-head"><div><h2>Comparación de fuentes</h2><p class="muted">F1 conexiones y F4 hogares: unidades diferentes, no comparables por resta.</p></div></div><div class="tablebox wide"><table><thead><tr><th>Periodo</th><th>F1 conexiones</th><th>F4 hogares %</th></tr></thead><tbody id="comparacion"></tbody></table></div><div class="divider"></div><h3>F2 · Tipos de menciones</h3><div id="tiposF2" class="small muted">Sin consultar datos.</div></div></section>
    <section class="panel section-block"><div class="panel-head"><div><h2>Estadística documental contextualizada · F3</h2><p class="muted">No combinar magnitudes de unidades distintas.</p></div><span class="badge">Evidencias</span></div><div class="tablebox wide"><table><thead><tr><th>Periodo</th><th>Entidad / tipo</th><th>Valor</th></tr></thead><tbody id="f3tbl"></tbody></table></div></section>

    <div class="section-title" id="evidencia"><span>04 · Documentos y revisión</span><div class="line"></div></div>
    <section class="panel section-block"><div class="panel-head"><div><h2>Evaluación documental de PDF</h2><p class="muted">Los nuevos PDF se almacenan en cuarentena. Su contenido no se aprueba ni incorpora automáticamente a Gold.</p></div><span class="badge">Validación controlada</span></div><div class="controls"><input id="pdfFile" type="file" accept=".pdf,application/pdf" aria-label="Seleccionar PDF"><button class="alt" type="button" onclick="uploadEval()">Subir y evaluar PDF</button></div><p id="evalmsg" class="small muted"></p><details><summary>Consultar resultados de la evaluación</summary><pre id="pdfResult">Aún no hay evaluaciones.</pre></details></section>
    <section class="panel section-block" id="nuevaIngestaPanel"><div class="panel-head"><div><h2>Ingreso controlado · Bronze → Silver → Gold</h2><p class="muted">Solo se consideran documentos pertinentes no auditados. Gold requiere revisión humana explícita.</p></div><span class="badge">Flujo documental</span></div>
      <details><summary>Abrir controles de ingesta y revisión (modifican el estado documental)</summary>
        <div class="hint" style="margin:13px 0">Estas acciones escriben datos y requieren una revisión consciente. La evaluación del PDF debe completarse primero. No actualizan KPI oficiales automáticamente.</div>
        <div class="controls"><button class="alt" onclick="nuevoIngestar()">A · Publicar Bronze + Silver candidatos</button><button class="alt" onclick="nuevoEstado()">Consultar estado</button></div>
        <p class="small muted" id="nuevoNombre">Primero sube y evalúa un PDF nuevo.</p><pre id="nuevoProceso">Sin ingesta aún.</pre>
        <h3>B · Registrar revisión documental y publicar Gold separado</h3><p class="small muted">Coteja la evidencia original. La revisión registrada no equivale a certificación institucional.</p>
        <div class="controls"><label class="small muted" for="nuevoIndice">Evidencia candidata</label><select id="nuevoIndice"><option value="0">0 · Primera evidencia</option></select></div>
        <div class="controls"><input id="nuevoRevisor" placeholder="Responsable de revisión (obligatorio)" maxlength="100" size="31"><input id="nuevoPeriodo" placeholder="Periodo AAAA-Tn o AAAA-MM" maxlength="12"><input id="nuevoAmbito" placeholder="Ámbito / entidad" maxlength="100"></div>
        <div class="controls"><input id="nuevoValor" placeholder="Valor (solo F3/F4)"><input id="nuevoUnidad" placeholder="Unidad: porcentaje_hogares, conexiones..." maxlength="60" size="39"></div>
        <textarea id="nuevoJustificacion" rows="3" maxlength="1000" placeholder="Justificación de al menos 25 caracteres, cotejada con página y documento"></textarea>
        <div class="controls"><button class="alt" onclick="nuevoAprobar()">B · Registrar revisión y publicar Gold documental</button></div><p class="small muted" id="nuevoMensaje">Sin acción.</p>
      </details>
    </section>

    <div class="section-title" id="operaciones"><span>05 · Integridad y operaciones</span><div class="line"></div></div>
    <section class="panel section-block"><div class="panel-head"><div><h2>Pruebas técnicas del pipeline</h2><p class="muted">Los controles pueden ejecutar procesos sobre la infraestructura; no se lanzan automáticamente.</p></div><span class="badge">HDFS / Spark</span></div><div class="stats"><div class="stat"><label>Estado de controles</label><strong id="testState">Sin ejecutar</strong><div id="testCount" class="small muted"></div></div><div class="stat"><label>Estado de ejecución</label><strong style="font-size:14px">Consulta en vivo</strong><div id="runState" class="small muted">Sin acción activa.</div></div></div>
      <div class="controls"><button class="alt" type="button" onclick="refresh()">Actualizar resultados</button><a class="btn alt" href="/api/download?file=pruebas">Informe de pruebas JSON</a><a class="btn alt" href="/api/download?file=decisiones">Decisiones JSON</a></div>
      <details><summary>Acciones administrativas del pipeline (pueden escribir datos)</summary><div class="hint" style="margin:13px 0">Estos controles ejecutan tareas reales. Úsalos solo con autorización y después de verificar el estado del pipeline.</div><div class="controls"><button id="allBtn" onclick="start('todo')">1 · Probar todo (6 controles)</button><button class="alt" onclick="start('decisiones')">2 · Actualizar desde HDFS</button><button class="alt" onclick="start('preflight')">Solo preflight</button><button class="alt" onclick="start('publish')">Repetir publicación</button></div></details>
      <details><summary>Ver últimas líneas de ejecución</summary><pre id="log">Sin registros.</pre></details><div id="checks" class="small" style="margin-top:12px"></div></section>
    <div class="hint" style="margin-bottom:20px"><strong>Alcance y lectura responsable:</strong> 287 menciones F2 no equivalen a mandatos aprobados. Las 12 cifras F3 tienen unidades distintas. F4 contempla únicamente 20 indicadores narrativos corroborados; 74 series pendientes y 102 conflictos no se utilizan para decidir. La carga de documentos nuevos permanece en cuarentena.</div>
    <footer class="foot"><span>OSIPTEL NEXUS · Observatorio analítico académico · Perú</span><span>Fuente visual: Natural Earth · Datos: endpoints OSIPTEL locales · Sin dependencias externas</span></footer>
  </main>
</div>
<script>
const token=__TOKEN__;const fmt=n=>n==null?'—':new Intl.NumberFormat('es-PE').format(n);const pct=n=>n==null?'—':n.toFixed(1)+' %';
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
let payload=null;
async function json(url,opts){const r=await fetch(url,opts);let x=await r.json();if(!r.ok)throw Error(x.error||('HTTP '+r.status));return x}
async function start(task){try{let r=await json('/api/run?task='+task,{method:'POST',headers:{'X-CSRF':token}});document.getElementById('runState').textContent=r.mensaje;refresh()}catch(e){document.getElementById('runState').textContent='Error: '+e.message}}
function chartValue(area,val){let cls=area.includes('rural')?'rural':area.includes('Lima')?'lima':area==='Nacional'?'nacional':'';return `<div class="barrow"><span>${esc(area)}</span><div class="bartrack"><div class="fill ${cls}" style="width:${Math.max(0,Math.min(100,val))}%"></div></div><b>${pct(val)}</b></div>`}
function render(d){payload=d;const inf=d.inei,ns=d.osiptel_f1,serie=inf.series,latest=inf.ultimo_periodo;
 document.getElementById('rural').textContent=pct(serie[latest]['Area rural']);document.getElementById('gap').textContent=inf.brecha_rural_lima_pp.toFixed(1)+' pp';document.getElementById('periodoF4').textContent='INEI '+latest;
 document.getElementById('f1').textContent=(ns.variacion_pct>0?'+':'')+ns.variacion_pct.toFixed(2)+' %';document.getElementById('periodoF1').textContent=ns.periodo_anterior+' → '+ns.periodo_actual;
 document.getElementById('ineibars').innerHTML=['Lima Metropolitana','Nacional','Resto urbano','Area rural'].map(k=>chartValue(k,serie[latest][k])).join('');
 document.getElementById('ineitbl').innerHTML=Object.entries(serie).sort((a,b)=>a[0].localeCompare(b[0])).map(([p,v])=>`<tr><td>${esc(p)}</td><td>${pct(v['Nacional'])}</td><td>${pct(v['Lima Metropolitana'])}</td><td>${pct(v['Resto urbano'])}</td><td>${pct(v['Area rural'])}</td></tr>`).join('');
 document.getElementById('decisiones').innerHTML=d.decisiones.map(x=>`<article class="decision"><span class="tag ${x.prioridad==='MEDIA'?'low':''}">${esc(x.prioridad)}</span> <b>${esc(x.codigo)} · ${esc(x.titulo)}</b><p><strong>Hallazgo:</strong> ${esc(x.indicador)}</p><p><strong>Acción:</strong> ${esc(x.accion)}</p><p class="muted"><strong>Fuente:</strong> ${esc(x.evidencia)}<br><strong>Límite:</strong> ${esc(x.limite)}</p></article>`).join('');
 document.getElementById('regiones').innerHTML=(ns.prioridad_revision_departamental||[]).slice(0,10).map(x=>`<tr><td>${esc(x.departamento)}</td><td>${fmt(x.anterior)}</td><td>${fmt(x.actual)}</td><td class="negative">${x.variacion_pct.toFixed(2)}%</td><td class="negative">${fmt(x.diferencia)}</td></tr>`).join('')||'<tr><td colspan="5">No hay caídas con base suficiente.</td></tr>';
 document.getElementById('regionNote').textContent='Departamentos analizados: '+ns.departamentos_analizados+'. Con caídas y base ≥1.000: '+ns.departamentos_con_caida_y_base_minima+'. Periodos '+ns.periodo_anterior+' y '+ns.periodo_actual+'.';
 document.getElementById('comparacion').innerHTML=d.comparacion.map(x=>`<tr><td>${esc(x.periodo)}</td><td>${fmt(x.conexiones_fijas)}</td><td>${pct(x.hogares_pct)}</td></tr>`).join('');
 document.getElementById('tiposF2').innerHTML=d.regulacion_f2.map(x=>`<div class="barrow"><span>${esc(x.tipo).replaceAll('_',' ')}</span><div class="bartrack"><div class="fill" style="width:${(100*x.menciones/287).toFixed(1)}%"></div></div><b>${x.menciones}</b></div>`).join('');
 document.getElementById('f3tbl').innerHTML=d.estadisticas_f3.map(x=>`<tr title="${esc(x.documento)} p.${x.pagina}"><td>${esc(x.periodo)}</td><td>${esc(x.entidad)} · ${esc(x.naturaleza)}</td><td>${fmt(x.valor)}</td></tr>`).join('');
}

async function refreshPredicciones(){
  const estado=document.getElementById('predEstado');

  try{
    const respuesta=await json('/api/predicciones');
    const p=respuesta.predicciones;

    if(!p){
      estado.textContent='Todavía no existe una inferencia publicada.';
      return;
    }

    const signed=n=>n==null?'—':(n>0?'+':'')+n.toFixed(2)+'%';
    const cls=n=>n<0?'negative':'positive';
    const num=n=>fmt(Math.round(n));

    document.getElementById('predMeta').textContent=
      'Modelo: '+p.modelo+
      ' | Entrenamiento hasta: '+p.fin_entrenamiento+
      ' | Origen: '+p.periodo_origen+
      ' | Predicción: '+p.periodo_prediccion;

    document.getElementById('predObservado').textContent=
      num(p.conexiones_nacionales_observadas);

    document.getElementById('predEstimado').textContent=
      num(p.conexiones_nacionales_estimadas);

    const v=document.getElementById('predVariacion');

    v.textContent=signed(p.variacion_nacional_estimada_pct);
    v.className=cls(p.variacion_nacional_estimada_pct);

    document.getElementById('predTerritorios').textContent=
      p.territorios;

    const filas=[...p.predicciones].sort(
      (a,b)=>a.variacion_estimada_pct-b.variacion_estimada_pct
    );

    const max=Math.max(
      1,...filas.map(x=>Math.abs(x.variacion_estimada_pct||0))
    );

    document.getElementById('predBarras').innerHTML=
      filas.map(x=>{
        const valor=x.variacion_estimada_pct;
        const ancho=Math.abs(valor||0)/max*100;
        const color=valor<0?'#aa342f':'#166c4a';

        return `<div class="barrow">
          <span>${esc(x.departamento)}</span>
          <div class="bartrack">
            <div class="fill"
              style="width:${ancho}%;background:${color}">
            </div>
          </div>
          <b class="${cls(valor)}">${signed(valor)}</b>
        </div>`;
      }).join('');

    document.getElementById('predTabla').innerHTML=
      filas.map(x=>`<tr>
        <td>${esc(x.departamento)}</td>
        <td>${num(x.conexiones_observadas)}</td>
        <td>${num(x.conexiones_predichas)}</td>
        <td>${num(x.variacion_estimada)}</td>
        <td class="${cls(x.variacion_estimada_pct)}">
          ${signed(x.variacion_estimada_pct)}
        </td>
      </tr>`).join('');

    document.getElementById('predAdvertencia').textContent=
      p.advertencia+
      ' Los valores predichos deben contrastarse con los próximos registros de OSIPTEL.';

    estado.textContent='Inferencia generada: '+p.generado_utc;

  }catch(e){
    estado.textContent='Error al consultar inferencia: '+e.message;
  }
}


async function refreshKpis(){
  const estado=document.getElementById('kpiEstado');
  const tarjetas=document.getElementById('kpiTarjetas');
  const ficha=document.getElementById('kpiFicha');

  try{
    const respuesta=await json('/api/kpis');
    const r=respuesta.reporte;

    if(!r){
      tarjetas.innerHTML='';
      ficha.innerHTML='';
      estado.textContent='No existe una capa de consumo publicada.';
      return;
    }

    tarjetas.innerHTML=r.kpis.map(k=>{
      const valor=k.valor==null?'No disponible':fmt(k.valor);

      return `<div class="stat">
        <label>${esc(k.nombre)}</label>
        <strong>${esc(valor)}</strong>
        <div class="small muted">
          ${esc(k.unidad)} · ${esc(k.periodo)}
        </div>
      </div>`;
    }).join('');

    ficha.innerHTML=r.kpis.map(k=>`<tr>
      <td>${esc(k.nombre)}</td>
      <td>${esc(k.formula)}</td>
      <td>${esc(k.frecuencia)}</td>
      <td>${esc(k.responsable)}</td>
      <td>${esc(k.decision)}</td>
    </tr>`).join('');

    estado.textContent=
      'Generado: '+r.generado_utc+' | '+r.advertencia;

  }catch(e){
    tarjetas.innerHTML='';
    ficha.innerHTML='';
    estado.textContent='Error al cargar indicadores: '+e.message;
  }
}

async function refresh(){refreshKpis();refreshPredicciones();try{const [st,rep,dec]=await Promise.all([json('/api/run-status'),json('/api/pruebas'),json('/api/decisiones')]);let x=st.estado||{};document.getElementById('runState').textContent='Acción '+(x.tarea||'ninguna')+': '+(x.fase||'SIN EJECUTAR')+' · '+(x.error||'');document.getElementById('log').textContent=st.log||'Sin registros';const r=rep.reporte;
 if(r){const n=r.pruebas.filter(x=>x.estado==='OK').length;document.getElementById('testState').textContent=r.estado==='APROBADO_TECNICAMENTE'?'6 / 6 OK':r.estado==='ERROR_PRUEBA'?'ERROR':n+' / 6';document.getElementById('testCount').textContent='Pruebas completadas '+n+'/6';document.getElementById('checks').innerHTML=r.pruebas.map(x=>`<p class="small ${x.estado==='OK'?'ok':'fail'}">${x.estado==='OK'?'✓':'✕'} ${esc(x.prueba)} · ${esc(x.estado)} (${x.segundos}s)</p>`).join('');}
 if(dec.decisions && (!payload || dec.decisions.generado_utc!==payload.generado_utc))render(dec.decisions);
 }catch(e){document.getElementById('runState').textContent='Error al leer estado: '+e.message}}
async function upload(){const f=document.getElementById('file').files[0];if(!f)return;const msg=document.getElementById('uploadmsg');msg.textContent='Subiendo a cuarentena...';try{const x=await json('/api/upload?filename='+encodeURIComponent(f.name),{method:'POST',headers:{'X-CSRF':token,'Content-Type':'application/octet-stream'},body:f});msg.textContent=x.mensaje+' · SHA-256 '+x.sha256.slice(0,16)+'…'}catch(e){msg.textContent='Error: '+e.message}}

// OSIPTEL_PDF_EVAL_V1
async function uploadEval(){
 const f=document.getElementById('pdfFile').files[0],m=document.getElementById('evalmsg'),o=document.getElementById('pdfResult');
 if(!f){m.textContent='Selecciona un PDF';return}
 if(!f.name.toLowerCase().endsWith('.pdf')){m.textContent='Solo PDF';return}
 m.textContent='Subiendo PDF a cuarentena...';o.textContent='';
 try{
   const u=await json('/api/upload?filename='+encodeURIComponent(f.name),{method:'POST',headers:{'X-CSRF':token,'Content-Type':'application/octet-stream'},body:f});
   m.textContent='PDF recibido; evaluando contenido...';
   window.osiptelNuevoPDF=u.archivo;
   const r=await json('/api/evaluar-pdf?file='+encodeURIComponent(u.archivo),{method:'POST',headers:{'X-CSRF':token}});
   const d=r.evaluacion;
   m.textContent='Evaluación terminada: '+d.estado+' | auditados: '+d.registros_auditados_encontrados+' | candidatos: '+d.candidatos_nuevos.length;
   const reduced={estado:d.estado,fuentes:d.familias_candidatas,sha256:d.sha256,paginas:d.paginas_totales,
     registros_auditados:d.registros_auditados_encontrados,verificados_automaticamente:d.registros_verificados_de_auditoria,
     hallazgos_auditoria:d.hallazgos_auditoria,candidatos:d.candidatos_nuevos,conflictos:d.conflictos_documentales_asociados,observaciones:d.observaciones};
   o.textContent=JSON.stringify(reduced,null,2);
 }catch(e){m.textContent='Error de evaluación: '+e.message;o.textContent='El archivo queda en cuarentena para revisión.'}
}


// OSIPTEL_NUEVA_INGESTA_CONTROLADA_V1
async function nuevoIngestar(){
 const n=window.osiptelNuevoPDF, m=document.getElementById('nuevoMensaje');
 if(!n){m.textContent='Primero sube y evalúa un PDF';return}
 try{const x=await json('/api/nuevo/ingestar?file='+encodeURIComponent(n),{method:'POST',headers:{'X-CSRF':token}});m.textContent=x.mensaje;await nuevoEstado()}
 catch(e){m.textContent='Error: '+e.message}
}
async function nuevoEstado(){
 const n=window.osiptelNuevoPDF;if(!n)return;
 try{const x=await json('/api/nuevo/estado?file='+encodeURIComponent(n));
  document.getElementById('nuevoNombre').textContent='PDF: '+n;
  document.getElementById('nuevoProceso').textContent=JSON.stringify(x.proceso,null,2);
 }catch(e){document.getElementById('nuevoMensaje').textContent='Error de consulta: '+e.message}
}
async function nuevoAprobar(){
 const n=window.osiptelNuevoPDF,m=document.getElementById('nuevoMensaje');
 if(!n){m.textContent='Primero sube y evalúa un PDF';return}
 const p={revisor:document.getElementById('nuevoRevisor').value,
  justificacion:document.getElementById('nuevoJustificacion').value,
  candidato_index:Number(document.getElementById('nuevoIndice').value),
  periodo:document.getElementById('nuevoPeriodo').value,ambito:document.getElementById('nuevoAmbito').value,
  valor:document.getElementById('nuevoValor').value,unidad:document.getElementById('nuevoUnidad').value};
 if(p.revisor.trim().length<3 || p.justificacion.trim().length<25){m.textContent='Falta revisor o justificación de 25 caracteres';return}
 if(!confirm('¿Confirmas haber contrastado la evidencia con el PDF original? Se registrará TU revisión, no una aprobación institucional.'))return;
 try{const x=await json('/api/nuevo/aprobar?file='+encodeURIComponent(n),
  {method:'POST',headers:{'X-CSRF':token,'Content-Type':'application/json'},body:JSON.stringify(p)});
  m.textContent=x.mensaje;await nuevoEstado();}
 catch(e){m.textContent='Error: '+e.message}
}
const originalUploadEval=typeof uploadEval==='function'?uploadEval:null;
if(originalUploadEval){uploadEval=async function(){await originalUploadEval();
 const n=window.osiptelNuevoPDF;
 if(n){
  document.getElementById('nuevoNombre').textContent='PDF: '+n;
  try{const x=await json('/api/evaluacion-pdf?file='+encodeURIComponent(n));
    const opts=x.evaluacion.candidatos_nuevos||[];
    const sel=document.getElementById('nuevoIndice');sel.innerHTML='';
    opts.forEach((v,i)=>{const opt=document.createElement('option');opt.value=String(i);opt.textContent=i+' · p.'+(v.pagina||'?')+' · '+(v.accion_detectada||v.tipo||'candidato');sel.appendChild(opt)});
  }catch(e){} await nuevoEstado();
 }
}}
setInterval(nuevoEstado,6000);

refresh();setInterval(refresh,6000);
</script>
<script>
/* Vista geográfica: capa de presentación. Solo consulta /api/predicciones. */
(function(){
'use strict';
const NS='http://www.w3.org/2000/svg';
const puntos=[
 ['Amazonas',-77.87,-6.23],['Áncash',-77.53,-9.53],['Apurímac',-72.88,-13.64],
 ['Arequipa',-71.54,-16.40],['Ayacucho',-74.22,-13.16],['Cajamarca',-78.50,-7.16],
 ['Callao',-77.14,-12.06],['Cusco',-71.97,-13.52],['Huancavelica',-74.98,-12.79],
 ['Huánuco',-76.24,-9.93],['Ica',-75.73,-14.07],['Junín',-75.22,-11.52],
 ['La Libertad',-79.03,-8.11],['Lambayeque',-79.84,-6.77],['Lima',-77.04,-12.04],
 ['Loreto',-73.25,-3.75],['Madre de Dios',-69.18,-12.60],['Moquegua',-70.93,-17.20],
 ['Pasco',-76.26,-10.68],['Piura',-80.63,-5.19],['Puno',-70.02,-15.84],
 ['San Martín',-76.37,-6.48],['Tacna',-70.25,-18.00],['Tumbes',-80.45,-3.57],
 ['Ucayali',-74.55,-8.38]
];
const norm=x=>String(x||'').normalize('NFD').replace(/[\u0300-\u036f]/g,'').replace(/[^a-z0-9 ]/gi,' ').replace(/\s+/g,' ').trim().toUpperCase();
const geoFmt=n=>n!==null&&n!==undefined&&n!==''&&Number.isFinite(Number(n))?new Intl.NumberFormat('es-PE',{maximumFractionDigits:0}).format(Number(n)):'—';
const geoPct=n=>n!==null&&n!==undefined&&n!==''&&Number.isFinite(Number(n))?(Number(n)>0?'+':'')+Number(n).toFixed(2)+' %':'—';
let registro=[],seleccion=null,metrica='variacion',version=null;
const pins=document.getElementById('peruPins');
const match=(nombre)=>registro.find(r=>norm(r.departamento)===norm(nombre)) || null;
function project(lon,lat){return [65+(lon+82)*29,30+(.2-lat)*26];}
function el(id){return document.getElementById(id)}
function print(id,value){const node=el(id);if(node)node.textContent=value}
function colorFor(d){return !d||!Number.isFinite(Number(d.variacion_estimada_pct))?'#7b98ac':Number(d.variacion_estimada_pct)<0?'#ff837f':'#36dfbe'}
function markerRadius(d){if(!d)return 5.3;if(metrica==='variacion')return 6.1;const key=metrica==='observadas'?'conexiones_observadas':'conexiones_predichas';const n=Math.max(0,Number(d[key])||0),max=Math.max(1,...registro.map(v=>Math.max(0,Number(v[key])||0)));return 5+6*Math.sqrt(n/max)}
function renderPins(){
 pins.replaceChildren();
 puntos.forEach(([name,lon,lat])=>{
  const d=match(name),[x,y]=project(lon,lat),selected=norm(name)===norm(seleccion);
  const group=document.createElementNS(NS,'g');
  const halo=document.createElementNS(NS,'circle');halo.setAttribute('cx',x);halo.setAttribute('cy',y);halo.setAttribute('r',selected?'15':'10');halo.setAttribute('fill',colorFor(d));halo.setAttribute('opacity',selected?'.18':'.075');group.appendChild(halo);
  const pin=document.createElementNS(NS,'circle');pin.setAttribute('cx',x);pin.setAttribute('cy',y);pin.setAttribute('r',markerRadius(d));pin.setAttribute('fill',colorFor(d));pin.setAttribute('stroke',selected?'white':'#0b2134');pin.setAttribute('stroke-width','2');pin.setAttribute('class','map-marker'+(selected?' selected':''));pin.setAttribute('tabindex','0');pin.setAttribute('role','button');pin.setAttribute('aria-label','Seleccionar '+name);pin.setAttribute('data-name',name);
  const tip=document.createElementNS(NS,'title');tip.textContent=name+(d?' · '+geoPct(d.variacion_estimada_pct):' · Sin predicción coincidente');pin.appendChild(tip);
  pin.addEventListener('click',()=>select(name));pin.addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();select(name)}});group.appendChild(pin);
  if(selected){const label=document.createElementNS(NS,'text');label.setAttribute('x',x+13);label.setAttribute('y',y-10);label.setAttribute('fill','#efffff');label.setAttribute('font-size','12');label.setAttribute('font-weight','750');label.setAttribute('paint-order','stroke');label.setAttribute('stroke','#092033');label.setAttribute('stroke-width','4');label.textContent=name;group.appendChild(label)}
  pins.appendChild(group);
 });
}
function select(name){seleccion=name||null;print('geoName',seleccion||'Todo el Perú');const d=seleccion?match(seleccion):null;
 const total=version||{};
 const nObs=d?d.conexiones_observadas:total.conexiones_nacionales_observadas;
 const nPred=d?d.conexiones_predichas:total.conexiones_nacionales_estimadas;
 const nVar=d?d.variacion_estimada_pct:total.variacion_nacional_estimada_pct;
 const nDiff=d?d.variacion_estimada:(Number.isFinite(Number(nPred))&&Number.isFinite(Number(nObs))?Number(nPred)-Number(nObs):null);
 print('geoValue',geoPct(nVar));print('geoObs',geoFmt(nObs));print('geoPred',geoFmt(nPred));print('geoDiff',geoFmt(nDiff));print('geoCount',seleccion?(d?'1 territorio':'Sin coincidencia'):(Number.isFinite(Number(total.territorios))?total.territorios+' territorios':'—'));
 print('geoState',seleccion?'Detalle':'Vista nacional');
 el('geoValue').style.color=Number(nVar)<0?'#ff837f':'#36dfbe';
 const q=norm(seleccion);['predTabla','predBarras'].forEach(id=>{
  const host=el(id);if(!host)return;
  const rows=id==='predTabla'?host.querySelectorAll('tr'):host.querySelectorAll('.barrow');
  rows.forEach(row=>{
   const label=id==='predTabla'?row.querySelector('td'):row.querySelector('span');
   row.style.display=(!q||norm(label?.textContent)===q)?'':'none';
  });
 });
 renderPins();
}
function ranking(){
 const data=[...registro].filter(x=>Number.isFinite(Number(x.variacion_estimada_pct)))
 .sort((a,b)=>Number(a.variacion_estimada_pct)-Number(b.variacion_estimada_pct)).slice(0,6);
 const place=el('geoRanking');place.replaceChildren();
 if(!data.length){const p=document.createElement('p');p.className='small muted';p.textContent='No hay predicciones publicadas.';place.appendChild(p);return}
 data.forEach((d,i)=>{
  const row=document.createElement('div');row.className='rank-row';row.setAttribute('role','button');row.setAttribute('tabindex','0');row.setAttribute('aria-label','Ver '+d.departamento);
  row.innerHTML='<span class="rank-index">'+(i+1)+'</span><span class="rank-name">'+esc(d.departamento)+'</span><b class="rank-value '+(Number(d.variacion_estimada_pct)<0?'negative':'positive')+'">'+geoPct(d.variacion_estimada_pct)+'</b>';
  row.addEventListener('click',()=>select(d.departamento));row.addEventListener('keydown',e=>{if(e.key==='Enter'||e.key===' '){e.preventDefault();select(d.departamento)}});place.appendChild(row);
 });
}
async function actualizarGeo(){
 try{
  const data=await json('/api/predicciones');
  version=data.predicciones||null;registro=Array.isArray(version?.predicciones)?version.predicciones:[];
  ranking();select(seleccion);
  print('sidebarStatus','API conectada');print('lastRefresh','Actualizado '+new Date().toLocaleTimeString('es-PE',{hour:'2-digit',minute:'2-digit'}));
 }catch(err){print('sidebarStatus','API no disponible');print('lastRefresh','Error de sincronización');console.warn('Mapa OSIPTEL:',err.message)}
}
const originalRefreshPredicciones=refreshPredicciones;
refreshPredicciones=async function(){await originalRefreshPredicciones();await actualizarGeo()};
el('geoMetric').addEventListener('change',e=>{metrica=e.target.value;renderPins()});
el('geoClear').addEventListener('click',()=>{el('geoSearch').value='';select(null)});
el('geoSearch').addEventListener('input',e=>{
 const t=norm(e.target.value);if(!t){select(null);return}
 const found=puntos.find(v=>norm(v[0]).includes(t));if(found)select(found[0]);
});
const links=[...document.querySelectorAll('.navlink')];
links.forEach(a=>a.addEventListener('click',()=>{links.forEach(x=>x.classList.remove('active'));a.classList.add('active')}));
renderPins();actualizarGeo();
})();
</script>

</body>
</html>
'''

def send(h,status,obj):
  body=json.dumps(obj,ensure_ascii=False).encode('utf-8');h.send_response(status)
  h.send_header('Content-Type','application/json; charset=utf-8')
  h.send_header('Cache-Control','no-store');h.send_header('Content-Length',str(len(body)))
  h.end_headers();h.wfile.write(body)

def read_json(path):
  try:return json.loads(path.read_text(encoding='utf-8')) if path.is_file() else None
  except (OSError,ValueError):return None

def log_tail(path,n=32000):
  if not path.is_file():return ''
  with path.open('rb') as f:
    f.seek(0,os.SEEK_END);f.seek(max(0,f.tell()-n));return f.read().decode('utf-8','replace')

class Handler(BaseHTTPRequestHandler):
  def do_GET(self):
    u=urlparse(self.path);route=u.path
    if rutas_nuevas.route_get(self,u):return
    if route=='/':
      data=HTML.replace('__TOKEN__',json.dumps(TOKEN)).encode('utf-8');self.send_response(200)
      self.send_header('Content-Type','text/html; charset=utf-8');self.send_header('Content-Length',str(len(data)))
      self.send_header('Cache-Control','no-store');self.end_headers();self.wfile.write(data)
    elif route=='/api/run-status':
      state=read_json(OUT/'estado_panel.json')
      send(self,200,{'estado':state,'log':log_tail(OUT/'accion_ultima.log')})
    elif route=='/api/pruebas':send(self,200,{'reporte':read_json(OUT/'reporte_pruebas.json')})
    elif route=='/api/decisiones':send(self,200,{'decisions':read_json(OUT/'decisiones.json')})
    elif route=='/api/kpis':
      send(self,200,{'reporte':read_json(KPIS)})
    elif route=='/api/predicciones':
      send(self,200,{'predicciones':read_json(PREDICCIONES)})
    elif route=='/api/uploads':
      QUARANTINE.mkdir(parents=True,exist_ok=True)
      paths=sorted((x for x in QUARANTINE.iterdir() if x.is_file()),key=lambda x:x.stat().st_mtime,reverse=True)[:25]
      send(self,200,{'archivos':[{'nombre':x.name,'bytes':x.stat().st_size} for x in paths]})
    elif route=='/api/evaluacion-pdf':
      name=parse_qs(u.query).get('file',[''])[0]
      if not re.fullmatch(r'[0-9a-f]{12}_[^/\\]{1,130}\.pdf',name,re.I):
        return send(self,400,{'error':'Nombre de PDF no valido'})
      file=RUN/'evaluaciones_pdf'/(name+'.json')
      if not file.is_file():return send(self,404,{'error':'PDF aun no evaluado'})
      send(self,200,{'evaluacion':read_json(file)})
    elif route=='/api/download':
      key=parse_qs(u.query).get('file',[''])[0]
      if key not in ['pruebas','decisiones']:return send(self,404,{'error':'Archivo no permitido'})
      path=OUT/('reporte_pruebas.json' if key=='pruebas' else 'decisiones.json')
      if not path.is_file():return send(self,404,{'error':'Archivo no generado'})
      raw=path.read_bytes();self.send_response(200)
      self.send_header('Content-Type','application/json; charset=utf-8')
      self.send_header('Content-Disposition','attachment; filename="'+path.name+'"')
      self.send_header('Content-Length',str(len(raw)));self.end_headers();self.wfile.write(raw)
    else:send(self,404,{'error':'Ruta inexistente'})

  def do_POST(self):
    if os.getenv('OSIPTEL_NEXUS_READ_ONLY')=='1':return send(self,403,{'error':'Vista previa: operaciones de escritura deshabilitadas'})
    if self.headers.get('X-CSRF')!=TOKEN:return send(self,403,{'error':'CSRF invalido'})
    u=urlparse(self.path);query=parse_qs(u.query)
    if rutas_nuevas.route_post(self,u,query):return
    if u.path=='/api/run':
      task=query.get('task',[''])[0]
      if task not in ('todo','decisiones','preflight','publish'):
        return send(self,400,{'error':'Accion no valida'})
      state=read_json(OUT/'estado_panel.json')
      if state and state.get('fase')=='EJECUTANDO':
        return send(self,409,{'error':'Ya hay una accion activa; actualice estado'})
      with (OUT/'lanzamientos_panel.log').open('ab') as log:
        proc=subprocess.Popen([sys.executable,str(HERE/'accion.py'),'--task',task],
              cwd=str(HERE),stdout=log,stderr=subprocess.STDOUT,start_new_session=True,close_fds=True)
      send(self,202,{'mensaje':'Acción solicitada: '+task+' · PID '+str(proc.pid)})
    elif u.path=='/api/upload':
      name=os.path.basename(unquote(query.get('filename',[''])[0]).strip()).replace('\\','_')
      if not name or len(name)>130 or Path(name).suffix.lower() not in ('.pdf','.xlsx','.zip','.csv'):
        return send(self,400,{'error':'Extensión o nombre inválido'})
      try:size=int(self.headers.get('Content-Length','-1'))
      except ValueError:size=-1
      if size<1 or size>MAX_SIZE:return send(self,413,{'error':'Tamaño no permitido'})
      QUARANTINE.mkdir(parents=True,exist_ok=True)
      dest=QUARANTINE/(uuid.uuid4().hex[:12]+'_'+name)
      digest=hashlib.sha256();remaining=size
      with dest.open('xb') as out:
        while remaining>0:
          chunk=self.rfile.read(min(1024*1024,remaining))
          if not chunk:
            dest.unlink()
            return send(self,400,{'error':'Archivo incompleto'})
          out.write(chunk);digest.update(chunk);remaining-=len(chunk)
      send(self,201,{'mensaje':'Archivo guardado EN CUARENTENA (NO procesado)','archivo':dest.name,'sha256':digest.hexdigest()})
    elif u.path=='/api/evaluar-pdf':
      name=query.get('file',[''])[0]
      if not re.fullmatch(r'[0-9a-f]{12}_[^/\\]{1,130}\.pdf',name,re.I):
        return send(self,400,{'error':'Identificador PDF no valido'})
      pdf=QUARANTINE/name
      if not pdf.is_file() or pdf.is_symlink():return send(self,404,{'error':'PDF no esta en cuarentena'})
      try:
        from evaluar_pdf import evaluar_archivo
        result=evaluar_archivo(pdf)
        target=RUN/'evaluaciones_pdf'
        target.mkdir(parents=True,exist_ok=True)
        result_path=target/(name+'.json')
        temporal=target/(name+'.json.tmp')
        temporal.write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n',encoding='utf-8')
        os.replace(temporal,result_path)
        send(self,200,{'mensaje':'PDF evaluado sin afectar HDFS','evaluacion':result,'url_resultado':'/api/evaluacion-pdf?file='+name})
      except (ValueError,RuntimeError,subprocess.TimeoutExpired) as e:
        send(self,422,{'error':str(e)[:400]})
    else:send(self,404,{'error':'Ruta inexistente'})

if __name__=='__main__':
  OUT.mkdir(parents=True,exist_ok=True)
  server=ThreadingHTTPServer(('127.0.0.1',PORT),Handler)
  print('Panel OSIPTEL pruebas y decisiones: http://127.0.0.1:%d'%PORT,flush=True)
  print('Solo loopback; usar tunel SSH',flush=True)
  server.serve_forever()
