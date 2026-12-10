#!/usr/bin/env python3
"""

  sudo /ruta/del/venv/bin/python3 web_nube.py instalar      # crea el servicio y lo deja corriendo
  python3 web_nube.py servicio                              # lo ejecuta systemd
  python3 web_nube.py verificar [--desde-id N --entry-base M]   # integridad y conteos (P3, I1)
  python3 web_nube.py saltar-historico                      # no publicar lo que ya hay en la base
"""
import argparse #leer comandos de la temrinal
import getpass
import json
import logging
import os
import shutil
import sqlite3
import subprocess
import sys
import threading 
import time
import urllib.error  #urlib peticiones de http
import urllib.parse
import urllib.request
from contextlib import closing
from datetime import datetime, timezone


#lee credenciales y puertos desde las variables
DB_PATH = os.environ.get("DB_PATH", "/var/lib/tostador/tostador.db")
API_KEY = os.environ.get("THINGSPEAK_API_KEY", "").strip()      # fuera del codigo (nube.env)
CANAL = os.environ.get("THINGSPEAK_CHANNEL", "3595820").strip()
READ_KEY = os.environ.get("THINGSPEAK_READ_KEY", "").strip()    # solo si el canal es privado
PUERTO = int(os.environ.get("WEB_PORT", "5000"))

BULK_URL = "https://api.thingspeak.com/channels/%s/bulk_update.json" % CANAL
PERIODO_S = 16          # >= 15 s entre envios (plan gratuito)
LOTE_MAX = 900          # filas por lote (limite gratuito: 960 mensajes por bulk_update)
ESPERA_MAX_S = 300      # tope del backoff si se va el internet

INSTALL_DIR = "/opt/tostador-gateway" 
ENV_FILE = "/etc/tostador/nube.env"
UNIT_FILE = "/etc/systemd/system/tostador-web.service"

log = logging.getLogger("web_nube")

UNIT = """\
[Unit]
Description=Servidor web local + ThingSpeak del tostador
After=network-online.target tostador-gateway.service  #arranca despues de internet y gateway
Wants=network-online.target

[Service]
User=tostador
Group=tostador
EnvironmentFile=/etc/tostador/nube.env
ExecStart=__PY__ /opt/tostador-gateway/web_nube.py servicio
Restart=on-failure #reiniciando si falla 
RestartSec=3

[Install]
WantedBy=multi-user.target
"""

# Estado de sincronizacion PERSISTENTE (P1): una sola fila en la misma base SQLite
SYNC_SQL = """
CREATE TABLE IF NOT EXISTS sync_nube (
    id                INTEGER PRIMARY KEY CHECK (id = 1),
    last_synced_id    INTEGER NOT NULL DEFAULT 0,   -- ultimo lecturas.id confirmado por ThingSpeak
    entradas_enviadas INTEGER NOT NULL DEFAULT 0,
    lotes_ok          INTEGER NOT NULL DEFAULT 0,
    ultimo_ok_ms      INTEGER,
    ultimo_http       INTEGER,
    ultimo_msg        TEXT
);
INSERT OR IGNORE INTO sync_nube (id) VALUES (1);
"""

PAGINA = r"""<!DOCTYPE html>  #50 lecturas
<html lang="es">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Tostador de café - Dashboard local</title>
<style>
  body { font-family: Arial, sans-serif; background: #f4f4f9; color: #333; text-align: center; padding: 14px; }
  h1 { color: #7a4a26; margin: 4px 0; }
  .sub { color: #555; font-size: .92rem; margin: 4px 0; }
  .banner { display: inline-block; padding: 6px 18px; border-radius: 99px; color: #fff; font-weight: bold; margin: 8px 0; }
  .ok { background: #2f855a; } .mal { background: #c53030; } .gris { background: #888; }
  .cards { display: flex; gap: 12px; justify-content: center; flex-wrap: wrap; margin: 12px 0; }
  .card { background: #fff; border-radius: 12px; padding: 12px 24px; min-width: 220px; box-shadow: 0 0 10px rgba(0,0,0,.1); }
  .card h3 { margin: 0; font-size: .8rem; color: #666; letter-spacing: .05em; }
  .big { font-size: 2.1rem; font-weight: bold; color: #7a4a26; }
  .panel { background: #fff; border-radius: 12px; padding: 10px; margin: 12px auto; max-width: 860px; box-shadow: 0 0 10px rgba(0,0,0,.1); }
  canvas { width: 100%; height: auto; }
  table { margin: 0 auto; border-collapse: collapse; width: 96%; max-width: 860px; background: #fff; box-shadow: 0 0 10px rgba(0,0,0,.1); }
  th, td { padding: 6px; border: 1px solid #ddd; font-size: .88rem; }
  th { background: #7a4a26; color: #fff; }
  tr:nth-child(even) { background: #f2f2f2; }
</style>
</head>
<body>
<h1>Tostador de café</h1>
<div id="estado" class="banner gris">Conectando…</div>
<div class="sub">Última actualización: <b id="upd">--</b> (hora de este navegador)</div>
<div class="sub">Nodo: <span id="nodo">--</span></div>
<div class="sub">Pendientes de publicar en ThingSpeak: <b id="pend">--</b> · <span id="nube">--</span></div>

<div class="cards">
  <div class="card"><h3>CAFÉ</h3><div class="big" id="tc">--</div><div id="ac"></div></div>
  <div class="card"><h3>TAMBOR</h3><div class="big" id="tt">--</div><div id="at"></div></div>
</div>

<div class="panel">
  <canvas id="cv" width="820" height="280"></canvas>
  <div class="sub"><span style="color:#7a4a26">■ Café</span> &nbsp; <span style="color:#2a6f97">■ Tambor</span> (°C)</div>
</div>

<table>
  <thead><tr><th>Fecha y hora</th><th>Sensor</th><th>Temp (°C)</th><th>Tueste</th><th>Alerta</th><th>t tueste</th><th>seq</th></tr></thead>
  <tbody id="tb"></tbody>
</table>
#tiempo y muestras
<script>
const PERIODO_MS = 5000, MAX_FILAS = 50, MAX_PUNTOS = 300;
const $ = id => document.getElementById(id);
let ultimoId = 0, filas = [], serie = { CAFE: [], TAMBOR: [] };

#la primera convierte caracteres en codigo HTML para dibujarlas en la tabla
const esc = s => String(s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const fmt = ms => new Date(ms).toLocaleString('es-CO', { hour12: false });
const mmss = s => String(Math.floor(s / 60)).padStart(2, '0') + ':' + String(s % 60).padStart(2, '0');

function banner(ok, msg) {
  const b = $('estado');
  b.className = 'banner ' + (ok ? 'ok' : 'mal');
  b.textContent = ok ? '● Conectado · se actualiza cada 5 s' : '● Sin conexión: ' + msg + ' (reintentando…)';
}

function tarjeta(sensor, idT, idA) {
  const f = filas.find(r => r.sensor === sensor);          // filas va ordenado: la mas reciente primero
  if (!f) { $(idT).textContent = '--'; $(idA).textContent = 'Sin datos'; return; }
  $(idT).textContent = f.ok ? f.temp_c.toFixed(1) + ' °C' : 'DESCONECTADA';
  $(idA).textContent = f.alerta + ' · ' + f.tueste + ' · t = ' + mmss(f.t_tueste_s);
}

function tabla() {
  $('tb').innerHTML = filas.map(f =>
    '<tr><td>' + esc(fmt(f.ts_ms)) + '</td><td>' + esc(f.sensor) + '</td><td>' +
    (f.ok ? f.temp_c.toFixed(1) : 'DESC.') + '</td><td>' + esc(f.tueste) + '</td><td>' + esc(f.alerta) +
    '</td><td>' + mmss(f.t_tueste_s) + '</td><td>' + f.seq + '</td></tr>').join('');
}

function dibujar() { #dibuja sobre el canvas 
  const cv = $('cv'), x = cv.getContext('2d'), W = cv.width, H = cv.height;
  x.clearRect(0, 0, W, H);
  const todos = serie.CAFE.concat(serie.TAMBOR);
  if (todos.length < 2) { x.fillStyle = '#888'; x.font = '14px sans-serif'; x.fillText('Sin datos suficientes', 20, 30); return; }
  const t0 = Math.min(...todos.map(p => p.t)), t1 = Math.max(...todos.map(p => p.t));
  let v0 = Math.min(...todos.map(p => p.v)), v1 = Math.max(...todos.map(p => p.v));
  const pad = Math.max(5, (v1 - v0) * 0.1); v0 -= pad; v1 += pad;
  const L = 48, R = 10, T = 10, B = 24;
  const X = t => L + (t - t0) / Math.max(1, t1 - t0) * (W - L - R);
  const Y = v => T + (v1 - v) / (v1 - v0) * (H - T - B);
  x.strokeStyle = '#ddd'; x.fillStyle = '#555'; x.font = '11px sans-serif'; x.lineWidth = 1;
  for (let i = 0; i <= 4; i++) {
    const v = v0 + (v1 - v0) * i / 4, y = Y(v);
    x.beginPath(); x.moveTo(L, y); x.lineTo(W - R, y); x.stroke();
    x.fillText(v.toFixed(0) + '°', 4, y + 4);
  }
  for (let i = 0; i <= 3; i++) {
    const t = t0 + (t1 - t0) * i / 3;
    x.fillText(new Date(t).toLocaleTimeString('es-CO', { hour12: false }), X(t) - 24, H - 6);
  }
  const linea = (pts, col) => {
    if (pts.length < 2) return;
    x.strokeStyle = col; x.lineWidth = 2.2; x.beginPath();
    pts.forEach((p, i) => i ? x.lineTo(X(p.t), Y(p.v)) : x.moveTo(X(p.t), Y(p.v)));
    x.stroke();
  };
  linea(serie.CAFE, '#7a4a26'); linea(serie.TAMBOR, '#2a6f97');
}

function aplicar(d) {
  for (const f of d.filas) {
    if (f.id > ultimoId) ultimoId = f.id;
    filas.push(f);
    if (f.ok && serie[f.sensor]) serie[f.sensor].push({ t: f.ts_ms, v: f.temp_c });
  }
  filas.sort((a, b) => b.ts_ms - a.ts_ms || b.id - a.id);
  filas = filas.slice(0, MAX_FILAS);
  for (const k in serie) { serie[k].sort((a, b) => a.t - b.t); serie[k] = serie[k].slice(-MAX_PUNTOS); }

  $('upd').textContent = new Date().toLocaleString('es-CO', { hour12: false });
  $('nodo').textContent = d.nodo
    ? d.nodo.id + ': ' + d.nodo.estado + ' (último dato hace ' + Math.max(0, Math.round((d.ahora_ms - d.nodo.last_seen_ms) / 1000)) + ' s)'
    : 'sin nodos registrados';
  $('pend').textContent = d.pendientes;
  let t = 'ThingSpeak: ';
  if (!d.nube) t += 'publicador no iniciado';
  else if (d.nube.ultimo_msg && d.nube.ultimo_msg !== 'ok') t += '⚠ ' + d.nube.ultimo_msg;
  else t += d.nube.ultimo_ok_ms ? 'último envío ' + fmt(d.nube.ultimo_ok_ms) : 'sin envíos aún';
  $('nube').textContent = t;
  tarjeta('CAFE', 'tc', 'ac'); tarjeta('TAMBOR', 'tt', 'at');
  tabla(); dibujar();
}

async function ciclo() {
  const ctrl = new AbortController();
  const to = setTimeout(() => ctrl.abort(), 4000);
  try {  
  3polling cada 5 segundos y en la primero pide todas las muestras, despues solo pide las nuevas utilizando desde_id=ultimo id
    const url = ultimoId ? '/api/datos?desde_id=' + ultimoId + '&limite=200' : '/api/datos?limite=' + MAX_PUNTOS;
    const r = await fetch(url, { cache: 'no-store', signal: ctrl.signal });
    const d = await r.json().catch(() => ({ ok: false, error: 'respuesta inválida (HTTP ' + r.status + ')' }));
    if (!r.ok || !d.ok) throw new Error(d.error || ('HTTP ' + r.status));
    aplicar(d);
    banner(true);
  } catch (e) {
    banner(false, e.name === 'AbortError' ? 'el servidor no responde' : (e.name === 'TypeError' ? 'no se alcanza el servidor' : e.message));
  } finally {
    clearTimeout(to);
    setTimeout(ciclo, PERIODO_MS);
  }
}
ciclo();
</script>
</body>
</html>
"""


# ----------------------------------------------------------------------------
# Base de datos
# ----------------------------------------------------------------------------
def db_escritura():
  #escribe los cambios nuevos al final de un archivo separado llamado tostador.db-wal, el journal_model wall
  #jorunal lo que hace es registrar cambios de forma temporal antes de aplicarlos al archivo principal
    c = sqlite3.connect(DB_PATH, timeout=10) # PRAGMA: consulta o configura comportamiento 
    c.execute("PRAGMA journal_mode=WAL")  #Revisa bloques dañados del archivo tostador.db
    c.execute("PRAGMA synchronous=FULL")          # el estado de sync sobrevive a un corte de energia
  #obliga al sistema a confirmar q los datos se grabaron fisicamente en la tarjeta antes de continuar, protegiendo el puntero de sincronización.
    return c


def db_lectura():
    """Solo lectura: no bloquea al suscriptor (WAL permite leer mientras se escribe)."""
    if not os.path.exists(DB_PATH):
        raise sqlite3.OperationalError("no such table: la base aun no existe")
    c = sqlite3.connect(DB_PATH, timeout=2)
    c.execute("PRAGMA query_only=ON")  #abre consultas de la pag,web para q esta no modifique ni bloquee tablas..
    return c


# ----------------------------------------------------------------------------
# ThingSpeak (hilo separado del suscriptor MQTT)
#   field1 = temp cafe (C) | field2 = temp tambor (C) | field3 = tiempo de tueste (s)
# ----------------------------------------------------------------------------
def fmt_created_at(seg):
    return datetime.fromtimestamp(seg, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S +0000")


def armar_lote(c, last_id):
    filas = c.execute("SELECT id, ts_origen, sensor, temp_c, ok, t_tueste_s FROM lecturas "
                      "WHERE id > ? ORDER BY id LIMIT ?", (last_id, LOTE_MAX)).fetchall()
    if len(filas) == LOTE_MAX:                    # no partir un mismo segundo entre dos lotes
        ult_seg = filas[-1][1] // 1000
        while len(filas) > 1 and filas[-1][1] // 1000 == ult_seg:
            filas.pop()
    entradas = {}
    for _id, ts, sensor, temp, ok, tts in filas:
        if not ok:                                # termocupla desconectada: no se publica un 0 falso
            continue
        e = entradas.setdefault(ts // 1000, {"created_at": fmt_created_at(ts // 1000)}) #create_ad fusiona los datos separados de cafe y tambor, omite cuando Ok=0
        e["field1" if sensor == "CAFE" else "field2"] = round(temp, 2)
        e["field3"] = tts
    return filas, [entradas[k] for k in sorted(entradas)]

#como viajan datos desde raspi hasta servidores de thinspeak
#como es por el metodo post para enviar el datos, porque se entrega indo 
def post_bulk(updates):
    cuerpo = json.dumps({"write_api_key": API_KEY, "updates": updates}).encode("utf-8") #toma la clave y todas las lecturas y las envia en una cadena de texto JSON
    req = urllib.request.Request(BULK_URL, data=cuerpo, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=15) as r: #da 15 segudnos de espera si thinspeak no funciona
            return r.status, r.read().decode("utf-8", "replace").strip()
    except urllib.error.HTTPError as e:           # 400, 401, 429...: hay codigo que interpretar
        return e.code, e.read().decode("utf-8", "replace").strip()


def registrar_error(db, http, msg):
    with db:
        db.execute("UPDATE sync_nube SET ultimo_http=?, ultimo_msg=? WHERE id=1", (http, msg[:200]))
    log.warning("ThingSpeak: %s", msg)

#http responde con 200 o 202
def publicar_una_vez():
    """Devuelve (estado, espera_minima_s) con estado = 'vacio' | 'ok' | 'error'."""
    with closing(db_escritura()) as db:
        db.executescript(SYNC_SQL)
        last_id = db.execute("SELECT last_synced_id FROM sync_nube WHERE id=1").fetchone()[0]
        filas, updates = armar_lote(db, last_id)
        if not filas:
            return "vacio", 0
        nuevo_last = filas[-1][0]
        if not updates:                           # solo filas sin dato valido: se avanza el cursor
            with db:
                db.execute("UPDATE sync_nube SET last_synced_id=? WHERE id=1", (nuevo_last,))
            return "ok", 0

        try:
            http, cuerpo = post_bulk(updates)
        except OSError as exc:                    # sin Internet, DNS, timeout...
            registrar_error(db, None, "sin Internet o timeout: %s" % exc)
            return "error", 0

        if http in (200, 202) and cuerpo != "0":
            with db:   # ---- UNICO lugar donde algo pasa a "enviado": tras la respuesta exitosa ----
                db.execute(
                    "UPDATE sync_nube SET last_synced_id=?, entradas_enviadas=entradas_enviadas+?, "
                    "lotes_ok=lotes_ok+1, ultimo_ok_ms=?, ultimo_http=?, ultimo_msg='ok' WHERE id=1",
                    (nuevo_last, len(updates), int(time.time() * 1000), http))
            log.info("ThingSpeak OK (HTTP %d): %d entradas, ids hasta %d", http, len(updates), nuevo_last)
            return "ok", 0

        if http in (401, 403):
            registrar_error(db, http, "API key invalida o sin permiso (HTTP %d)" % http)
            return "error", 120
        if http == 429:
            registrar_error(db, http, "demasiados envios (HTTP 429): se espera")
            return "error", 60
        registrar_error(db, http, "ThingSpeak respondio HTTP %s: %s" % (http, cuerpo[:80]))
        return "error", 0


def hilo_thingspeak():
    if not API_KEY:
        log.warning("THINGSPEAK_API_KEY vacia: no se publica (los pendientes se acumulan en SQLite)")
        return
    log.info("Publicador ThingSpeak activo (canal %s)", CANAL)
    espera = PERIODO_S
    while True:
        try:
            estado, minimo = publicar_una_vez()
        except Exception:
            log.exception("Error inesperado publicando")
            estado, minimo = "error", 0
        if estado == "error":                     # backoff exponencial con tope, hasta de 300segundos
            espera = min(max(espera * 2, minimo, PERIODO_S), ESPERA_MAX_S)
            log.info("Reintento en %d s", espera)
        else:
            espera = PERIODO_S
        time.sleep(espera)


# ----------------------------------------------------------------------------
# Servidor web local (W1, W2, W3, P4)
# ----------------------------------------------------------------------------
def crear_app():
    from flask import Flask, Response, jsonify, request
    app = Flask(__name__)

    @app.route("/")
    def pagina(): 
        return Response(PAGINA, mimetype="text/html")

    @app.route("/api/datos") #recibe desde_id y limite en request.arg.get
    def api_datos():
        try:
            desde = int(request.args.get("desde_id", "0"))
            limite = max(1, min(int(request.args.get("limite", "50")), 500))
        except ValueError:
            return jsonify(ok=False, error="parametros invalidos"), 400
        ahora = int(time.time() * 1000)
        vacio = dict(ok=True, ahora_ms=ahora, filas=[], max_id=0, pendientes=0, nodo=None, nube=None)
        try:
            with closing(db_lectura()) as c:
                if desde <= 0:            # primera carga: los ultimos N registros
                    rows = c.execute(
                        "SELECT id, seq, ts_origen, sensor, temp_c, ok, tueste, alerta, t_tueste_s "
                        "FROM lecturas ORDER BY id DESC LIMIT ?", (limite,)).fetchall()[::-1]
                else:                     # despues: solo registros nuevos
                    rows = c.execute(
                        "SELECT id, seq, ts_origen, sensor, temp_c, ok, tueste, alerta, t_tueste_s "
                        "FROM lecturas WHERE id > ? ORDER BY id LIMIT ?", (desde, limite)).fetchall()
                max_id = c.execute("SELECT COALESCE(MAX(id), 0) FROM lecturas").fetchone()[0]
                nodo = c.execute("SELECT device_id, estado, last_seen FROM nodos "
                                 "ORDER BY last_seen DESC LIMIT 1").fetchone()
                try:
                    s = c.execute("SELECT last_synced_id, entradas_enviadas, lotes_ok, ultimo_ok_ms, "
                                  "ultimo_http, ultimo_msg FROM sync_nube WHERE id=1").fetchone()
                except sqlite3.OperationalError:          # el publicador aun no creo la tabla
                    s = None
                pendientes = c.execute("SELECT COUNT(*) FROM lecturas WHERE id > ?", #mira cuando faltan por subir 
                                       (s[0] if s else 0,)).fetchone()[0]
        except sqlite3.OperationalError as exc:
            if "no such table" in str(exc):               # base vacia: no es un error
                return jsonify(vacio)    
            return jsonify(ok=False, error="base de datos no disponible: %s" % exc), 503
        except sqlite3.Error as exc:
            return jsonify(ok=False, error="error de base de datos: %s" % exc), 503

        return jsonify(  #retorna estructura 
            ok=True, ahora_ms=ahora, max_id=max_id, pendientes=pendientes,
            filas=[dict(id=r[0], seq=r[1], ts_ms=r[2], sensor=r[3], temp_c=r[4], ok=r[5],
                        tueste=r[6], alerta=r[7], t_tueste_s=r[8]) for r in rows],
            nodo=dict(id=nodo[0], estado=nodo[1], last_seen_ms=nodo[2]) if nodo else None,
            nube=dict(last_synced_id=s[0], entradas_enviadas=s[1], lotes_ok=s[2], ultimo_ok_ms=s[3],
                      ultimo_http=s[4], ultimo_msg=s[5]) if s else None)

    return app


def servicio():
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("werkzeug").setLevel(logging.WARNING)      # no llenar el journal cada 5 s
    threading.Thread(target=hilo_thingspeak, daemon=True, name="thingspeak").start()  #primero hilo de ejecucion thread.threading y el daemin es el hilo subordinado 
    app = crear_app()
    log.info("Servidor web en http://0.0.0.0:%d", PUERTO)
    app.run(host="0.0.0.0", port=PUERTO, debug=False, use_reloader=False, threaded=True)  #cuando da 0.0.0 enciende el servidor flask, threaded=true permite varios compus conectados al dasborad 
#Esto es obligatorio en producción porque si use_reloader estuviera en True, Flask duplicaría el proceso en memoria y terminaría arrancando dos hilos de ThingSpeak al mismo tiempo, provocando envíos duplicados y errores

# ----------------------------------------------------------------------------
# Utilidades: verificar (P3, I1) y saltar-historico
# ----------------------------------------------------------------------------
def verificar(desde_id, entry_base):
    with closing(sqlite3.connect(DB_PATH, timeout=10)) as c:
        ic = c.execute("PRAGMA integrity_check").fetchone()[0] 
        total = c.execute("SELECT COUNT(*) FROM lecturas").fetchone()[0]
        try:
            last, enviadas, lotes = c.execute(
                "SELECT last_synced_id, entradas_enviadas, lotes_ok FROM sync_nube WHERE id=1").fetchone()
        except (sqlite3.OperationalError, TypeError):
            last, enviadas, lotes = 0, 0, 0
        pend = c.execute("SELECT COUNT(*) FROM lecturas WHERE id > ?", (last,)).fetchone()[0]
        esperadas = c.execute(
            "SELECT COUNT(*) FROM (SELECT ts_origen/1000 AS seg FROM lecturas "
            "WHERE id > ? AND id <= ? AND ok=1 GROUP BY seg)", (desde_id, last)).fetchone()[0] #cuenta cuantas entradas unicas por segundo desde_id, last_synced_id

    print("PRAGMA integrity_check ........ %s" % ic)
    print("Filas en SQLite ............... %d" % total)
    print("last_synced_id ................ %d" % last)
    print("Pendientes de publicar ........ %d" % pend)
    print("Entradas enviadas (acumulado) . %d en %d lotes" % (enviadas, lotes))
    print("Entradas esperadas en la nube . %d  (ids en (%d, %d])" % (esperadas, desde_id, last))

    url = "https://api.thingspeak.com/channels/%s.json" % CANAL
    if READ_KEY:
        url += "?" + urllib.parse.urlencode({"api_key": READ_KEY})
    try:
        with urllib.request.urlopen(url, timeout=10) as r:
            ultimo = json.load(r).get("last_entry_id") or 0
        print("last_entry_id en ThingSpeak ... %d" % ultimo) #consulta la API pública del canal de ThingSpeak para leer last_entry y compara valores
        en_nube = ultimo - entry_base
        print("Entradas nuevas en ThingSpeak . %d (last_entry_id - %d)" % (en_nube, entry_base))
        print("RESULTADO: %s" % ("COINCIDEN" if en_nube == esperadas and pend == 0
                                 else "NO COINCIDEN (revisa pendientes o la base de la comparacion)"))
    except Exception as exc:
        print("No pude leer el canal (%s). Si es privado define THINGSPEAK_READ_KEY." % exc)
    print("\nPara una prueba nueva anota: --desde-id %d  --entry-base <last_entry_id actual>" % last)


def saltar_historico():  #funcion si se quiere saltar los datos guardados
    with closing(db_escritura()) as db:
        db.executescript(SYNC_SQL)
        mx = db.execute("SELECT COALESCE(MAX(id), 0) FROM lecturas").fetchone()[0]
        with db:
            db.execute("UPDATE sync_nube SET last_synced_id=? WHERE id=1", (mx,))
    print("Cursor movido al id %d: lo anterior no se publicara." % mx)


# ----------------------------------------------------------------------------
# Instalacion como servicio de systemd
#Gestor de servicio y arranque de linux
#todo corre inmediatamente cuando After=network-online.target
#Restart=on-failure significa que falla y espera a 3
# ----------------------------------------------------------------------------


def sh(*cmd):
    print("$", " ".join(cmd))
    subprocess.run(cmd, check=True)


def instalar():
    if os.geteuid() != 0: #crear servicios del sistema en el system, se debe de colocar sudo
        sys.exit("Ejecuta con sudo: sudo /ruta/del/venv/bin/python3 web_nube.py instalar")
    try:
        import flask  # noqa: F401 # importa libreria 
    except ImportError:
        sys.exit("Este Python (%s) no tiene Flask. Usa el python3 del venv donde lo instalaste." % sys.executable) #verficia que se ejcuta el instalador de flask
    if subprocess.run(["id", "tostador"], capture_output=True).returncode != 0:#valida el usuario 
        sys.exit("No existe el usuario 'tostador': corre primero 'gateway.py instalar'.")

    os.makedirs(INSTALL_DIR, exist_ok=True)
    os.makedirs("/etc/tostador", exist_ok=True)
    destino = os.path.join(INSTALL_DIR, "web_nube.py")
    if os.path.abspath(__file__) != destino:
        shutil.copy2(os.path.abspath(__file__), destino)
    os.chmod(destino, 0o755)

    clave = getpass.getpass("Write API Key de ThingSpeak (Enter para omitir la nube): ").strip() #guarda la clave de thhingspeak
    with open(ENV_FILE, "w", encoding="utf-8") as f:
        f.write("DB_PATH=%s\nTHINGSPEAK_API_KEY=%s\nTHINGSPEAK_CHANNEL=%s\nWEB_PORT=%d\n"
                % (DB_PATH, clave, CANAL, PUERTO))
    os.chmod(ENV_FILE, 0o640)
    shutil.chown(ENV_FILE, "root", "tostador")

    with open(UNIT_FILE, "w", encoding="utf-8") as f:
        f.write(UNIT.replace("__PY__", sys.executable))
    sh("systemctl", "daemon-reload")
    sh("systemctl", "enable", "--now", "tostador-web.service")
    sh("systemctl", "restart", "tostador-web.service")
    ip = subprocess.run(["hostname", "-I"], capture_output=True, text=True).stdout.split()
    print("\nListo. Abre: http://%s:%d   (logs: journalctl -u tostador-web -f)"
          % (ip[0] if ip else "<IP-de-la-RPi>", PUERTO))


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("instalar")
    sub.add_parser("servicio")
    sub.add_parser("saltar-historico")
    v = sub.add_parser("verificar")
    v.add_argument("--desde-id", type=int, default=0)
    v.add_argument("--entry-base", type=int, default=0)
    a = p.parse_args()
    if a.cmd == "instalar":
        instalar()
    elif a.cmd == "servicio":
        servicio()
    elif a.cmd == "verificar":
        verificar(a.desde_id, a.entry_base)
    else:
        saltar_historico()


if __name__ == "__main__":
    main()
