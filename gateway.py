#!/usr/bin/env python3
"""

  sudo -u tostador python3 /opt/tostador-gateway/gateway.py <consulta>
    consultas: ultimo | nodos | conteo | huecos | desfase | maximo | rango | horas | exportar
"""
import argparse
import csv
import getpass
import glob
import gzip
import json
import logging
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone

# ----------------------------------------------------------------------------
# Configuracion (se puede sobreescribir con variables de entorno)
# ----------------------------------------------------------------------------
MQTT_HOST = os.environ.get("MQTT_HOST", "127.0.0.1")
MQTT_PORT = int(os.environ.get("MQTT_PORT", "1883"))
MQTT_USER = os.environ.get("MQTT_USER")
MQTT_PASS = os.environ.get("MQTT_PASS")
DB_PATH = os.environ.get("DB_PATH", "/var/lib/tostador/tostador.db")
CSV_VIVO = os.environ.get("CSV_VIVO", "/var/lib/tostador/tostador_vivo.csv")
BACKUP_DIR = os.environ.get("BACKUP_DIR", "/var/lib/tostador/backups")
RET_DIAS_DB = int(os.environ.get("RET_DIAS_DB", "180"))      # lecturas mas viejas se borran
RET_BACKUPS = int(os.environ.get("RET_BACKUPS", "14"))       # respaldos que se conservan

CLIENT_ID = "gateway-tostador"
TOPICS = [("tostador/+/datos/#", 1), ("tostador/+/status", 1)]
SENSORES = {"CAFE", "TAMBOR"}
DEV_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
TS_MIN, TS_MAX = 1577836800000, 4102444800000                # 2020..2100 en ms

INSTALL_DIR = "/opt/tostador-gateway"
PASSWD = "/etc/mosquitto/passwd"

# ----------------------------------------------------------------------------
# Esquema SQLite (E3). La tabla sync_nube la crea web_nube.py.
# ----------------------------------------------------------------------------
SCHEMA = """
PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS lecturas (
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id    TEXT    NOT NULL,
    seq          INTEGER NOT NULL CHECK (seq >= 0),
    sensor       TEXT    NOT NULL CHECK (sensor IN ('CAFE','TAMBOR')),
    temp_c       REAL    NOT NULL CHECK (temp_c BETWEEN -50 AND 1400),
    ok           INTEGER NOT NULL CHECK (ok IN (0,1)),
    tueste       TEXT    NOT NULL,
    alerta       TEXT    NOT NULL,
    t_tueste_s   INTEGER NOT NULL CHECK (t_tueste_s >= 0),
    ts_origen    INTEGER NOT NULL,      -- epoch UTC ms, RTC del ESP32
    ts_recepcion INTEGER NOT NULL,      -- epoch UTC ms, reloj de la RPi
    UNIQUE (device_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_lecturas_dev_ts ON lecturas (device_id, ts_origen);

CREATE TABLE IF NOT EXISTS nodos (
    device_id TEXT PRIMARY KEY,
    estado    TEXT    NOT NULL CHECK (estado IN ('online','offline')),
    last_seen INTEGER NOT NULL          -- epoch UTC ms
);

CREATE TABLE IF NOT EXISTS rechazadas (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    ts      INTEGER NOT NULL,
    topic   TEXT,
    motivo  TEXT,
    payload TEXT
);
"""

# ----------------------------------------------------------------------------
# Archivos de sistema que genera "instalar" (E1, E2, E5)
# ----------------------------------------------------------------------------
MOSQUITTO_CONF = """\
pid_file /run/mosquitto/mosquitto.pid
persistence true
persistence_location /var/lib/mosquitto/
autosave_interval 60
persistent_client_expiration 7d
max_queued_messages 10000

log_dest file /var/log/mosquitto/mosquitto.log
log_type error
log_type warning
log_type notice
connection_messages true

listener 1883 0.0.0.0
allow_anonymous false
password_file /etc/mosquitto/passwd
acl_file /etc/mosquitto/acl
"""

MOSQUITTO_ACL = """\
# El ESP32 solo publica sus datos y su estado (el LWT tambien pasa por esta regla)
user esp32
topic write tostador/+/datos/#
topic write tostador/+/status

# El gateway solo lee
user gateway
topic read tostador/+/datos/#
topic read tostador/+/status
"""

UNIT_GATEWAY = """\
[Unit]
Description=Gateway MQTT -> SQLite del tostador
After=mosquitto.service network-online.target
Wants=mosquitto.service network-online.target

[Service]
User=tostador
Group=tostador
EnvironmentFile=/etc/tostador/gateway.env
ExecStart=__PY__ /opt/tostador-gateway/gateway.py servicio
StateDirectory=tostador
Restart=on-failure
RestartSec=3

[Install]
WantedBy=multi-user.target
"""

UNIT_BACKUP = """\
[Unit]
Description=Respaldo y retencion de la base del tostador

[Service]
Type=oneshot
User=tostador
Group=tostador
EnvironmentFile=/etc/tostador/gateway.env
ExecStart=__PY__ /opt/tostador-gateway/gateway.py respaldo
StateDirectory=tostador
"""

TIMER_BACKUP = """\
[Unit]
Description=Respaldo diario de la base del tostador

[Timer]
OnCalendar=*-*-* 03:30:00
Persistent=true

[Install]
WantedBy=timers.target
"""


# ----------------------------------------------------------------------------
# Base de datos
# ----------------------------------------------------------------------------
def abrir_db():
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    db = sqlite3.connect(DB_PATH, timeout=10)
    db.execute("PRAGMA synchronous=FULL")     # durable ante un corte de energia (P3)
    db.executescript(SCHEMA)
    return db


# ----------------------------------------------------------------------------
# SERVICIO: suscriptor MQTT -> SQLite (E2, E3)
# ----------------------------------------------------------------------------
log = logging.getLogger("gateway")
DB = None
CLIENT = None

SQL_INS = ("INSERT OR IGNORE INTO lecturas (device_id, seq, sensor, temp_c, ok, tueste, alerta, "
           "t_tueste_s, ts_origen, ts_recepcion) VALUES (?,?,?,?,?,?,?,?,?,?)")
SQL_NODO = ("INSERT INTO nodos (device_id, estado, last_seen) VALUES (?,?,?) "
            "ON CONFLICT(device_id) DO UPDATE SET estado=excluded.estado, last_seen=excluded.last_seen")


def _int(v):
    return isinstance(v, int) and not isinstance(v, bool)


def _num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def validar(topic, raw):
    """Valida el payload v1. Lanza ValueError si no cumple el esquema."""
    d = json.loads(raw)
    if not isinstance(d, dict):
        raise ValueError("el payload no es un objeto JSON")
    if d.get("v") != 1:
        raise ValueError("version de esquema no soportada")
    dev = d.get("device_id")
    if not isinstance(dev, str) or not DEV_RE.match(dev):
        raise ValueError("device_id invalido")
    partes = topic.split("/")
    if len(partes) != 4 or partes[1] != dev:
        raise ValueError("device_id distinto al del topic")
    sensor = d.get("sensor")
    if sensor not in SENSORES or partes[3] != sensor.lower():
        raise ValueError("sensor invalido o distinto al del topic")
    seq = d.get("seq")
    if not _int(seq) or not 0 <= seq < 2 ** 32:
        raise ValueError("seq invalido")
    ts = d.get("ts_ms")
    if not _int(ts) or not TS_MIN <= ts <= TS_MAX:
        raise ValueError("ts_ms fuera de rango")
    temp = d.get("temp_c")
    if not _num(temp) or not -50 <= temp <= 1400:
        raise ValueError("temp_c invalido")
    ok = d.get("ok")
    if ok not in (0, 1):
        raise ValueError("ok invalido")
    tueste, alerta = d.get("tueste"), d.get("alerta")
    if not isinstance(tueste, str) or not isinstance(alerta, str) or len(tueste) > 16 or len(alerta) > 16:
        raise ValueError("tueste/alerta invalidos")
    tts = d.get("t_tueste_s")
    if not _int(tts) or tts < 0:
        raise ValueError("t_tueste_s invalido")
    return (dev, seq, sensor, float(temp), int(ok), tueste, alerta, tts, ts)


def rechazar(msg, motivo, t_rx):
    log.warning("Trama rechazada en %s: %s", msg.topic, motivo)
    txt = msg.payload[:200].decode("utf-8", errors="replace")
    with DB:
        DB.execute("INSERT INTO rechazadas (ts, topic, motivo, payload) VALUES (?,?,?,?)",
                   (t_rx, msg.topic, motivo, txt))


def escribir_csv_vivo(fila):
    """Copia en CSV de cada dato nuevo. Un fallo aqui no afecta a la base."""
    try:
        nuevo = not os.path.exists(CSV_VIVO)
        with open(CSV_VIVO, "a", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            if nuevo:
                w.writerow(["ts_utc", "device_id", "seq", "sensor", "temp_c", "ok", "tueste", "alerta", "t_tueste_s"])
            ts_utc = datetime.fromtimestamp(fila[8] / 1000.0, tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            w.writerow([ts_utc, fila[0], fila[1], fila[2], fila[3], fila[4], fila[5], fila[6], fila[7]])
    except OSError as exc:
        log.warning("No se pudo escribir el CSV en vivo: %s", exc)


def guardar(fila, t_rx):
    # paho envia el PUBACK DESPUES de que on_message retorna: el dato ya esta en SQLite
    # (con synchronous=FULL) antes de que el nodo lo marque como enviado.
    with DB:                                  # una transaccion por mensaje
        cur = DB.execute(SQL_INS, fila + (t_rx,))
        DB.execute(SQL_NODO, (fila[0], "online", t_rx))
    if cur.rowcount == 0:
        log.info("Duplicado ignorado: %s seq=%d", fila[0], fila[1])
    else:
        escribir_csv_vivo(fila)


def procesar_status(msg, t_rx):
    partes = msg.topic.split("/")
    estado = msg.payload.decode("utf-8", errors="replace").strip().lower()
    if len(partes) != 3 or not DEV_RE.match(partes[1]) or estado not in ("online", "offline"):
        rechazar(msg, "status invalido", t_rx)
        return
    with DB:
        DB.execute(SQL_NODO, (partes[1], estado, t_rx))
    log.info("Nodo %s -> %s", partes[1], estado)


def on_message(client, userdata, msg):
    t_rx = int(time.time() * 1000)
    try:
        if msg.topic.endswith("/status"):
            procesar_status(msg, t_rx)
            return
        try:
            fila = validar(msg.topic, msg.payload)
        except ValueError as e:               # incluye JSONDecodeError y UnicodeDecodeError
            rechazar(msg, str(e), t_rx)
            return
        guardar(fila, t_rx)
    except Exception:                         # nunca tumbar el servicio por una trama
        log.exception("Error procesando %s", msg.topic)


def on_connect(client, userdata, flags, rc, *extra):
    fallo = rc.is_failure if hasattr(rc, "is_failure") else rc != 0
    if fallo:
        log.error("Conexion rechazada: %s", rc)
        return
    log.info("Conectado al broker, suscribiendo")
    client.subscribe(TOPICS)


def on_disconnect(client, userdata, *args):
    log.warning("Desconectado del broker; paho reintenta con backoff")


def crear_cliente(mqtt):
    if hasattr(mqtt, "CallbackAPIVersion"):                # paho-mqtt 2.x
        c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=CLIENT_ID,
                        protocol=mqtt.MQTTv311, clean_session=False)
    else:                                                  # paho-mqtt 1.x
        c = mqtt.Client(client_id=CLIENT_ID, protocol=mqtt.MQTTv311, clean_session=False)
    if MQTT_USER:
        c.username_pw_set(MQTT_USER, MQTT_PASS)
    c.reconnect_delay_set(min_delay=1, max_delay=30)
    c.on_connect, c.on_disconnect, c.on_message = on_connect, on_disconnect, on_message
    return c


def servicio():
    global DB, CLIENT
    import paho.mqtt.client as mqtt
    logging.basicConfig(level=logging.INFO, stream=sys.stdout,
                        format="%(asctime)s %(levelname)s %(message)s")   # journald lo captura
    DB = abrir_db()
    CLIENT = crear_cliente(mqtt)

    def terminar(*_):
        log.info("Senal de cierre recibida")
        CLIENT.disconnect()

    signal.signal(signal.SIGTERM, terminar)
    signal.signal(signal.SIGINT, terminar)
    CLIENT.connect_async(MQTT_HOST, MQTT_PORT, keepalive=30)
    CLIENT.loop_forever(retry_first_connection=True)


# ----------------------------------------------------------------------------
# RESPALDO + RETENCION (E5)
# ----------------------------------------------------------------------------
def respaldo():
    os.makedirs(BACKUP_DIR, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    destino = os.path.join(BACKUP_DIR, f"tostador-{stamp}.db")

    src, dst = sqlite3.connect(DB_PATH), sqlite3.connect(destino)
    src.backup(dst)                                         # copia consistente con la base en uso
    dst.close()
    src.close()
    with open(destino, "rb") as f_in, gzip.open(destino + ".gz", "wb") as f_out:
        shutil.copyfileobj(f_in, f_out)
    os.remove(destino)

    for viejo in sorted(glob.glob(os.path.join(BACKUP_DIR, "tostador-*.db.gz")), reverse=True)[RET_BACKUPS:]:
        os.remove(viejo)

    corte = int((time.time() - RET_DIAS_DB * 86400) * 1000)
    db = abrir_db()
    with db:
        db.execute("DELETE FROM lecturas WHERE ts_origen < ?", (corte,))
        db.execute("DELETE FROM rechazadas WHERE ts < ?", (corte,))
    db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    db.close()
    print("Respaldo", stamp, "listo")


# ----------------------------------------------------------------------------
# CONSULTAS (E4, F1)
# ----------------------------------------------------------------------------
UTC = "datetime(ts_origen/1000,'unixepoch')"


def a_ms(txt):
    """'YYYY-MM-DD HH:MM' (UTC) -> epoch ms"""
    dt = datetime.strptime(txt, "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


def imprimir(cur):
    cols = [d[0] for d in cur.description]
    filas = cur.fetchall()
    anchos = [max([len(c)] + [len(str(f[i])) for f in filas]) for i, c in enumerate(cols)]
    print("  ".join(c.ljust(w) for c, w in zip(cols, anchos)))
    print("  ".join("-" * w for w in anchos))
    for f in filas:
        print("  ".join(str(v).ljust(w) for v, w in zip(f, anchos)))
    print(f"({len(filas)} filas)")


def consultar(a):
    db = sqlite3.connect(DB_PATH)
    if a.cmd == "ultimo":       # ultimo valor por nodo y sensor
        imprimir(db.execute(
            f"SELECT device_id, sensor, temp_c, ok, alerta, {UTC} AS ts_utc, seq FROM lecturas l "
            "WHERE seq = (SELECT MAX(seq) FROM lecturas WHERE device_id=l.device_id AND sensor=l.sensor) "
            "ORDER BY device_id, sensor"))
    elif a.cmd == "nodos":      # estado via LWT + last_seen
        imprimir(db.execute(
            "SELECT device_id, estado, datetime(last_seen/1000,'unixepoch') AS last_seen_utc, "
            "ROUND((strftime('%s','now')*1000 - last_seen)/1000.0) AS hace_s FROM nodos"))
    elif a.cmd == "conteo":     # comparar contra la SD
        imprimir(db.execute(
            "SELECT device_id, COUNT(*) AS filas, MIN(seq) AS seq_min, MAX(seq) AS seq_max, "
            "MAX(seq)-MIN(seq)+1 AS esperadas FROM lecturas GROUP BY device_id"))
    elif a.cmd == "huecos":     # seq faltantes (debe salir vacio)
        imprimir(db.execute(
            "SELECT device_id, seq+1 AS falta_desde, nxt-1 AS falta_hasta FROM ("
            " SELECT device_id, seq, LEAD(seq) OVER (PARTITION BY device_id ORDER BY seq) AS nxt FROM lecturas)"
            " WHERE nxt - seq > 1"))
    elif a.cmd == "desfase":    # R2 / F1: ESP32 -> RPi en operacion normal (excluye reenvios)
        imprimir(db.execute(
            "SELECT device_id, COUNT(*) AS n, ROUND(AVG(ts_recepcion-ts_origen),1) AS desfase_prom_ms, "
            "MIN(ts_recepcion-ts_origen) AS min_ms, MAX(ts_recepcion-ts_origen) AS max_ms FROM lecturas "
            "WHERE ts_recepcion-ts_origen BETWEEN -60000 AND 30000 GROUP BY device_id"))
    elif a.cmd == "maximo":     # ej. maximo de la ultima hora
        desde = int(time.time() * 1000) - a.minutos * 60000
        imprimir(db.execute(
            f"SELECT sensor, MAX(temp_c) AS maximo, {UTC} AS cuando FROM lecturas "
            "WHERE ok=1 AND ts_origen >= ? GROUP BY sensor", (desde,)))
    else:                       # rango | horas | exportar
        hasta = a_ms(a.hasta) if a.hasta else int(time.time() * 1000)
        desde = a_ms(a.desde) if a.desde else hasta - 24 * 3600 * 1000
        if a.cmd == "horas":
            imprimir(db.execute(
                "SELECT strftime('%Y-%m-%d %H:00', ts_origen/1000,'unixepoch') AS hora_utc, sensor, COUNT(*) AS n, "
                "ROUND(AVG(temp_c),2) AS prom, MIN(temp_c) AS min, MAX(temp_c) AS max FROM lecturas "
                "WHERE ok=1 AND ts_origen BETWEEN ? AND ? AND (? IS NULL OR sensor=?) "
                "GROUP BY hora_utc, sensor ORDER BY hora_utc, sensor", (desde, hasta, a.sensor, a.sensor)))
        else:
            cur = db.execute(
                f"SELECT {UTC} AS ts_utc, device_id, sensor, temp_c, ok, alerta, seq FROM lecturas "
                "WHERE ts_origen BETWEEN ? AND ? AND (? IS NULL OR sensor=?) ORDER BY ts_origen",
                (desde, hasta, a.sensor, a.sensor))
            if a.cmd == "rango":
                imprimir(cur)
            else:
                with open(a.salida, "w", newline="", encoding="utf-8") as f:
                    w = csv.writer(f)
                    w.writerow([x[0] for x in cur.description])
                    w.writerows(cur)
                print("Exportado a", a.salida)


# ----------------------------------------------------------------------------
# INSTALACION (E1, E2, E5): genera mosquitto.conf, acl, claves, servicios y timer
# ----------------------------------------------------------------------------
def sh(*cmd, mostrar=True):
    if mostrar:
        print("$", " ".join(cmd))
    subprocess.run(cmd, check=True)


def escribir(ruta, contenido, modo=0o644, dueno=None, grupo=None):
    with open(ruta, "w", encoding="utf-8") as f:
        f.write(contenido)
    os.chmod(ruta, modo)
    if dueno:
        shutil.chown(ruta, dueno, grupo or dueno)


def instalar():
    if os.geteuid() != 0:
        sys.exit("Ejecuta con sudo: sudo /ruta/del/venv/bin/python3 gateway.py instalar")
    try:
        import paho.mqtt.client  # noqa: F401
    except ImportError:
        sys.exit("Este Python (%s) no tiene paho-mqtt. Usa el python3 del venv donde lo instalaste." % sys.executable)

    sh("apt-get", "update")
    sh("apt-get", "install", "-y", "mosquitto", "mosquitto-clients")
    sh("timedatectl", "set-ntp", "true")                    # NTP activo en la RPi

    if subprocess.run(["id", "tostador"], capture_output=True).returncode != 0:
        sh("useradd", "-r", "-s", "/usr/sbin/nologin", "tostador")

    os.makedirs(INSTALL_DIR, exist_ok=True)
    os.makedirs("/etc/tostador", exist_ok=True)
    destino = os.path.join(INSTALL_DIR, "gateway.py")
    if os.path.abspath(__file__) != destino:
        shutil.copy2(os.path.abspath(__file__), destino)
    os.chmod(destino, 0o755)

    # Broker
    escribir("/etc/mosquitto/mosquitto.conf", MOSQUITTO_CONF)
    escribir("/etc/mosquitto/acl", MOSQUITTO_ACL, 0o640, "mosquitto")
    p_esp = getpass.getpass("Clave MQTT para 'esp32' (la misma de menuconfig): ")
    p_gw = getpass.getpass("Clave MQTT para 'gateway': ")
    sh("mosquitto_passwd", "-b", "-c", PASSWD, "esp32", p_esp, mostrar=False)
    sh("mosquitto_passwd", "-b", PASSWD, "gateway", p_gw, mostrar=False)
    shutil.chown(PASSWD, "mosquitto", "mosquitto")
    os.chmod(PASSWD, 0o640)

    # Credenciales del servicio
    escribir("/etc/tostador/gateway.env",
             f"MQTT_HOST=127.0.0.1\nMQTT_USER=gateway\nMQTT_PASS={p_gw}\nDB_PATH={DB_PATH}\n",
             0o640, "root", "tostador")

    # systemd (usa el mismo Python con el que se ejecuto "instalar")
    escribir("/etc/systemd/system/tostador-gateway.service", UNIT_GATEWAY.replace("__PY__", sys.executable))
    escribir("/etc/systemd/system/tostador-backup.service", UNIT_BACKUP.replace("__PY__", sys.executable))
    escribir("/etc/systemd/system/tostador-backup.timer", TIMER_BACKUP)
    sh("systemctl", "daemon-reload")
    sh("systemctl", "enable", "--now", "mosquitto")
    sh("systemctl", "restart", "mosquitto")
    sh("systemctl", "enable", "--now", "tostador-gateway.service", "tostador-backup.timer")

    print("\nListo. Comprobaciones:")
    print("  systemctl status mosquitto tostador-gateway")
    print("  mosquitto_pub -h localhost -t test -m x        # debe rechazar (sin credenciales)")
    print("  sudo -u tostador python3 /opt/tostador-gateway/gateway.py ultimo")


# ----------------------------------------------------------------------------
def main():
    p = argparse.ArgumentParser(description="Gateway del tostador")
    sub = p.add_subparsers(dest="cmd", required=True)
    for nombre in ("instalar", "servicio", "respaldo", "ultimo", "nodos", "conteo", "huecos", "desfase"):
        sub.add_parser(nombre)
    for nombre in ("rango", "horas", "exportar"):
        s = sub.add_parser(nombre)
        s.add_argument("--desde", help="UTC 'YYYY-MM-DD HH:MM' (def: hace 24 h)")
        s.add_argument("--hasta", help="UTC 'YYYY-MM-DD HH:MM' (def: ahora)")
        s.add_argument("--sensor", choices=["CAFE", "TAMBOR"])
        if nombre == "exportar":
            s.add_argument("--salida", default="/tmp/tostador_export.csv")
    m = sub.add_parser("maximo")
    m.add_argument("--minutos", type=int, default=60)
    a = p.parse_args()

    if a.cmd == "instalar":
        instalar()
    elif a.cmd == "servicio":
        servicio()
    elif a.cmd == "respaldo":
        respaldo()
    else:
        consultar(a)


if __name__ == "__main__":
    main()
