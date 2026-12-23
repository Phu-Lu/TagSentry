"""TagSentry: RFID gate control demo server.

Receives Zebra IoT Connector events by HTTP POST on /rfid and, optionally, from an MQTT broker. Stores reads through db.ingest_tag(),
pushes live updates over Socket.IO, and exposes a REST API for the web UI.
"""
import base64
import csv
import io
import argparse
import json
import math
import os
import re
import socket
import sys
import sqlite3
import threading
import time
import webbrowser
from collections import deque
from datetime import datetime
from functools import wraps
from urllib.parse import urlsplit

import requests
import urllib3
from flask import Flask, Response, jsonify, request, send_file
from flask_cors import CORS
from flask_socketio import SocketIO

import broker
import db
import mqtt_source
import reader_setup

urllib3.disable_warnings()

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
SILENT_THRESHOLD = 30  # seconds without any reader data before "silent" alert

app = Flask(__name__)
app.config["SECRET_KEY"] = "zebra-rfid-demo"
CORS(app)
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading")

state = {
    "last_rfid_time": None,
    "reader_ip": None,
    "reader_password": None,
    "token": None,
    "login_path": None,
    "ports": None,               # (ip, time, antenna ports) from the last /cloud/status
    "commands": 0,               # starts and stops so far
    "connecting": None,          # (ip, since) while a reader connects again after new settings
    "ble_on": False,             # Bluetooth scanning was started from here
    "reader_status": {},
    "version": None,             # (ip, model, serial number, firmware) of the reader
    "health": {},                # temperature, CPU, power and so on, from the latest heartbeat or status
    "last_heartbeat": None,
    "timings": deque(maxlen=60), # how long the reader took for each request
    "posts": deque(maxlen=20),   # summaries of the latest POSTs and MQTT batches, for diagnosis
}
# Raw read counters for the Gate Portal "tags in range" view. Not stored: every report counts,
# even the ones the event log skips as duplicates.
live_lock = threading.Lock()   # HTTP requests and the MQTT thread update the counters at the same time
live = {"since": datetime.now().isoformat(timespec="seconds"), "tags": {}, "ble": {}}
BLE_MAX = 500   # phones change their address all the time, so forget the oldest devices


def live_reset():
    with live_lock:
        live["since"] = datetime.now().isoformat(timespec="seconds")
        live["tags"] = {}
        live["ble"] = {}


def live_note(tag):
    try:
        rssi = float(tag["rssi"])
    except (TypeError, ValueError):
        rssi = 0.0
    if rssi < float(db.get_setting("min_rssi", "-100")):
        return
    epc = db.norm_epc(tag["epc"])
    now = datetime.now().isoformat(timespec="seconds")
    with live_lock:
        t = live["tags"].setdefault(epc, {"epc": epc, "reads": 0, "first_ts": now})
        t.update(rssi=rssi, antenna=tag["antenna"], direction=tag["direction"], last_ts=now)
        t["reads"] += 1


def parse_ble(event):
    """One Bluetooth advertisement (FXR60, FXR90) as {address, name, kind, detail, rssi}, or None."""
    data = event.get("data") if isinstance(event, dict) and event.get("type") == "BLE_DATA" else None
    if not isinstance(data, dict) or not isinstance(data.get("Address"), str) or not data["Address"]:
        return None
    address, alias = data["Address"].upper(), str(data.get("Alias") or "")
    kind = str(data.get("beaconType") or "")
    beacon = next((data[k] for k in ("iBeacon", "altBeacon", "eddystone") if isinstance(data.get(k), dict)), {})
    keys = ("uuid", "beaconId", "major", "minor", "url", "namespace", "instance", "ephemeralId")
    rssi = data.get("RSSI")
    return {"address": address, "beacon": kind not in ("", "GENERIC_BLE"), "name": "" if alias.upper().replace("-", ":") == address else alias[:80],
            "kind": {"GENERIC_BLE": "Device", "IBEACON": "iBeacon", "ALTBEACON": "AltBeacon"}.get(
                kind, kind.replace("_", " ").capitalize() or "Device"),
            "detail": ", ".join(f"{k} {beacon[k]}" for k in keys if beacon.get(k) not in (None, ""))[:200],
            "rssi": rssi if isinstance(rssi, (int, float)) and math.isfinite(rssi) else None}


def live_note_ble(device):
    now = datetime.now().isoformat(timespec="seconds")
    with live_lock:
        seen = live["ble"]
        live["ble_count"] = live.get("ble_count", 0) + 1
        old = seen.pop(device["address"], {"reads": 0, "n": live["ble_count"]})       # put back at the end: oldest first
        seen[device["address"]] = {**device, "reads": old["reads"] + 1, "n": old["n"], "last_ts": now}
        if len(seen) > BLE_MAX:
            del seen[next(iter(seen))]


def live_snapshot():
    names = db.asset_names()
    with live_lock:
        since, seen = live["since"], [dict(t) for t in live["tags"].values()]
        ble = [dict(d) for d in live["ble"].values()]
    order = {t["epc"]: i for i, t in enumerate(seen)}
    tags = sorted(seen, key=lambda t: t["last_ts"], reverse=True)[:200]
    tags.sort(key=lambda t: -order[t["epc"]])       # newest tag on top, and rows do not jump on every read
    ble.reverse()                                  # latest first, and phones must not push the beacons out
    newest = lambda d: -d["n"]  # noqa: E731
    beacons, phones = [d for d in ble if d["beacon"]], [d for d in ble if not d["beacon"]]
    out = [{**t, "name": names[t["epc"]][0] if t["epc"] in names else "",
            "category": names[t["epc"]][1] if t["epc"] in names else "", "registered": t["epc"] in names} for t in tags]
    return {"since": since, "now": datetime.now().isoformat(timespec="seconds"), "total_reads": sum(t["reads"] for t in seen),
            "unique": len(seen), "unregistered": sum(1 for t in out if not t["registered"]), "tags": out,
            "ble": {"unique": len(ble), "devices": sorted(beacons[:100], key=newest) + sorted(phones[:100], key=newest)}}


def log(msg):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}")


# ------------------------------------------------------------ payload parsing
def first_value(*values):
    for v in values:
        if v not in (None, ""):
            return v
    return None


def normalize_direction(value):
    text = str(value).strip() if value is not None else ""
    lowered = text.lower()
    if lowered in ("in", "enter", "entry", "inbound"):
        return "In"
    if lowered in ("out", "exit", "outbound"):
        return "Out"
    return text


def is_gpi_event(event):
    if not isinstance(event, dict):
        return False
    etype = str(first_value(event.get("type"), event.get("event_type"), "")).lower()
    if etype == "gpi":
        return True
    data = event.get("data") if isinstance(event.get("data"), dict) else {}
    return (first_value(data.get("pin"), event.get("pin")) is not None
            and first_value(data.get("state"), event.get("state")) is not None
            and etype in ("", "gpi_event"))


def normalize_gpi_event(event):
    data = event.get("data") if isinstance(event.get("data"), dict) else {}
    pin = first_value(data.get("pin"), event.get("pin"))
    try:
        pin = int(pin)
    except (TypeError, ValueError):
        pass
    return {
        "pin": pin,
        "state": str(first_value(data.get("state"), event.get("state")) or "").upper(),
        "timestamp": first_value(event.get("timestamp"), datetime.now().strftime("%H:%M:%S")),
        "component": event.get("component", "RG"),
    }


def parse_tag(event):
    """Extract (epc, rssi, antenna, direction) from one ZIOT tag event, or None."""
    if not isinstance(event, dict):
        return None
    data = event.get("data")
    tag = data if isinstance(data, dict) else event
    epc = first_value(tag.get("idHex"), tag.get("epc"), tag.get("EPC"), tag.get("tagID"))
    if epc is None:
        return None
    antenna = first_value(tag.get("antenna"), tag.get("antennaPort"), 1)
    try:
        antenna = int(antenna)
    except (TypeError, ValueError):
        antenna = 1
    return {
        "epc": epc,
        "rssi": first_value(tag.get("peakRssi"), tag.get("rssi"), 0),
        "antenna": antenna,
        "direction": normalize_direction(first_value(
            tag.get("direction"), tag.get("Direction"), tag.get("DIRECTION"),
            event.get("direction"), event.get("Direction"), event.get("DIRECTION"))),
    }


# ------------------------------------------------------- reader events
def zebra_heartbeat_info(event):
    """reader_info from a Zebra IoT Connector heartbeat ("type": "heartbeat", uptime like "0D20H32M6S")."""
    system = (event.get("data") or {}).get("system") or {}
    parts = re.fullmatch(r"(\d+)D(\d+)H(\d+)M(\d+)S", str(system.get("uptime") or ""))
    d, h, m, sec = map(int, parts.groups()) if parts else (0, 0, 0, 0)
    return {"model": "", "firmware": "", "uptime": ((d * 24 + h) * 60 + m) * 60 + sec}


def reader_health(system, gateway=None):
    """The part of a heartbeat or of /cloud/status that the Reader page shows. Leaves out what the reader does not say."""
    part = lambda d, key: d.get(key) if isinstance(d, dict) and isinstance(d.get(key), dict) else {}  # noqa: E731
    number = lambda v: v if isinstance(v, (int, float)) and not isinstance(v, bool) else None  # noqa: E731
    text = lambda v: str(v)[:80] if isinstance(v, (str, int, float)) and v != "" else None  # noqa: E731
    cpu, ram, temperature = part(system, "cpu"), part(system, "ram"), system.get("temperature")
    heat = temperature if isinstance(temperature, dict) else {"ambient": temperature}
    load = [number(cpu.get(k)) for k in ("system", "user")]
    used, total = number(ram.get("used")), number(ram.get("total"))
    pins = lambda key: {text(k): text(v) for k, v in list(part(system, key).items())[:8]} or None  # noqa: E731
    found = {"host": text(system.get("hostName")), "mac": text(system.get("macAddress")), "uptime": text(system.get("uptime")),
             "cpu": sum(load) if None not in load else None, "ram": round(100 * used / total) if used is not None and total else None,
             "ambient": number(heat.get("ambient")), "pa": number(heat.get("pa")),
             "power": text(system.get("powerNegotiation")), "gpi": pins("GPI"), "gpo": pins("GPO"),
             "errors": number((gateway or {}).get("numErrors")), "warnings": number((gateway or {}).get("numWarnings"))}
    return {k: v for k, v in found.items() if v is not None}


def note_health(system, gateway=None):
    if isinstance(system, dict):
        state["health"] = {**state["health"], **reader_health(system, gateway if isinstance(gateway, dict) else None)}


def reader_info():
    """Who the reader is and how it is doing, for the Reader page."""
    at = state["last_heartbeat"]
    return {**(state["version"][1] if state["version"] else {}), **state["health"],
            "heartbeat_ago": int(time.time() - at) if at else None}


def handle_events(events, source, keep_samples=True):
    """Process reader events (tags, GPI, heartbeats) the same way whether they came by HTTP or MQTT.

    Safe to call from several threads: db.py serializes access and opens a connection per call, the live
    counters have their own lock, and Socket.IO runs in threading mode.
    keep_samples=False leaves unrecognized payloads out of the log, since they can hold reader details.
    """
    state["last_rfid_time"] = time.time()
    stored, gpi_count, heartbeat = [], 0, False
    counts = {"tags": 0, "ble": 0, "ignored": 0}
    samples = []
    for event in events:
        if isinstance(event, dict) and (event.get("event_type") == "HEARTBEAT" or event.get("type") == "heartbeat"):
            heartbeat = True
            info = event.get("reader_info") or zebra_heartbeat_info(event)
            uptime = int(info.get("uptime", 0))
            state["last_heartbeat"] = time.time()
            if isinstance(event.get("data"), dict):
                note_health(event["data"].get("system"), event["data"].get("reader_gateway"))
            socketio.emit("reader_info", reader_info())
            socketio.emit("reader_heartbeat_event", {
                "model": info.get("model", ""),
                "firmware": info.get("firmware", ""),
                "uptime": uptime,
                "uptime_str": (f"{uptime // 3600}h {(uptime % 3600) // 60}m" if uptime > 3600
                               else f"{uptime // 60}m {uptime % 60}s"),
            })
        elif is_gpi_event(event):
            gpi_count += 1
            gpi = normalize_gpi_event(event)
            socketio.emit("gpi_event", gpi)
            if isinstance(gpi["pin"], int) and gpi["state"] in ("HIGH", "LOW"):     # at once, not with the next heartbeat
                state["health"] = {**state["health"], "gpi": {**state["health"].get("gpi", {}), str(gpi["pin"]): gpi["state"]}}
                socketio.emit("reader_info", reader_info())
            log(f"GPI{gpi['pin']} {gpi['state']}")
        elif ble := parse_ble(event):      # shown live only: not an asset read, so not stored
            counts["ble"] += 1
            live_note_ble(ble)
        else:
            tag = parse_tag(event)
            if tag:
                counts["tags"] += 1
                live_note(tag)
                ev = db.ingest_tag(tag["epc"], tag["antenna"], tag["rssi"], tag["direction"])
                if ev:
                    stored.append(ev)
            else:
                counts["ignored"] += 1
                if keep_samples and len(samples) < 3:
                    samples.append(json.dumps(event, default=str)[:300])
    if counts["tags"] or counts["ble"]:
        socketio.emit("live_update", live_snapshot())
    state["posts"].append({
        "time": datetime.now().strftime("%H:%M:%S"), "source": source, "events": len(events), "tags": counts["tags"],
        "ble": counts["ble"],
        "stored": len(stored), "gpi": gpi_count, "heartbeat": heartbeat,
        "ignored": counts["ignored"], "ignored_samples": samples})
    log(f"{source}: {len(events)} event(s) -> tags={counts['tags']} ble={counts['ble']} stored={len(stored)} "
        f"gpi={gpi_count} heartbeat={heartbeat} ignored={counts['ignored']}")
    for sample in samples:
        log(f"  ignored payload: {sample}")
    if stored:
        socketio.emit("tag_events", {"events": stored})
        for ev in stored:
            log(f"{ev['epc']} | {ev['result']} | {ev.get('direction') or '-'} | {ev.get('location_name') or '-'}")
        push_order_update()
    return {"tags": counts["tags"], "ble": counts["ble"], "stored": len(stored), "gpi": gpi_count, "heartbeat": heartbeat,
            "ignored": counts["ignored"]}


@app.route("/rfid", methods=["POST"])
def receive_rfid():
    state["last_rfid_time"] = time.time()
    try:
        data = request.get_json(force=True)
        r = handle_events(data if isinstance(data, list) else [data], "POST /rfid")
        return jsonify({"status": "ok", "stored": r["stored"], "gpi": r["gpi"], "heartbeat": r["heartbeat"],
                        "ignored": r["ignored"]}), 200
    except Exception as e:
        log(f"/rfid error: {e}")
        socketio.emit("rfid_raw", {"raw": request.get_data(as_text=True)})
        return jsonify({"status": "error", "msg": str(e)}), 400


# ---------------------------------------------------------------- MQTT
mqtt_lock = threading.Lock()
mqtt = None   # the running MqttSource, replaced when the settings change
mqtt_broker = None   # the built-in broker, while it is in use
DEFAULT_TOPIC = "tagsentry/tevents"


def mqtt_settings():
    """Saved settings, password included. Only for the MQTT client; the API uses mqtt_public()."""
    return {
        "enabled": db.get_setting("mqtt_enabled") == "1",
        "builtin": db.get_setting("mqtt_builtin") == "1",
        "host": db.get_setting("mqtt_host", ""),
        "port": int(db.get_setting("mqtt_port", "1883")),
        "topic": db.get_setting("mqtt_topic", ""),
        "username": db.get_setting("mqtt_username", ""),
        "password": db.get_setting("mqtt_password", ""),
        "tls": db.get_setting("mqtt_tls") == "1",
        "events_topic": db.get_setting("mqtt_events_topic", ""),   # heartbeats; found in the reader's settings
    }


def mqtt_client_settings():
    """What the MQTT client connects to: the saved broker, or the built-in one on this PC."""
    s = mqtt_settings()
    if s["builtin"]:
        s.update(host="127.0.0.1", port=broker.PORT, username="", password="", tls=False)
    return s


def mqtt_public():
    s = mqtt_settings()
    s["has_password"] = bool(s.pop("password"))
    return s


def mqtt_event_ok(e):
    """False for an event with values the shared handler cannot store (HTTP answers 400 for those)."""
    try:
        if e.get("event_type") == "HEARTBEAT":
            int(e.get("reader_info", {}).get("uptime", 0))
        elif e.get("type") == "heartbeat":
            zebra_heartbeat_info(e)
        elif not is_gpi_event(e) and (tag := parse_tag(e)):
            return isinstance(tag["epc"], str) and 0 <= tag["antenna"] < 1000 and math.isfinite(float(tag["rssi"]))
        return True
    except (AttributeError, TypeError, ValueError, OverflowError):
        return False


def mqtt_events(events):
    """Skip bad events first, so one of them cannot lose the rest of the batch."""
    good = [e for e in events if mqtt_event_ok(e)]
    if len(good) < len(events):
        log(f"MQTT: ignored {len(events) - len(good)} event(s) with invalid values")
    return handle_events(good, "MQTT", keep_samples=False)


def mqtt_status():
    source, own = mqtt, mqtt_broker
    status = source.status() if source else {"state": "off", "text": "MQTT is off."}
    if own and own.error and status["state"] == "disconnected":
        status["text"] = own.error
    return status


def start_mqtt():
    """Start MQTT, or restart it with the saved settings."""
    global mqtt, mqtt_broker
    with mqtt_lock:
        if mqtt:
            mqtt.stop()
        s = mqtt_client_settings()
        if s["enabled"] and s["builtin"]:
            if not mqtt_broker:
                mqtt_broker = broker.Broker(broker.PORT, log)
                mqtt_broker.start()
        elif mqtt_broker:
            mqtt_broker.stop()
            mqtt_broker = None
        mqtt = mqtt_source.MqttSource(s, mqtt_events,
                                      lambda: socketio.emit("mqtt_status", mqtt_status()), log)
        mqtt.start()
    socketio.emit("mqtt_status", mqtt_status())


def save_mqtt_settings(b):
    old = mqtt_settings()
    new = {k: str(b.get(k, old[k]) or "").strip() for k in ("host", "topic", "username")}
    for k in ("enabled", "builtin", "tls"):
        new[k] = b.get(k, old[k]) is True
    if new["builtin"]:
        new["topic"] = new["topic"] or DEFAULT_TOPIC
    try:
        new["port"] = int(b.get("port", old["port"]))
    except (TypeError, ValueError):
        new["port"] = 0
    if not 1 <= new["port"] <= 65535:
        raise ValueError("Port must be between 1 and 65535")
    if new["enabled"] and not new["builtin"] and not (new["host"] and new["topic"]):
        raise ValueError("Broker host and tag data topic are required")
    password = b.get("password") or ""
    if not new["username"]:
        password = ""
    elif not password and old["password"]:
        # The saved password must not be sent to another broker, or without TLS, just because someone edited this form.
        if any(new[k] != old[k] for k in ("host", "port", "username")) or (old["tls"] and not new["tls"]):
            raise ValueError("Enter the password again, because the broker settings changed")
        password = old["password"]
    for k, v in {**new, "password": password}.items():
        db.set_setting(f"mqtt_{k}", int(v) if isinstance(v, bool) else v)


def route_ip(target):
    """This PC's address on the network that leads to the target, so the reader gets one it can reach."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sk:
            sk.connect((target, 443))    # sends nothing, only picks the route
            return sk.getsockname()[0]
    except OSError:
        raise ValueError("This PC has no network route to the reader. Check the reader IP") from None


def reader_reason(resp):
    """The reader's own explanation of an error, if it gave one."""
    try:
        text = str(resp.json().get("message") or "")
    except (ValueError, AttributeError):
        return ""
    limits = re.search(r'"transmitPower" is out of bounds. Must be between (\d+(?:\.\d+)?) and (\d+(?:\.\d+)?)', text)
    if limits:
        return ": transmit power must be between {:g} and {:g} dBm on this reader".format(*map(float, limits.groups()))
    return f": {text[:200]}" if text else ""


def reader_login(ip, password):
    if not ip:
        raise ValueError("Enter the reader IP")
    started = time.time()
    token = get_token(ip, password)
    note_timing("login", "ok" if token else "failed", started)
    if not token:
        raise ValueError("Could not log in to the reader. Check the IP and password")
    if state["reader_ip"] not in (None, ip):       # another reader: forget what the last one said
        state.update(reader_status={}, version=None, health={}, last_heartbeat=None)
    state["reader_ip"], state["reader_password"], state["token"] = ip, password, token


STEPS = {"/cloud/config": "Writing the reader's settings", "/cloud/cloudConfig": "Changing where the reader sends its data", "/cloud/mode": "Writing antennas and power",
         "/cloud/stop": "Stopping the current scan", "/cloud/start": "Starting the scan"}


def note_timing(what, result, started):
    seconds = round(time.time() - started, 1)
    state["timings"].append({"time": datetime.now().strftime("%H:%M:%S"), "what": what, "result": result,
                             "seconds": seconds})
    log(f"reader {what}: {result} ({seconds}s)")


def reader_request(ip, password, method, path, json=None, timeout=20):
    """One REST request, logged in. The FXR60 keeps one login at a time: a newer one, from here or from another
    program, ends the older one. So the login is kept and reused, and renewed only when the reader says it ended."""
    if not state["token"] or (ip, password) != (state["reader_ip"], state["reader_password"]):
        reader_login(ip, password)

    if method == "PUT" and path in STEPS:
        socketio.emit("reader_step", {"text": STEPS[path]})
    started = time.time()

    def send():
        return requests.request(method, f"https://{ip}{path}", json=json, verify=False, timeout=timeout,
                                headers={"Authorization": f"Bearer {state['token']}"})
    try:
        resp = send()
        if resp.status_code == 401:
            reader_login(ip, password)
            resp = send()
    except requests.RequestException as e:
        note_timing(f"{method} {path}", type(e).__name__, started)
        raise ValueError("The reader does not answer. Check that it is on and reachable") from None
    note_timing(f"{method} {path}", resp.status_code, started)
    return resp


def reader_api(ip, password):
    """call(method, path, json) for the reader's REST API: the parsed answer, or ValueError with a plain reason."""
    def call(method, path, json=None, timeout=20):
        resp = reader_request(ip, password, method, path, json, timeout)
        if resp.status_code not in (200, 201, 204):
            raise ValueError(f"The reader refused this (code {resp.status_code}){reader_reason(resp)}")
        try:
            return resp.json()
        except ValueError:
            return {}
    return call


def reader_route(call, ip):
    """Where the reader sends its tags and heartbeats now, and whether they reach TagSentry. Reads only."""
    host, s = route_ip(ip), mqtt_settings()
    topic = s["topic"] or DEFAULT_TOPIC
    gateway = reader_setup.read_gateway(call)
    endpoints = gateway["endpointConfig"]
    data, management = endpoints.get("data") or {}, endpoints.get("management") or {}
    conns = reader_setup.tag_connections({"data": data})
    web = urlsplit(request.host_url)
    ways = []
    for conn in conns:
        if reader_setup.is_mqtt_to(conn, host, broker.PORT, topic):
            ways.append("builtin")
        elif s["enabled"] and not s["builtin"] and reader_setup.is_mqtt_to(conn, s["host"], s["port"], topic):
            ways.append("own broker")
        elif reader_setup.is_post_to(conn, host, web.port or 80):
            ways.append("http")
    way = ways[0] if len(ways) == 1 else None
    broker_at = (s["host"], s["port"]) if way == "own broker" else (host, broker.PORT)
    beats = [t for c in reader_setup.event_connections({"management": management})
             if (t := reader_setup.mqtt_topic_to(c, *broker_at)) and t != topic]
    return {"gateway": gateway, "host": host, "topic": topic, "data": data, "management": management, "way": way,
            "control": endpoints.get("control") or {}, "events_topic": beats[0] if beats else None,
            "commands": [reader_setup.describe(c) for c in reader_setup.commands_elsewhere(endpoints, host, broker.PORT)]
                        if way not in ("http", "own broker") else [],
            "now": [reader_setup.describe(c) for c in conns], "twice": len(ways) > 1}


def route_public(route):
    return {"ready": bool(route["way"]), "heartbeat": bool(route["events_topic"]) or route["way"] == "http",
            "now": route["now"], "twice": route["twice"], "commands": route["commands"],
            "way": route["way"], "host": route["host"], "port": broker.PORT, "topic": route["topic"]}


def listen_for_heartbeats(topic):
    if topic and topic != mqtt_settings()["events_topic"]:
        db.set_setting("mqtt_events_topic", topic)
        start_mqtt()


def prepare_route(call, ip, route, heartbeats=True, link=None, tuning=None):
    """Get ready to receive the reader's tags (and heartbeats, unless heartbeats=False). Returns None if the reader
    already sends them here, else a function that writes the reader's settings and returns the check that follows.
    link: client ID, QoS and keep alive for the connections. tuning: values to write after the reader is back."""
    if route["way"] == "http":
        return
    if route["way"] == "own broker":
        listen_for_heartbeats(route["events_topic"])
        return
    if mqtt_source.LIBRARY_ERROR:
        raise ValueError(mqtt_source.LIBRARY_ERROR)
    s = mqtt_settings()
    if not (s["enabled"] and s["builtin"] and mqtt_broker and not mqtt_broker.error):
        save_mqtt_settings({"enabled": True, "builtin": True, "topic": route["topic"]})
        start_mqtt()
    if mqtt_broker and mqtt_broker.error:
        raise ValueError(mqtt_broker.error)
    if not broker.answers(route["host"], broker.PORT):
        raise ValueError(f"The broker on this PC does not accept connections on {route['host']}. If Mosquitto runs as a "
                         "Windows service, stop that service and try again")
    link = {**reader_setup.link_of(route, route["host"], broker.PORT), **(link or {})}
    tidy = not reader_setup.needs_update(route, route["host"], broker.PORT, route["topic"], link)
    if route["way"] and tidy and (not heartbeats or (route["events_topic"] and not route["commands"])):
        listen_for_heartbeats(route["events_topic"])
        return
    connections = lambda section: reader_setup.tag_connections({"data": section}) + reader_setup.event_connections(  # noqa: E731
        {"management": section})
    ours = any(c.get("name") == reader_setup.NAME for c in connections(route["data"]) + connections(route["management"]))
    saved = reader_backup(ip) if ours else None     # e.g. this PC got a new address: keep the reader's original settings
    saved = saved or {"ip": ip, "data": route["data"], "management": route["management"]}
    move = lambda section, short: reader_setup.commands_here(  # noqa: E731
        section, short, ip, route["host"], broker.PORT, route["topic"], link)
    control = move(route["control"], "ctrl")
    if control != route["control"]:
        saved.setdefault("control", route["control"])
    db.set_setting("reader_backup", json.dumps(saved))
    events_topic = route["events_topic"]
    if not events_topic or any(c.get("name") == reader_setup.NAME for c in reader_setup.event_connections(route)):
        events_topic = reader_setup.events_topic_for(route["topic"])     # ours follows the name of the tag topic
    sections = {
        "data": {**route["data"], "event": {"connections": [
            reader_setup.connection(ip, route["host"], broker.PORT, route["topic"], link=link)]}},
        "management": {**move(route["management"], "mgmt"), "event": {"connections": [
            reader_setup.connection(ip, route["host"], broker.PORT, events_topic, "Heartbeats to TagSentry", link)]}},
        **({"control": control} if control != route["control"] else {})}

    def write():
        check = reader_setup.send_sections(call, sections)
        listen_for_heartbeats(events_topic)
        # A new connection can start with the reader's standard values, so put back those of the one it replaces.
        values = {**(reader_setup.tuning(route["gateway"]) if ours else {}), **(tuning or {})}

        def finish():
            check()
            try:
                notes = reader_setup.write_tuning(call, values)
            except ValueError as e:                 # no reason not to read
                notes = [f"Buffer, batching and heartbeat settings were not saved: {e}"]
            if notes:
                socketio.emit("reader_note", {"msg": ". ".join(notes)})
        return finish
    return write


def start_when_ready(ip, password, scan, check, on_fail=lambda: None):
    """After new settings the reader is deaf while it connects again. Start it then, without making the user wait."""
    started = state["commands"]
    state["connecting"] = (ip, time.time())

    def finish():
        try:
            try:
                check()
            finally:
                state["connecting"] = None
            with reader_lock:
                if state["commands"] != started:     # stopped, started or saved again in the meantime
                    return
                ok, msg = reader_command("start", ip, password, scan)
            if not ok:
                raise ValueError(msg)
        except ValueError as e:
            on_fail()
            socketio.emit("reader_warning", {"msg": f"The reader was set up but not started: {e}"})
            return
        socketio.emit("reader_ready")
        check_scan(ip, password, scan)
    in_background(finish)


def not_while_connecting(ip):
    """Say so at once, instead of making the user wait for a busy reader and keeping it busy with more questions."""
    if state["connecting"] and state["connecting"][0] == ip:
        raise ValueError(f"The reader is still connecting to TagSentry, {time.time() - state['connecting'][1]:.0f} s so "
                         "far. This usually takes less than a minute. A message tells when it reads")


def antenna_ports(call, ip, max_age=None):
    """{"antennas": ...} from /cloud/status. The FXR60 takes over 4 seconds to answer that, so use the last answer if
    it is young enough (max_age in seconds, None: any age, for the ports a reader has)."""
    known = state["ports"]
    if not (known and known[0] == ip and (max_age is None or time.time() - known[1] < max_age)):
        asked = state["commands"]
        reader_status_note(call("GET", "/cloud/status"), ip, asked)
    return {"antennas": state["ports"][2]}


def reader_status_note(d, ip, asked=None):
    """Keep the useful part of /cloud/status and show it in the UI. asked: state["commands"] when the question was sent.
    The answer takes over 4 seconds, so after a Start or Stop in that time it is out of date about what runs."""
    state["ports"] = (ip, time.time(), d.get("antennas") or {})
    status = {
        "radioActivity": d.get("radioActivity", "unknown"),
        "radioConnection": d.get("radioConnection", "unknown"),
        "numTagReads": d.get("numTagReads", 0),
        "cpuUtilization": d.get("cpuUtilization", 0),
        "temperature": d.get("temperature", {}),
        "ble": d["ble"].get("scanState") if isinstance(d.get("ble"), dict) else None,
        "online": True,
    }
    if asked is not None and asked != state["commands"]:
        status.update({k: state["reader_status"][k] for k in ("radioActivity", "ble") if k in state["reader_status"]})
    state["reader_status"] = status
    note_health(d)
    socketio.emit("reader_status", status)
    return status


def reader_version(call, ip):
    """Model, serial number and firmware. Asked once per reader; a reader that does not tell is no problem."""
    if not (state["version"] and state["version"][0] == ip):
        try:
            d = call("GET", "/cloud/version", timeout=8)
        except ValueError:
            return
        if isinstance(d, dict):
            names = {"model": "model", "serial": "serialNumber", "firmware": "readerApplication", "radio": "radioFirmware"}
            state["version"] = (ip, {k: str(d[v])[:80] for k, v in names.items() if isinstance(d.get(v), str) and d[v]})


def in_background(fn):
    threading.Thread(target=fn, daemon=True).start()


def check_scan(ip, password, scan):
    """Ask the reader whether it really scans, without making the user wait. A problem shows up as a message."""
    started = state["commands"]

    def check():
        try:
            warning = scan_result(reader_api(ip, password), ip, scan, started)
        except ValueError as e:
            warning = str(e)
        if warning and state["commands"] == started:
            socketio.emit("reader_warning", {"msg": warning})
    in_background(check)


def scan_result(call, ip, scan, started):
    """After a start: is the reader really scanning? Returns a warning, or None. Gives up after a newer start or stop."""
    for _ in range(4):           # the reader needs a moment
        time.sleep(1)
        if state["commands"] != started:
            return None
        status = reader_status_note(call("GET", "/cloud/status"), ip)
        radio, ble_state = status["radioActivity"], status["ble"]
        missing = ([] if scan == "ble" or radio != "inactive" else ["RFID"]) + \
                  ([] if scan == "rfid" or ble_state == "running" else ["Bluetooth"])
        if not missing:
            return None
    detail = f" (Bluetooth state: {ble_state or 'not reported'})" if "Bluetooth" in missing else ""
    return f"The reader accepted the settings, but reports that {' and '.join(missing)} is not running{detail}"


def reader_apply(ip, password, b):
    """The one Save: tags go to TagSentry, antennas, power and scan type are written, and the reader starts."""
    scan, antennas, power = _scan(b), b.get("antennas"), b.get("power")
    call = reader_api(ip, password)
    tuning, link, topic = reader_setup.check_tuning(b.get("tuning") or {}), reader_link(b.get("link") or {}), b.get("topic")
    if topic is not None and (not isinstance(topic, str) or not topic.strip() or len(topic) > 200
                              or any(c in topic for c in "+#\0")):
        raise ValueError("Enter a tag data topic without + or #")
    mode = call("GET", "/cloud/mode")
    known = reader_setup.settings(mode, antenna_ports(call, ip))
    if antennas is not None:
        if not isinstance(antennas, list) or not antennas or not all(type(p) is int for p in antennas):
            raise ValueError("Choose at least one antenna port")
        antennas = sorted(set(antennas))
        if not set(antennas) <= set(known["ports"]):
            raise ValueError("This reader does not have that antenna port")
    if power in (None, ""):
        power = None
    elif isinstance(power, bool) or not isinstance(power, (int, float)) or not 0 <= power <= 36:
        raise ValueError("Transmit power must be between 0 and 36 dBm")
    new_mode = reader_setup.apply_settings(mode, antennas, power) if known["editable"] else None
    if topic is not None and topic.strip() != mqtt_settings()["topic"]:
        save_mqtt_settings({"enabled": True, "builtin": True, "topic": topic})
        start_mqtt()
    # route False: the reader was set up by hand for another broker, so its connections stay as they are
    write = None if b.get("route") is False else prepare_route(call, ip, reader_route(call, ip), True, link, tuning)
    notes = [] if write else reader_setup.write_tuning(call, tuning) if tuning else []
    state["commands"] += 1        # a start still waiting in the background is out of date now
    failed = None
    if new_mode:
        reader_command("stop", ip, password, "both" if state["ble_on"] else "rfid")   # no mode change while it reads
        try:
            call("PUT", "/cloud/mode", new_mode)
        except ValueError as e:
            failed = e                # start again with the old mode before reporting it
    if write and not failed:
        try:
            check = write()
        except ValueError:
            if new_mode:
                reader_command("start", ip, password, scan)      # it was stopped above
            raise
        start_when_ready(ip, password, scan, check)
        return {"status": "ok", "connecting": True}
    ok, msg = reader_command("start", ip, password, scan)
    if failed:
        raise failed
    if not ok:
        raise ValueError(msg)
    check_scan(ip, password, scan)
    return {"status": "ok", "connecting": False, "notes": notes}


def reader_link(values):
    """Client ID, QoS and keep alive from the Reader page, checked, with the reader's names."""
    names = {ours: theirs for theirs, ours in reader_setup.LINK.items()}
    if not isinstance(values, dict) or not set(values) <= set(names):
        raise ValueError("Unknown connection setting")
    client_id = values.get("client_id")
    if client_id is not None and not (isinstance(client_id, str) and re.fullmatch(r"[\w.:-]{1,64}", client_id, re.ASCII)):
        raise ValueError("Client ID: use 1 to 64 letters, digits, - _ . or :")
    for key, low, high, label in (("qos", 0, 2, "QoS"), ("keep_alive", 10, 3600, "Keep alive")):
        v = values.get(key)
        if v is not None and (isinstance(v, bool) or not isinstance(v, int) or not low <= v <= high):
            raise ValueError(f"{label}: enter a whole number from {low} to {high}")
    return {names[k]: v for k, v in values.items() if v is not None}


def reader_page(call, ip):
    """Everything the Reader page shows. Logins inside the reader's settings are hidden."""
    ports = antenna_ports(call, ip, 90)
    reader_version(call, ip)
    route = reader_route(call, ip)
    link = reader_setup.connection(ip, "", 0, "", link=reader_setup.link_of(route, route["host"], broker.PORT))
    link = link["options"]["additional"]
    return {**reader_setup.settings(call("GET", "/cloud/mode"), ports),
            "route": route_public(route), "can_restore": bool(reader_backup(ip)), "mqtt": mqtt_public(),
            "link": {ours: link[theirs] for theirs, ours in reader_setup.LINK.items()},
            "connections": reader_setup.overview(route, route["host"], broker.PORT),
            "tuning": reader_setup.tuning(route["gateway"]),
            "labels": {k: v[3] for k, v in reader_setup.TUNING.items()},
            "raw": reader_setup.masked(route["gateway"])}


def reader_backup(ip=None):
    saved = json.loads(db.get_setting("reader_backup", "null"))
    return saved if saved and ip in (None, saved["ip"]) else None


def reader_restore(ip, password):
    saved = reader_backup(ip)
    if not saved:
        raise ValueError("No earlier settings are saved for this reader")
    sections = {k: saved[k] for k in ("data", "management", "control") if k in saved}
    reader_setup.write_sections(reader_api(ip, password), sections)
    db.set_setting("reader_backup", "")


def push_order_update():
    oid = db.get_setting("active_order_id")
    if oid:
        socketio.emit("order_update", db.evaluate_order(int(oid)))


def push_state():
    socketio.emit("state_update", current_state())


def current_state():
    loc = db.get_setting("reader_location_id")
    oid = db.get_setting("active_order_id")
    return {
        "reader_location_id": int(loc) if loc else None,
        "active_order_id": int(oid) if oid else None,
        "settings": {
            "min_rssi": float(db.get_setting("min_rssi", "-100")),
            "event_interval_sec": float(db.get_setting("event_interval_sec", "30")),
        },
        "reader": {
            "ip": state["reader_ip"],
            "status": state["reader_status"],
            "seconds_ago": int(time.time() - state["last_rfid_time"]) if state["last_rfid_time"] else None,
            "silent_after": SILENT_THRESHOLD,
            "info": reader_info(),
            "last_post": state["posts"][-1] if state["posts"] else None,
        },
        "mqtt": mqtt_status(),
    }


# ------------------------------------------------------- reader control
def get_token(ip, password):
    """Try the known login endpoints until one returns a JWT."""
    attempts = [
        ("GET", f"https://{ip}/cloud/localRestLogin"),      # the documented one
        ("POST", f"https://{ip}/login"),
        ("POST", f"https://{ip}/cloud/login"),
    ]
    known = state["login_path"]                   # what worked last time goes first
    attempts.sort(key=lambda a: a[1].split(ip, 1)[1] != known)
    for method, url in attempts:
        state["login_path"] = url.split(ip, 1)[1]
        try:
            if method == "POST":
                resp = requests.post(url, json={"username": "admin", "password": password},
                                     verify=False, timeout=5)
            else:
                creds = base64.b64encode(f"admin:{password}".encode()).decode()
                resp = requests.get(url, headers={"Authorization": f"Basic {creds}"},
                                    verify=False, timeout=5)
            token = resp.cookies.get("IOTCToken")
            if token:
                return token
            try:
                j = resp.json()
                token = j.get("message") or j.get("token") or j.get("IOTCToken") or j.get("access_token")
                if token and str(token).startswith("ey"):
                    return str(token)
            except ValueError:
                pass
        except requests.RequestException as e:
            log(f"login {url} failed: {type(e).__name__}")
            if isinstance(e, requests.ConnectTimeout):      # switched off or a wrong address: the others would hang too
                break
    state["login_path"] = None
    return None


def prepare_ble(ip, password):
    """Turn Bluetooth scanning on in the reader if it is off. If its Bluetooth settings cannot be read, change
    nothing: the start that follows tells whether the reader scans Bluetooth."""
    resp = reader_request(ip, password, "GET", "/cloud/ble-config")
    try:
        config = resp.json() if resp.status_code == 200 else None
        enabled = config["ble"].get("enable")
    except (ValueError, KeyError, TypeError, AttributeError):
        log(f"Bluetooth settings not read (code {resp.status_code}), starting anyway")
        return
    if not enabled:
        config["ble"]["enable"] = True        # the rest goes back as it was read; the reader wants all of it
        resp = reader_request(ip, password, "PUT", "/cloud/ble-config", config)
        if resp.status_code not in (200, 201, 204):
            raise ValueError(f"The reader did not turn Bluetooth on (code {resp.status_code}){reader_reason(resp)}")


SCANS = {"rfid": ["rfid"], "ble": ["ble"], "both": ["ble", "rfid"]}


def reader_command(action, ip, password, scan="rfid"):
    """PUT /cloud/start or /cloud/stop. scan: rfid, ble or both. Returns (ok, message).

    RFID alone sends no body, which every reader understands. Readers before firmware 4.0.11 reject scanType.
    """
    if not ip:
        return False, "No reader IP"
    ble = scan in ("ble", "both")
    state["commands"] += 1

    def put(what, types):
        return reader_request(ip, password, "PUT", f"/cloud/{what}", {"scanType": types} if types else None)
    try:
        if action == "start" and ble:
            prepare_ble(ip, password)
        if action == "start" and (ble or state["ble_on"]):
            put("stop", SCANS["both"])            # from a known state, so that only the chosen scan runs
            state["ble_on"] = False
        everything = action == "stop" and (ble or state["ble_on"])
        resp = put(action, SCANS["both"] if everything else SCANS[scan] if ble else None)
    except ValueError as e:
        return False, str(e)
    if ble and action == "start" and resp.status_code not in (200, 201, 204):   # stopped first: not "already running"
        return False, (f"The reader refused to start Bluetooth scanning (code {resp.status_code}){reader_reason(resp)}. "
                       "Bluetooth needs an FXR60 or FXR90 with firmware 4.0.11 or later")
    if resp.status_code in (200, 201, 204, 422):  # 422 = already in that state
        state["ble_on"] = ble and action == "start"
        # Show the new state at once; the reader's own answer follows with the next status check.
        state["reader_status"] = {**state["reader_status"], "online": True,
                                  "radioActivity": "active" if action == "start" and scan != "ble" else "inactive",
                                  "ble": "running" if state["ble_on"] else "stopped"}
        socketio.emit("reader_status", state["reader_status"])
        socketio.emit("reader_state", {"running": action == "start"})
        return True, "ok"
    return False, f"Reader returned {resp.status_code}{reader_reason(resp)}"


reader_lock = threading.RLock()   # two clicks, or two browsers, must not mix their steps


def one_at_a_time(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        with reader_lock:
            return fn(*args, **kwargs)
    return wrapper


def _scan(body):
    scan = body.get("scan") or "rfid"
    if scan not in SCANS:
        raise ValueError("Unknown scan type")
    return scan


def _creds(body):
    return (body.get("ip") or "").strip(), (body.get("password") or "readerconfig").strip()


@app.route("/reader/start", methods=["POST"])
def reader_start():
    ok, msg = reader_command("start", *_creds(request.get_json(force=True)))
    return (jsonify({"status": "ok", "action": "start"}), 200) if ok else (jsonify({"status": "error", "msg": msg}), 400)


@app.route("/reader/stop", methods=["POST"])
def reader_stop():
    ok, msg = reader_command("stop", *_creds(request.get_json(force=True)))
    return (jsonify({"status": "ok", "action": "stop"}), 200) if ok else (jsonify({"status": "error", "msg": msg}), 400)


@app.route("/reader/heartbeat", methods=["GET"])
def reader_heartbeat():
    t = state["last_rfid_time"]
    if t is None:
        return jsonify({"status": "no_data", "seconds_ago": None, "silent": False})
    ago = int(time.time() - t)
    return jsonify({"status": "silent" if ago > SILENT_THRESHOLD else "alive",
                    "seconds_ago": ago, "silent": ago > SILENT_THRESHOLD})


# ---------------------------------------------------------- API helpers
def api(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        try:
            return fn(*args, **kwargs)
        except sqlite3.IntegrityError as e:
            msg = "Already exists" if "UNIQUE" in str(e) else "Invalid reference"
            return jsonify({"status": "error", "msg": msg}), 400
        except ValueError as e:
            return jsonify({"status": "error", "msg": str(e)}), 400
    return wrapper


def body():
    return request.get_json(force=True, silent=True) or {}


def opt_int(v):
    return int(v) if v not in (None, "") else None


# ------------------------------------------------------------------ API
@app.route("/api/live")
def api_live():
    return jsonify(live_snapshot())


@app.route("/api/live/reset", methods=["POST"])
def api_live_reset():
    live_reset()
    socketio.emit("live_update", live_snapshot())
    return jsonify({"status": "ok"})


@app.route("/api/reset", methods=["POST"])
@api
def api_reset():
    """Delete demo data. The UI asks for confirmation first; confirm must be sent explicitly."""
    b = body()
    if b.get("confirm") is not True:
        raise ValueError("confirm is required")
    db.reset_data(b.get("scope", ""))
    live_reset()
    socketio.emit("live_update", live_snapshot())
    socketio.emit("assets_changed", {})
    push_state()
    return jsonify({"status": "ok"})


@app.route("/api/debug/posts")
def api_debug_posts():
    """Newest first: what the reader has been sending, and what the server made of it."""
    return jsonify(list(state["posts"])[::-1])


@app.route("/api/state")
def api_state():
    return jsonify(current_state())


@app.route("/api/dashboard")
@api
def api_dashboard():
    return jsonify(db.dashboard())


@app.route("/api/settings", methods=["GET", "POST"])
@api
def api_settings():
    if request.method == "POST":
        b = body()
        for key in ("min_rssi", "event_interval_sec"):
            if key in b:
                float(b[key])  # validate
                db.set_setting(key, b[key])
        push_state()
    return jsonify(current_state()["settings"])


@app.route("/api/mqtt", methods=["GET", "POST"])
@api
def api_mqtt():
    """MQTT settings and status. The password is write-only: responses only say whether one is saved."""
    if request.method == "POST":
        save_mqtt_settings(body())
        start_mqtt()
    return jsonify({"settings": mqtt_public(), "status": mqtt_status()})


@app.route("/api/reader/timings")
@api
def api_reader_timings():
    """How long the reader took for the latest requests, to find out what makes a Save slow."""
    return jsonify(list(state["timings"]))


@app.route("/api/reader/settings", methods=["POST"])
@api
@one_at_a_time
def api_reader_settings():
    """action check: where tags go. read: everything for the Reader page. apply: write it and start reading.
    restore: put back the tag data setting that apply replaced."""
    b = body()
    ip, password = _creds(b)
    not_while_connecting(ip)
    if b.get("action") == "apply":
        return jsonify(reader_apply(ip, password, b))
    if b.get("action") == "restore":
        reader_restore(ip, password)
        return jsonify({"status": "ok"})
    if b.get("action") == "check":
        call = reader_api(ip, password)
        route = route_public(reader_route(call, ip))
        if not state["reader_status"]:          # just opened: find out whether the reader is reading, without waiting
            def look():
                try:
                    antenna_ports(call, ip, 0)
                except ValueError:
                    pass
            in_background(look)
        return jsonify({"route": route})
    if b.get("action") != "read":
        raise ValueError("Unknown action")
    return jsonify(reader_page(reader_api(ip, password), ip))


@app.route("/api/locations", methods=["GET", "POST"])
@api
def api_locations():
    if request.method == "POST":
        b = body()
        lid = db.add_location(b.get("name", ""), b.get("type", "WAREHOUSE"))
        return jsonify({"status": "ok", "id": lid}), 201
    return jsonify(db.list_locations())


@app.route("/api/reader-location", methods=["POST"])
@api
def api_reader_location():
    lid = opt_int(body().get("location_id"))
    if lid is not None and lid not in [l["id"] for l in db.list_locations()]:
        raise ValueError("Unknown location")
    db.set_reader_location(lid)
    push_state()
    return jsonify({"status": "ok", "reader_location_id": lid})


@app.route("/api/assets", methods=["GET", "POST"])
@api
def api_assets():
    if request.method == "POST":
        b = body()
        epc = db.register_asset(b.get("epc"), b.get("name", ""), b.get("category", ""),
                                opt_int(b.get("home_location_id")), b.get("color", ""), b.get("size", ""),
                                b.get("asset_code", ""), b.get("serial_number", ""))
        socketio.emit("assets_changed", {"epc": epc})
        return jsonify({"status": "ok", "epc": epc}), 201
    return jsonify(db.list_assets(request.args.get("search", "")))


@app.route("/api/assets/unregistered")
@api
def api_unregistered():
    return jsonify(db.unregistered_tags())


@app.route("/api/assets/<epc>", methods=["PUT"])
@api
def api_asset_update(epc):
    b = body()
    if "home_location_id" in b:
        b["home_location_id"] = opt_int(b["home_location_id"])
    db.update_asset(epc, **b)
    socketio.emit("assets_changed", {"epc": db.norm_epc(epc)})
    return jsonify({"status": "ok"})


@app.route("/api/assets/<epc>/image", methods=["GET", "PUT", "DELETE"])
@api
def api_asset_image(epc):
    """Optional product photo. The UI shrinks it to about 320 px before upload."""
    if request.method == "PUT":
        m = re.match(r"^data:(image/(?:jpeg|png|webp));base64,(.+)$", body().get("data_url", ""), re.S)
        if not m:
            raise ValueError("Unsupported image. Use JPEG, PNG or WebP")
        data = base64.b64decode(m.group(2))
        if len(data) > 600_000:
            raise ValueError("Image is too large (max about 600 KB)")
        db.set_asset_image(epc, m.group(1), data)
        socketio.emit("assets_changed", {"epc": db.norm_epc(epc)})
        return jsonify({"status": "ok"})
    if request.method == "DELETE":
        db.delete_asset_image(epc)
        socketio.emit("assets_changed", {"epc": db.norm_epc(epc)})
        return jsonify({"status": "ok"})
    img = db.get_asset_image(epc)
    if not img:
        return Response(status=404)
    return Response(img["data"], mimetype=img["mime"],
                    headers={"Cache-Control": "public, max-age=31536000, immutable"})


@app.route("/api/assets/<epc>/history")
@api
def api_asset_history(epc):
    return jsonify(db.asset_history(epc))


@app.route("/api/orders", methods=["GET", "POST"])
@api
def api_orders():
    if request.method == "POST":
        b = body()
        oid = db.create_order(b.get("code", ""), b.get("type", ""), b.get("reference", ""))
        return jsonify({"status": "ok", "id": oid}), 201
    return jsonify(db.list_orders())


@app.route("/api/orders/<int:order_id>")
@api
def api_order(order_id):
    return jsonify(db.evaluate_order(order_id))


@app.route("/api/orders/<int:order_id>/lines", methods=["POST"])
@api
def api_add_line(order_id):
    b = body()
    lid = db.add_line(order_id, b.get("kind", ""), int(b.get("qty", 1)), b.get("category"), b.get("epc"))
    push_order_update()
    return jsonify({"status": "ok", "id": lid}), 201


@app.route("/api/lines/<int:line_id>", methods=["DELETE"])
@api
def api_delete_line(line_id):
    db.delete_line(line_id)
    push_order_update()
    return jsonify({"status": "ok"})


@app.route("/api/orders/<int:order_id>/commit", methods=["POST"])
@api
def api_commit(order_id):
    b = body()
    ev = db.commit_order(order_id, b.get("reference", ""), b.get("reason", ""))
    socketio.emit("order_update", ev)
    push_state()
    return jsonify(ev)


@app.route("/api/gate/start", methods=["POST"])
@api
@one_at_a_time
def api_gate_start():
    """Start the reader, optionally selecting the order to scan against.

    Without order_id the reader just starts and reads are logged with no order attached,
    which is enough for a desk test with no GPIO and no order.
    """
    b = body()
    ip, pw = _creds(b)
    oid = b.get("order_id")
    has_order = oid not in (None, "")
    if not has_order and not ip:
        raise ValueError("Set up the reader first")
    not_while_connecting(ip)
    write, set_up = None, False
    if ip and not b.get("skip_route"):
        # Reading is pointless if the tags go elsewhere, so a reader that sends them elsewhere (a new one, say) is set up
        # first: tags and heartbeats to TagSentry. Its old settings are kept for Undo on the Reader page.
        call = reader_api(ip, pw)
        try:
            route = reader_route(call, ip)
        except ValueError as e:              # an older reader that does not share these settings: just start it
            log(f"tag route not checked: {e}")
            route = None
        chosen = mqtt_settings()
        if route and (route["way"] or not chosen["enabled"] or chosen["builtin"]):   # else: the user runs another broker
            set_up = not route["way"]
            write = prepare_route(call, ip, route, heartbeats=set_up)    # a reader that already works is only started
            set_up = bool(write)
    live_reset()
    previous = db.get_setting("active_order_id")
    if has_order:
        db.set_active_order(int(oid))


    def undo_order():
        if has_order:
            db.set_setting("active_order_id", previous)
            push_state()
    if write:
        try:
            check = write()
        except ValueError:
            undo_order()
            raise
        state["commands"] += 1
        start_when_ready(ip, pw, _scan(b), check, undo_order)
    elif ip:
        ok, msg = reader_command("start", ip, pw, _scan(b))
        if not ok:
            undo_order()
            return jsonify({"status": "error", "msg": msg}), 400
    if ip and not write and _scan(b) != "rfid":        # Bluetooth can be accepted and still not run, so ask the reader
        check_scan(ip, pw, _scan(b))
    push_state()
    push_order_update()
    return jsonify({"status": "ok", "reader": "started" if ip else "skipped", "order": has_order,
                    "set_up": set_up})


@app.route("/api/gate/stop", methods=["POST"])
@api
@one_at_a_time
def api_gate_stop():
    """Pause reading. The order stays active until it is committed."""
    b = body()
    ip, pw = _creds(b)
    if ip:
        ok, msg = reader_command("stop", ip, pw, _scan(b))
        if not ok:
            return jsonify({"status": "error", "msg": msg}), 400
    return jsonify({"status": "ok", "reader": "stopped" if ip else "skipped"})


def csv_download(text, filename):
    return Response(text, mimetype="text/csv",
                    headers={"Content-Disposition": f"attachment; filename={filename}"})


@app.route("/api/templates/assets.csv")
def api_template_assets():
    return csv_download(db.ASSET_TEMPLATE, "assets_template.csv")


@app.route("/api/templates/order-lines.csv")
def api_template_lines():
    return csv_download(db.ORDER_LINES_TEMPLATE, "order_lines_template.csv")


def fetch_image(url):
    """Download one product photo for an import. Raises ValueError with a short reason."""
    try:
        r = requests.get(url, timeout=5, stream=True, headers={"User-Agent": "TagSentry"})
    except requests.RequestException:
        raise ValueError("could not download")
    try:
        if r.status_code != 200:
            raise ValueError(f"HTTP {r.status_code}")
        mime = r.headers.get("Content-Type", "").split(";")[0].strip().lower()
        if mime not in ("image/jpeg", "image/png", "image/webp"):
            raise ValueError("not a JPEG, PNG or WebP image")
        data = r.raw.read(600_001, decode_content=True)
        if len(data) > 600_000:
            raise ValueError("larger than 600 KB")
        return mime, data
    finally:
        r.close()


def import_images(refs, limit=50):
    """Best effort: URLs are downloaded, local file paths cannot be read from the server and are only counted."""
    out = {"images_imported": 0, "images_local": 0, "images_failed": 0, "image_errors": []}
    for x in refs:
        if not re.match(r"^https?://", x["ref"], re.I):
            out["images_local"] += 1
            continue
        try:
            if out["images_imported"] + out["images_failed"] >= limit:
                raise ValueError(f"over the limit of {limit} images per import")
            mime, data = fetch_image(x["ref"])
            db.set_asset_image(x["epc"], mime, data)
            out["images_imported"] += 1
        except ValueError as e:
            out["images_failed"] += 1
            if len(out["image_errors"]) < 3:
                out["image_errors"].append(f"{x['epc']}: {e}")
    return out


@app.route("/api/assets/import/preview", methods=["POST"])
@api
def api_assets_import_preview():
    """Read the CSV header and suggest which column feeds which field (using a saved mapping if this layout was seen before)."""
    return jsonify(db.import_preview(body().get("csv", "")))


@app.route("/api/assets/import", methods=["POST"])
@api
def api_assets_import():
    b = body()
    mapping, extras = b.get("mapping"), b.get("extras")
    result = db.import_assets_csv(b.get("csv", ""), mapping, extras)
    refs = result.pop("image_refs")
    if not result["errors"]:
        if mapping is not None:   # remember the layout so the same template needs no setup next time
            headers, _ = db._parse_raw(b.get("csv", ""))
            db.save_import_profile(headers, mapping, extras or [])
        result.update(import_images(refs))
        socketio.emit("assets_changed", {})
    return jsonify(result)


@app.route("/api/orders/<int:order_id>/lines/import", methods=["POST"])
@api
def api_lines_import(order_id):
    result = db.import_order_lines_csv(order_id, body().get("csv", ""))
    if not result["errors"]:
        push_order_update()
    return jsonify(result)


@app.route("/api/gate/clear", methods=["POST"])
@api
def api_gate_clear():
    """Detach the active order. Scans already recorded stay on the order."""
    db.set_active_order(None)
    push_state()
    return jsonify({"status": "ok"})


@app.route("/api/events")
@api
def api_events():
    return jsonify(db.query_events(
        epc=request.args.get("q") or None,
        location_id=opt_int(request.args.get("location_id")),
        result=request.args.get("result") or None,
        limit=int(request.args.get("limit", 200))))


def csv_text(cols, rows):
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow(cols)
    for r in rows:
        w.writerow([r.get(c, "") if r.get(c) is not None else "" for c in cols])
    return out.getvalue()


@app.route("/api/assets/unregistered.csv")
@api
def api_unregistered_csv():
    """Unregistered tags in the import-template layout: fill in name, category and home_location, then import."""
    rows = [{"epc": t["epc"], "last_rssi": t["rssi"], "reads": t["reads"], "last_seen": t["last_seen_ts"]}
            for t in db.unregistered_tags()]
    cols = ["epc", "name", "category", "color", "size", "home_location", "asset_id", "serial_number",
            "last_rssi", "reads", "last_seen"]
    return csv_download(csv_text(cols, rows), "unregistered_tags.csv")


@app.route("/api/assets.csv")
@api
def api_assets_csv():
    """Import-template columns first, then status columns, then any custom fields. Re-importable as is."""
    assets = db.list_assets(request.args.get("search", ""))
    rows = [{**a, "home_location": a["home_name"], "asset_id": a["asset_code"], "current_location": a["current_name"]}
            for a in assets]
    cols = ["epc", "name", "category", "color", "size", "home_location", "asset_id", "serial_number",
            "current_location", "status", "last_seen_ts"]
    for a in assets:                      # custom fields from imports, as their own columns
        for k in a["extra"]:
            if k not in cols:
                cols.append(k)
    for r in rows:
        r.update({k: v for k, v in r["extra"].items() if k not in ("epc", "name", "category", "color", "size",
                  "home_location", "asset_id", "serial_number", "current_location", "status", "last_seen_ts")})
    return csv_download(csv_text(cols, rows), "assets.csv")


@app.route("/api/orders/<int:order_id>.csv")
@api
def api_order_csv(order_id):
    """Reconciliation result: one row per scanned EPC, plus MISSING rows for what is still expected."""
    code = db.evaluate_order(order_id)["order"]["code"]
    cols = ["order", "type", "order_status", "row_type", "epc", "name", "category", "status", "line",
            "line_expected", "line_scanned", "first_seen", "direction", "antenna", "rssi", "location"]
    safe = re.sub(r"[^A-Za-z0-9_-]", "_", code)
    return csv_download(csv_text(cols, db.order_export_rows(order_id)), f"order_{safe}.csv")


@app.route("/api/events.csv")
@api
def api_events_csv():
    rows = db.query_events(
        epc=request.args.get("q") or None,
        location_id=opt_int(request.args.get("location_id")),
        result=request.args.get("result") or None,
        limit=int(request.args.get("limit", 5000)))
    cols = ["ts", "epc", "name", "category", "antenna", "rssi", "direction",
            "location_name", "home_name", "order_id", "result"]
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow(cols)
    for r in rows:
        w.writerow([r.get(c, "") for c in cols])
    return Response(out.getvalue(), mimetype="text/csv",
                    headers={"Content-Disposition": "attachment; filename=gate_events.csv"})


@app.route("/")
def index():
    path = os.path.join(BASE_DIR, "index.html")
    if os.path.exists(path):
        return send_file(path)
    return "RFID gate demo API is running. The web UI (index.html) has not been added yet.", 200


@app.route("/socket.io.min.js")
def socket_io_client():
    """Socket.IO 4.7.2 client (MIT), kept beside the app so that it works without internet."""
    return send_file(os.path.join(BASE_DIR, "socket.io.min.js"), mimetype="text/javascript")


# ------------------------------------------------------ background threads
def poll_reader_status():
    """Poll /cloud/status once a minute using the token from the last start/stop. Not more often, and not during a Save
    or Start: the FXR60 needs over 4 seconds for it, and other requests wait in line meanwhile."""
    while True:
        time.sleep(60)
        if not reader_lock.acquire(blocking=False):
            continue
        reader_lock.release()
        ip, token = state["reader_ip"], state["token"]
        if not ip or not token:
            continue
        asked = state["commands"]
        try:
            resp = requests.get(f"https://{ip}/cloud/status",
                                headers={"Authorization": f"Bearer {token}"}, verify=False, timeout=8)
            if resp.status_code == 401:
                state["token"] = None
            elif resp.status_code == 200:
                reader_status_note(resp.json(), ip, asked)
        except requests.RequestException as e:
            state["reader_status"] = {"online": False, "error": str(e)}
            socketio.emit("reader_status", state["reader_status"])


def heartbeat_monitor():
    """Emit reader_silent / reader_alive when data stops or resumes."""
    was_silent = False
    while True:
        time.sleep(5)
        t = state["last_rfid_time"]
        if t is None:
            continue
        ago = time.time() - t
        silent = ago > SILENT_THRESHOLD
        if silent and not was_silent:
            socketio.emit("reader_silent", {"seconds_ago": int(ago)})
            log(f"WARNING reader silent for {int(ago)}s")
        elif was_silent and not silent:
            socketio.emit("reader_alive", {"seconds_ago": int(ago)})
            log("reader back online")
        was_silent = silent
        socketio.emit("reader_heartbeat", {"seconds_ago": int(ago), "silent": silent})


DEFAULT_PORT = int(os.environ.get("TAGSENTRY_PORT", "7500"))   # 7500, like the FX7500. Change with --port


def lan_ip():
    """Best guess of this PC's LAN address, to print the URLs the reader and browsers should use."""
    for target in ("8.8.8.8", "10.255.255.255"):   # connecting a UDP socket sends nothing, it only picks the route
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sk:
                sk.connect((target, 80))
                ip = sk.getsockname()[0]
            if not ip.startswith("127."):
                return ip
        except OSError:
            pass
    try:
        return socket.gethostbyname(socket.gethostname())
    except OSError:
        return "<YOUR_PC_IP>"


def is_running(port):
    """True if TagSentry (not some other program) already answers on this port of this PC."""
    try:
        d = requests.get(f"http://127.0.0.1:{port}/api/state", timeout=3).json()
        return isinstance(d, dict) and "mqtt" in d and "reader" in d
    except (requests.RequestException, ValueError):
        return False


def open_when_ready(port):
    for _ in range(60):
        if is_running(port):
            webbrowser.open(f"http://localhost:{port}")
            return
        time.sleep(0.5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="TagSentry: RFID gate control demo")
    parser.add_argument("--port", type=int, default=DEFAULT_PORT, help=f"port to listen on (default {DEFAULT_PORT})")
    parser.add_argument("--open", action="store_true", help="open the browser; if TagSentry already runs, only do that")
    args = parser.parse_args()
    port = args.port
    if args.open:
        if is_running(port):
            print("TagSentry is already running. Opening it in the browser.")
            webbrowser.open(f"http://localhost:{port}")
            sys.exit(0)
        threading.Thread(target=open_when_ready, args=(port,), daemon=True).start()
    db.init_db()
    ip = lan_ip()
    print("=" * 56)
    print("  TagSentry  |  RFID gate control")
    print("=" * 56)
    print(f"  Database      : {os.path.abspath(db.DB_PATH)}")
    print(f"  Open the UI   : http://{ip}:{port}")
    print(f"  Reader POST   : http://{ip}:{port}/rfid   <- set this URL in the reader")
    print("=" * 56)
    threading.Thread(target=heartbeat_monitor, daemon=True).start()
    threading.Thread(target=poll_reader_status, daemon=True).start()
    start_mqtt()    # does nothing unless MQTT is turned on in Settings
    try:
        socketio.run(app, host="0.0.0.0", port=port, debug=False, allow_unsafe_werkzeug=True)
    except (OSError, SystemExit) as e:    # werkzeug exits with code 1 when the port is taken
        if isinstance(e, OSError) or e.code not in (0, None):
            print(f"\nPort {port} is already in use (another demo?). Try:  python server.py --port {port + 1}")
        raise
