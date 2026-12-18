"""Shared handler and MQTT message path. Needs no broker and no paho-mqtt."""
import json
import os
import tempfile
import threading
import time
from types import SimpleNamespace

import db

db.DB_PATH = os.path.join(tempfile.mkdtemp(), "t.db")
db.init_db()

import mqtt_source  # noqa: E402
import server  # noqa: E402

c = server.app.test_client()
logs = []
server.log = logs.append
emitted = []
server.socketio.emit = lambda name, data=None, **k: emitted.append((name, data))


def tag(epc, **data):
    """Shaped like the example in Zebra's Tag Data Events schema."""
    return {"type": "SIMPLE", "timestamp": "2026-01-01T09:00:00.000+0000",
            "data": {"eventNum": 1, "format": "epc", "idHex": epc, **data}}


def source(**over):
    settings = {"enabled": True, "host": "broker.test", "port": 1883, "topic": "gate/tevents",
                "username": "", "password": "", "tls": False, **over}
    return mqtt_source.MqttSource(settings, server.mqtt_events, log=logs.append)


def send(src, *payloads):
    src._process([p if isinstance(p, bytes) else json.dumps(p).encode() for p in payloads])


# --- HTTP and MQTT give the same result for the same events
gate = db.add_location("Gate 1", "GATE")
home = db.add_location("Warehouse", "WAREHOUSE")
db.set_reader_location(gate)
for e in ("AA01", "AA02"):
    db.register_asset(e, "Laptop", "Laptop", home)
oid = db.create_order("DO-1", "OUT")
db.add_line(oid, "CATEGORY", 2, "Laptop")
db.set_active_order(oid)
assert c.post("/rfid", json=[tag("AA01", antenna=2, peakRssi=-50)]).get_json() == {
    "status": "ok", "stored": 1, "gpi": 0, "heartbeat": False, "ignored": 0}
assert db.evaluate_order(oid)["summary"]["progress_pct"] == 50
m = source()
emitted.clear()
send(m, tag("AA02", antenna=2, peakRssi=-50))
assert db.evaluate_order(oid)["summary"]["progress_pct"] == 100, "MQTT reads count against the order"
assert {"live_update", "tag_events", "order_update"} <= {n for n, _ in emitted}, emitted
a, b = (db.query_events(epc=e)[0] for e in ("AA01", "AA02"))
assert all(a[k] == b[k] for k in ("antenna", "rssi", "direction", "result", "order_id", "location_id"))
assert server.live_snapshot()["unique"] == 2
assert c.get("/api/state").get_json()["reader"]["last_post"]["source"] == "MQTT"

# --- payload shapes: array, missing antenna and RSSI, DIRECTIONALITY mode, GPI
send(m, [tag("AA03"), tag("AA04")], {"type": "DIRECTIONALITY", "timestamp": "t", "data": {
    "eventNum": 1, "tagId": "aa05", "state": "TIMED_OUT", "zone": 1, "direction": "OUT"}})
assert {e["epc"] for e in db.query_events()} == {"AA01", "AA02", "AA03", "AA04", "AA05"}
assert db.query_events(epc="AA05")[0]["direction"] == "Out"
emitted.clear()
send(m, {"type": "gpi", "timestamp": "t", "component": "RG", "eventNum": 1, "data": {"pin": 1, "state": "HIGH"}})
assert emitted[0][0] == "gpi_event" and emitted[0][1]["pin"] == 1

# --- Bluetooth (FXR60, FXR90): same channel, shown live, never stored as a tag read
def ble(address, kind="GENERIC_BLE", **data):
    return {"type": "BLE_DATA", "timestamp": "t", "eventNum": 1, "data": {
        "Address": address, "Alias": address.replace(":", "-"), "RSSI": -53, "beaconType": kind, **data}}


stored_before = len(db.query_events(limit=1000))
m = source()
m._connected = True
send(m, ble("AA:BB:CC:00:00:01"), ble("AA:BB:CC:00:00:01"), ble("AA:BB:CC:00:00:02", "IBEACON", Alias="Desk", iBeacon={
    "uuid": "U-1", "major": 1, "minor": 0, "txPower": -59}), {"type": "BLE_DATA", "data": {"Address": 5}})
assert m.status()["state"] == "tags" and "Bluetooth arriving: 3" in m.status()["text"], m.status()
B = server.live_snapshot()["ble"]
assert B["unique"] == 2 and [d["reads"] for d in B["devices"]] == [1, 2], B
assert B["devices"][0]["name"] == "Desk" and B["devices"][0]["detail"] == "uuid U-1, major 1, minor 0"
assert B["devices"][1]["name"] == "" and B["devices"][1]["kind"] == "Device"
assert c.post("/rfid", json=[ble("AA:BB:CC:00:00:03")]).get_json()["ignored"] == 0, "HTTP too"
assert len(db.query_events(limit=1000)) == stored_before
for i in range(server.BLE_MAX + 5):
    server.live_note_ble({"address": str(i), "rssi": None, "beacon": False})
assert server.live_snapshot()["ble"]["unique"] == server.BLE_MAX
server.live_reset()
assert server.live_snapshot()["ble"]["unique"] == 0
for epc in ("F1", "F2", "F1"):
    server.handle_events([tag(epc)], "test")
    server.handle_events([ble(epc)], "test")
L = server.live_snapshot()
assert [t["epc"] for t in L["tags"]] == ["F2", "F1"] == [d["address"] for d in L["ble"]["devices"]], "rows keep their place"
server.live_reset()

# --- malformed messages and values are skipped, the good ones beside them are kept
logs.clear()
m = source()
send(m, b"not json SECRETPAYLOAD", b"\xff\xfe\x00", b"", b"5", b"[1]", b'{"data":{"idHex":"BB09","peakRssi":NaN}}',
     b"[" * 100000, tag("BB01"))
assert m.status()["malformed"] == 7 and m.status()["tags"] == 1, m.status()
assert db.query_events(epc="BB01") and not db.query_events(epc="BB09")
send(m, tag("BB02", antenna=10 ** 30), tag("BB03", peakRssi="nan"), tag({"x": 1}),
     {"event_type": "HEARTBEAT", "reader_info": "x"}, tag("BB04"))
assert [bool(db.query_events(epc=e)) for e in ("BB02", "BB03", "BB04")] == [False, False, True]
assert not any("SECRETPAYLOAD" in x for x in logs), "payloads are not logged"
assert c.post("/rfid", data="not json").status_code == 400, "HTTP still answers 400"

# --- status line
assert source(enabled=False).status()["state"] == "off"
m = source()
assert m.status()["state"] == "disconnected"
m._set_disconnected("connection refused")
assert "Not connected to the broker: connection refused" in m.status()["text"]
m._connected = True
st = m.status()
assert st["state"] == "waiting" and "no message yet on gate/tevents" in st["text"] and "antenna ports" in st["text"]
send(m, {"type": "heartbeat", "data": {"system": {"hostname": "PRIVATEHOST"}}})
st = m.status()
assert st["state"] == "no_tags" and "enabled antenna ports match the port with the cable" in st["text"], st
assert not any("PRIVATEHOST" in x for x in logs)
send(m, tag("CC01"), tag("CC01"))
st = m.status()
assert st["state"] == "tags" and st["tags"] == 2 and st["last_tag_ts"] and "2 reads" in st["text"], st
assert server.zebra_heartbeat_info({"data": {"system": {"uptime": "1D1H2M3S"}}})["uptime"] == 90123
assert server.handle_events([{"type": "heartbeat", "data": {"system": {"uptime": "bad"}}}], "test")["heartbeat"] is True
beat = json.dumps({"type": "heartbeat", "data": {"system": {"uptime": "0D0H1M0S"}}}).encode()
m = source(events_topic="gate/mevents")
m._connected = True
m._process([("gate/mevents", beat)])
st = m.status()
assert st["state"] == "waiting" and st["messages"] == 0 and "Heartbeat at" in st["text"], "heartbeats are not tag messages"
send(m, tag("CC02"))
assert m.status()["state"] == "tags" and "Heartbeat at" in m.status()["text"]
m._on_message(None, None, SimpleNamespace(retain=True, payload=b"{}"))
assert m._queue.empty(), "retained copies are not reads"

# --- settings API: off by default, password never returned or logged
saved_error, mqtt_source.LIBRARY_ERROR = mqtt_source.LIBRARY_ERROR, "the paho-mqtt package is not installed"
r = c.get("/api/mqtt").get_json()
assert r["settings"]["enabled"] is False and r["status"]["state"] == "off"
good = {"enabled": True, "host": "broker.test", "port": 1883, "topic": "t", "username": "u", "password": "hunter2secret"}
for bad in ({"port": 0}, {"port": "x"}, {"host": ""}, {"topic": " "}):
    assert c.post("/api/mqtt", json={**good, **bad}).status_code == 400, bad
emitted.clear()
r = c.post("/api/mqtt", json=good)
assert r.status_code == 200 and r.get_json()["settings"]["has_password"] is True
assert "not installed" in r.get_json()["status"]["text"], "a missing library is a status, not a crash"
everything = r.get_data(as_text=True) + c.get("/api/mqtt").get_data(as_text=True) + \
    c.get("/api/state").get_data(as_text=True) + c.get("/api/settings").get_data(as_text=True) + repr(emitted) + repr(logs)
assert "hunter2secret" not in everything
assert c.post("/api/mqtt", json={**good, "password": ""}).status_code == 200
assert server.mqtt_settings()["password"] == "hunter2secret", "blank keeps the saved password"
assert c.post("/api/mqtt", json={**good, "password": "", "host": "other.test"}).status_code == 400, "not sent elsewhere"
assert c.post("/api/mqtt", json={**good, "username": "", "password": ""}).get_json()["settings"]["has_password"] is False
assert c.post("/rfid", json=[tag("DD01")]).get_json()["stored"] == 1, "HTTP works while MQTT is down"
c.post("/api/mqtt", json={"enabled": False})
mqtt_source.LIBRARY_ERROR = saved_error

# --- HTTP and MQTT at the same time: no lost or double reads
server.live_reset()
errors = []


def run(fn):
    try:
        for i in range(40):
            fn([tag(f"EE{i:02X}")])
            server.live_snapshot()
    except Exception as e:
        errors.append(e)


threads = [threading.Thread(target=run, args=(f,)) for f in
           (server.mqtt_events, lambda ev: server.app.test_client().post("/rfid", json=ev)) * 2]
t0 = time.time()
[t.start() for t in threads]
[t.join() for t in threads]
assert not errors, errors
assert server.live_snapshot()["total_reads"] == 160 and server.live_snapshot()["unique"] == 40
assert len(db.query_events(epc="EE", limit=1000)) == 40, "each tag stored once"
print(f"all mqtt tests passed (160 concurrent reads in {time.time() - t0:.1f}s)")
