"""Connecting a reader over MQTT, against a fake reader. Needs no reader, broker or paho-mqtt."""
import copy
import json
import os
import tempfile

import db

db.DB_PATH = os.path.join(tempfile.mkdtemp(), "t.db")
db.init_db()

import broker  # noqa: E402
import mqtt_source  # noqa: E402
import reader_setup  # noqa: E402
import server  # noqa: E402

logs = []
server.log = logs.append
server.socketio.emit = lambda *a, **k: None
c = server.app.test_client()
IP, PW = "192.0.2.10", "readersecret"


def mqtt(host, topic, name, **options):
    return {"type": "mqtt", "name": name, "options": {"endpoint": {"hostName": host, "port": 1883, "protocol": "tcp"},
            "enableSecurity": False, "additional": {"clientId": "R1"}, "publishTopic": [topic], "subscribeTopic": [], **options}}


class Reply:
    def __init__(self, code, data=None):
        self.status_code, self._data, self.cookies = code, data, {}

    def json(self):
        if self._data is None:
            raise ValueError("no body")
        return copy.deepcopy(self._data)


class FakeReader:
    """Stands in for the requests module."""
    RequestException, ConnectTimeout = server.requests.RequestException, server.requests.ConnectTimeout

    def __init__(self):
        self.endpoints = {
            "data": {"event": {"connections": [mqtt("old.test", "old/tags", "Old"), {
                "type": "httpPost", "name": "H", "options": {"URL": "http://u:p@old.test/rfid?key=1"}}]}},
            "control": {"enableLocalRest": True, "commandResponse": {"connections": [mqtt("old.test", "old/rsp", "Old", subscribeTopic=["old/cmd"])]}},
            "management": {"event": {"connections": []}}}
        self.gateway = {
            "batching": [{"maxPayloadSizePerReport": 0, "reportingInterval": 0}],
            "retention": [{"maxEventRetentionTimeInMin": 0, "maxNumEvents": 150000, "throttle": 100}],
            "managementEventConfig": {
                "heartbeat": {"interval": 5, "fields": {"system": ["CPU"]}}, "gpiEvents": True,
                "errors": {"cpu": {"threshold": 90}, "ram": {"threshold": 90}},
                "warnings": {"cpu": {"threshold": 80}, "ram": {"threshold": 80}, "temperature": {"ambient": 75, "pa": 105}}}}
        self.mode = {"type": "SIMPLE", "antennas": [1, 3, 6], "transmitPower": [10, 20, 30]}
        self.running, self.calls, self.keeps = True, [], True
        self.ble = {"ble": {"enable": False, "scanIntervalSec": 5, "additionalFilters": {}, "protocols": {}}}
        self.logins, self.forbid_ble_config, self.hiccups = 0, False, 0
        self.scans = []      # (path, body) of every start and stop
        self.ble_runs, self.mode_error = True, False

    def post(self, url, **k):
        return Reply(404)

    def get(self, url, headers=None, **k):
        ok = headers["Authorization"] == "Basic " + server.base64.b64encode(f"admin:{PW}".encode()).decode()
        self.logins += ok        # like the FXR60: a new login ends the one before
        return Reply(200, {"message": f"eyTOKEN{self.logins}"}) if ok else Reply(401)

    def put(self, url, **k):
        return self.request("PUT", url, **k)

    def request(self, method, url, json=None, headers=None, **k):
        path = url.split(IP)[1]
        if self.hiccups and (method, path) == ("GET", "/cloud/config") and self.calls[-1:] == [("PUT", "/cloud/cloudConfig")]:
            self.hiccups -= 1
            raise self.RequestException("restarting")
        if headers["Authorization"] != f"Bearer eyTOKEN{self.logins}":
            return Reply(401, {"message": "Unauthorized access"})
        self.calls.append((method, path))
        if (method, path) == ("GET", "/cloud/ble-config"):
            return Reply(403) if self.forbid_ble_config else Reply(200, self.ble) if self.ble else Reply(404)
        if (method, path) == ("GET", "/cloud/config"):
            return Reply(200, {"READER-GATEWAY": {**copy.deepcopy(self.gateway), "endpointConfig": self.endpoints}})
        if (method, path) == ("PUT", "/cloud/config"):       # merges, like the FXR60
            new = copy.deepcopy(json["READER-GATEWAY"])
            for key in ("batching", "retention"):
                if key in new:
                    if isinstance(new[key], list):
                        return Reply(422, {"message": f"Incorrect number of {key} objects for the given endpoints"})
                    self.gateway[key] = [new.pop(key)]
            batch = self.gateway["batching"][0]
            batch["reportingInterval"] = batch["reportingInterval"] and max(500, batch["reportingInterval"])

            def merge(old, changes):
                for k, v in changes.items():
                    merge(old[k], v) if isinstance(v, dict) else old.update({k: v})
            merge(self.gateway, new)
            return Reply(200)
        if (method, path) == ("GET", "/cloud/version"):
            return Reply(200, {"model": "FXR60", "serialNumber": "S1", "readerApplication": "5.0", "radioFirmware": "2.1"})
        if (method, path) == ("GET", "/cloud/mode"):
            return Reply(200, self.mode)
        if (method, path) == ("GET", "/cloud/status"):
            on = self.ble_runs and self.running and "ble" in (((self.scans or [("", None)])[-1][1] or {}).get("scanType") or [])
            return Reply(200, {"antennas": {"1": "disconnected", "3": "disconnected", "6": "connected"},
                               "radioActivity": "active" if self.running else "inactive",
                               "ble": {"scanState": "running" if on else "stopped"}})
        if (method, path) == ("PUT", "/cloud/cloudConfig"):
            for section in ("data", "management"):     # like the FXR60
                for conn in json["endpointConfig"].get(section, {}).get("event", {}).get("connections", []):
                    if conn["type"] == "mqtt" and not isinstance(conn["options"].get("subscribeTopic"), list):
                        return Reply(422, {"message": 'invalid "subscribeTopic" JSON array expected no topic'})
            if self.keeps:
                self.endpoints = copy.deepcopy(json["endpointConfig"])
            return Reply(200)
        if (method, path) == ("PUT", "/cloud/mode"):
            if self.running or self.mode_error:
                return Reply(422, {"message": "power too high"})
            self.mode = json
            return Reply(200)
        if path == "/cloud/ble-config":
            self.ble = json
            return Reply(200)
        if json and "ble" in json["scanType"] and not self.ble:
            return Reply(400, {"message": "unsupported scanType"})
        self.scans.append((path, json))
        self.running = path == "/cloud/start"
        return Reply(200)

    def writes(self):
        return [p for m, p in self.calls if m == "PUT"]


def ask(action, code=200, **over):
    """Reader settings dialog."""
    reader.scans.clear()
    r = c.post("/api/reader/settings", json={"ip": IP, "password": PW, "action": action, **over})
    assert r.status_code == code, r.get_data(as_text=True)
    return r.get_json()


def gate(action, scan="rfid", code=200, **over):
    """Start and Stop in Gate Portal."""
    reader.scans.clear()
    r = c.post(f"/api/gate/{action}", json={"ip": IP, "password": PW, "scan": scan, **over})
    assert r.status_code == code, r.get_data(as_text=True)
    return r.get_json()


def tag_conns():
    return reader.endpoints["data"]["event"]["connections"]


def to_us(host="192.0.2.1", topic="tagsentry/tevents"):
    return len(tag_conns()) == 1 and reader_setup.is_mqtt_to(tag_conns()[0], host, 1883, topic)


reader = server.requests = FakeReader()
original = copy.deepcopy(reader.endpoints)
real_start_mqtt, server.start_mqtt = server.start_mqtt, lambda: None
server.time.sleep = lambda s: None
warnings, later, ready = [], [], []
server.socketio.emit = lambda name, d=None, **k: warnings.append(d["msg"]) if name == "reader_warning" \
    else ready.append(1) if name == "reader_ready" else None
server.in_background = lambda fn: fn()
server.route_ip = lambda target: "192.0.2.1"
broker.answers = lambda host, port: True
mqtt_source.LIBRARY_ERROR = None
START, STOP, BOTH = "/cloud/start", "/cloud/stop", {"scanType": ["ble", "rfid"]}

# --- reading the settings changes nothing, and shows no logins
got = ask("read")
assert got["route"]["ready"] is False and got["can_restore"] is False
assert got["route"]["now"][0] == "MQTT old.test:1883, topic old/tags" and "u:p" not in repr(got) and "key=1" not in repr(got)
assert got["antennas"] == [1, 3, 6] and got["cabled"] == [6]
assert reader.writes() == [] and server.mqtt_settings()["enabled"] is False
assert "Check the IP and password" in ask("read", 400, password="wrong")["msg"]

# --- skip_route starts the reader as it is
assert gate("start", skip_route=True)["reader"] == "started" and reader.endpoints == original and reader.writes() == [START]

# --- a broker the reader cannot reach stops everything before the reader is touched
reader.calls.clear()
broker.answers = lambda host, port: False
assert "does not accept connections" in ask("apply", 400, antennas=[6])["msg"] and reader.writes() == []
broker.answers = lambda host, port: True

# --- one Save: tags to TagSentry, other interfaces untouched, antennas written, reading started
assert ask("apply", antennas=[6]) ["status"] == "ok"
assert to_us()
control = reader.endpoints["control"]
assert control["enableLocalRest"] is True and len(control["commandResponse"]["connections"]) == 1
o = control["commandResponse"]["connections"][0]["options"]
assert o["endpoint"]["hostName"] == "192.0.2.1" and o["publishTopic"] == ["tagsentry/ctrl/rsp"], o
assert o["subscribeTopic"] == ["tagsentry/ctrl/cmds"]
assert "commandResponse" not in reader.endpoints["management"], "an unused interface stays unused"
beats = reader.endpoints["management"]["event"]["connections"]
assert len(beats) == 1 and reader_setup.mqtt_topic_to(beats[0], "192.0.2.1", 1883) == "tagsentry/mevents"
assert server.mqtt_settings()["events_topic"] == "tagsentry/mevents"
assert ask("read")["route"]["heartbeat"] is True
assert tag_conns()[0]["options"]["additional"]["clientId"] != "R1", "its own client id"
assert reader.mode == {"type": "SIMPLE", "antennas": [6], "transmitPower": [30]} and reader.running
s = server.mqtt_client_settings()
assert s["enabled"] and s["builtin"] and s["host"] == "127.0.0.1" and s["topic"] == "tagsentry/tevents"
got = ask("read")
assert got["route"]["ready"] and got["can_restore"]

# --- tags are here, but the commands still use another broker: Start leaves that, Save moves them, cloud services stay
aws = {"type": "mqtt-AWS", "name": "A", "options": {"endpoint": {"hostName": "aws.test", "port": 8883}}}
reader.endpoints["management"]["commandResponse"] = {"connections": [aws, mqtt("old.test", "old/m", "Old", subscribeTopic=["old/mc"])]}
reader.calls.clear()
assert ask("read")["route"]["commands"] == ["MQTT old.test:1883, topic old/m"] and ask("read")["route"]["ready"]
gate("start")
assert "/cloud/cloudConfig" not in reader.writes()
ask("apply", antennas=[6])
conns = reader.endpoints["management"]["commandResponse"]["connections"]
assert conns[0] == aws and conns[1]["options"]["publishTopic"] == ["tagsentry/mgmt/rsp"] and len(conns) == 2
assert ask("read")["route"]["commands"] == [] and reader_setup.mqtt_topic_to(
    reader.endpoints["management"]["event"]["connections"][0], "192.0.2.1", 1883) == "tagsentry/mevents"
reader.calls.clear()
ask("apply", antennas=[6])
assert "/cloud/cloudConfig" not in reader.writes(), "nothing left to move"

# --- the Reader page: everything is shown, logins are not
page = ask("read")
assert page["link"] == {"client_id": "tagsentry-192-0-2-10", "qos": 1, "keep_alive": 60}, page["link"]
assert [(x["what"], x["here"]) for x in page["connections"]] == [
    ("Tag data", True), ("Heartbeats", True), ("Control", True), ("Management", False), ("Management", True)]
assert page["tuning"]["heartbeat_sec"] == 5 and page["tuning"]["pa_max"] == 105 and set(page["labels"]) == set(page["tuning"])
assert reader_setup.masked({"password": "x", "keepAlive": 5, "a": [{"URL": "http://u:p@h/rfid?key=1"}], "username": "u"}) == {
    "password": "(hidden)", "keepAlive": 5, "a": [{"URL": "http://h/rfid"}], "username": "(hidden)"}
assert ask("check")["route"]["ready"] and "raw" not in ask("check")

# --- who the reader is and how it is doing
info = c.get("/api/state").get_json()["reader"]["info"]
assert info["model"] == "FXR60" and info["serial"] == "S1" and info["firmware"] == "5.0", info
server.handle_events([{"type": "heartbeat", "data": {"system": {
    "cpu": {"system": 2, "user": 40}, "ram": {"used": 21, "total": 100}, "temperature": {"ambient": 46, "pa": 49}, "hostName": "H",
    "uptime": "1D3H39M35S", "GPI": {"1": "HIGH"}, "flash": None}, "reader_gateway": {"numErrors": 4, "numWarnings": 2}}}], "MQTT")
info = c.get("/api/state").get_json()["reader"]["info"]
assert (info["cpu"], info["ram"], info["ambient"], info["pa"], info["errors"], info["heartbeat_ago"]) == (42, 21, 46, 49, 4, 0), info
assert info["gpi"] == {"1": "HIGH"} and info["model"] == "FXR60"
server.handle_events([{"type": "gpi", "data": {"pin": 2, "state": "LOW"}}, {"type": "gpi", "data": {"pin": "x", "state": "LOW"}}], "MQTT")
assert c.get("/api/state").get_json()["reader"]["info"]["gpi"] == {"1": "HIGH", "2": "LOW"}, "a GPI event shows at once"
for odd in ({}, {"cpu": 5, "ram": {"used": 1, "total": 0}, "temperature": [1], "GPI": "x"}, {"temperature": 46, "cpu": {"system": "a"}}):
    server.reader_health(odd)
# a status answer that was asked before a Stop does not bring "reading" back
gate("stop")
server.reader_status_note({"antennas": {"6": "connected"}, "radioActivity": "active"}, IP, server.state["commands"] - 1)
assert server.state["reader_status"]["radioActivity"] == "inactive"
server.reader_status_note({"antennas": {"6": "connected"}, "radioActivity": "active"}, IP, server.state["commands"])
assert server.state["reader_status"]["radioActivity"] == "active"

# --- buffer, batching, heartbeat and warnings are written without touching the connections
before = copy.deepcopy(reader.endpoints)
reader.calls.clear()
assert ask("apply", tuning={"heartbeat_sec": 9, "buffer_minutes": 30, "cpu_warning": 70, "cpu_error": 95})["notes"] == []
assert "/cloud/cloudConfig" not in reader.writes() and reader.endpoints == before
events = reader.gateway["managementEventConfig"]
assert events["heartbeat"] == {"interval": 9, "fields": {"system": ["CPU"]}} and events["warnings"]["cpu"]["threshold"] == 70
assert reader.gateway["retention"] == [{"maxEventRetentionTimeInMin": 30, "maxNumEvents": 150000, "throttle": 100}]
assert "uses 500, not 100" in ask("apply", tuning={"batch_ms": 100, "batch_bytes": 8192})["notes"][0]
reader.calls.clear()
for bad in ({"heartbeat_sec": 0}, {"cpu_warning": 96, "cpu_error": 95}, {"batch_ms": 1.5}, {"batch_ms": None}, {"nope": 1}):
    ask("apply", 400, tuning=bad)
for bad in ({"qos": 3}, {"keep_alive": True}, {"client_id": "a b"}, {"client_id": ""}, {"x": 1}):
    ask("apply", 400, link=bad)
for bad in ("a/#", " ", 5):
    ask("apply", 400, topic=bad)
assert reader.calls == [], "wrong values never reach the reader"

# --- client ID, QoS and keep alive go to every connection, survive a new topic, and so does the tuning
link = {"client_id": "demo-1", "qos": 0, "keep_alive": 30}
assert ask("apply", link=link)["connecting"] and ask("read")["link"] == link
assert ask("apply", link=link)["connecting"] is False, "nothing left to change"
assert ask("apply", topic="dock/tevents", tuning={"heartbeat_sec": 8})["connecting"] and server.mqtt_settings()["topic"] == "dock/tevents"
page = ask("read")
assert page["link"] == link and page["tuning"]["heartbeat_sec"] == 8 and page["tuning"]["batch_ms"] == 500
ours = [x for x in reader_setup.tag_connections(reader.endpoints) + reader_setup.event_connections(reader.endpoints)
        + reader_setup.command_connections(reader.endpoints) if x["type"] == "mqtt"]
assert len(ours) == 4 and all(x["options"]["additional"]["qos"] == 0 for x in ours)
assert ask("apply", topic="tagsentry/tevents", link={"client_id": "tagsentry-192-0-2-10", "qos": 1, "keep_alive": 60})["connecting"]

# --- the reader is set up by hand for another broker: its connections stay
reader.calls.clear()
tag_conns()[0]["options"]["publishTopic"] = ["by/hand"]
assert ask("apply", route=False)["connecting"] is False and "/cloud/cloudConfig" not in reader.writes()
ask("apply")

# --- another topic name: everything TagSentry set up follows it, and Undo still knows the original
kept = server.reader_backup(IP)
def names():
    e = reader.endpoints
    return [x["options"]["publishTopic"][0] for x in reader_setup.tag_connections(e) + reader_setup.event_connections(e)
            + reader_setup.command_connections(e) if x["type"] == "mqtt"]
for name in ("fxr60", "tagsentry"):
    c.post("/api/mqtt", json={"enabled": True, "builtin": True, "topic": f"{name}/tevents"})
    assert gate("start")["set_up"]
    assert names() == [f"{name}/{x}" for x in ("tevents", "mevents", "ctrl/rsp", "mgmt/rsp")], names()
    assert server.mqtt_settings()["events_topic"] == f"{name}/mevents"
assert server.reader_backup(IP) == kept
# only the tag topic was renamed, as an older TagSentry did: Start puts the other names right, once
tag_conns()[0]["options"]["publishTopic"] = ["fxr60/tevents"]
c.post("/api/mqtt", json={"enabled": True, "builtin": True, "topic": "fxr60/tevents"})
assert names()[1:] == ["tagsentry/mevents", "tagsentry/ctrl/rsp", "tagsentry/mgmt/rsp"]
assert gate("start")["set_up"] and names() == ["fxr60/tevents", "fxr60/mevents", "fxr60/ctrl/rsp", "fxr60/mgmt/rsp"]
assert server.mqtt_settings()["events_topic"] == "fxr60/mevents"
reader.calls.clear()
assert not gate("start")["set_up"] and "/cloud/cloudConfig" not in reader.writes()
c.post("/api/mqtt", json={"enabled": True, "builtin": True, "topic": "tagsentry/tevents"})
gate("start")
assert server.reader_backup(IP) == kept

# --- the login is kept, and renewed when another program logs in
before = reader.logins
ask("read")
assert reader.logins == before
reader.logins += 1
assert ask("apply", antennas=[6], scan="both") ["status"] == "ok" and reader.logins == before + 2
assert server.state["reader_status"]["ble"] == "running"
gate("stop")
assert server.state["reader_status"]["ble"] == "stopped" and not reader.running
bounds = '"set_mode" Failed. value provided for "transmitPower" is out of bounds. Must be between 0.000000 and 23.200000.'
assert server.reader_reason(Reply(422, {"message": bounds})) == ": transmit power must be between 0 and 23.2 dBm on this reader"

# --- tags already here but no heartbeats: Start leaves the reader alone, Save adds them
reader.endpoints["management"]["event"]["connections"] = []
reader.calls.clear()
assert ask("read")["route"] == {**ask("read")["route"], "ready": True, "heartbeat": False}
assert gate("start")["status"] == "ok" and reader.writes() == [START]
ask("apply", antennas=[6])
assert reader.endpoints["management"]["event"]["connections"] and ask("read")["route"]["heartbeat"]
reader.endpoints["management"]["event"]["connections"] = [mqtt("192.0.2.1", "fxr/mev", "Zebra")]
ask("read") and gate("start")
assert server.mqtt_settings()["events_topic"] == "fxr/mev", "heartbeats the reader already sends here are picked up"
assert reader_setup.events_topic_for("fxr60/tevents") == "fxr60/mevents" and reader_setup.events_topic_for("t") == "t/mevents"

# --- Start afterwards only starts
reader.calls.clear()
got = gate("start")
assert got["status"] == "ok" and not got["set_up"] and reader.writes() == [START]

# --- this PC gets another address: Start offers the fix, the original settings stay saved
server.route_ip = lambda target: "192.0.2.2"
got = gate("start")
assert got["set_up"] and got["reader"] == "started" and to_us("192.0.2.2"), "Start sets the reader up by itself"

# --- undo
assert ask("restore", 400, ip="192.0.2.99")["msg"].startswith("No earlier settings")
ask("restore")
assert reader.endpoints == original and ask("read")["can_restore"] is False

# --- tags that already arrive by HTTP, or through the user's own broker, are left alone
saved = {k: server.mqtt_settings()[k] for k in ("enabled", "builtin", "host", "topic")}
reader.endpoints["data"]["event"]["connections"] = [
    {"type": "httpPost", "options": {"URL": "http://192.0.2.2/rfid"}}, mqtt("old.test", "old/tags", "Old")]
reader.calls.clear()
assert ask("read")["route"]["ready"] and gate("start")["status"] == "ok" and reader.writes() == [START]
tag_conns().append(mqtt("192.0.2.2", "tagsentry/tevents", "X"))
assert ask("read")["route"] == {**ask("read")["route"], "ready": False, "twice": True}
c.post("/api/mqtt", json={"enabled": True, "builtin": False, "host": "b.test", "topic": "t"})
reader.endpoints["data"]["event"]["connections"] = [mqtt("b.test", "t", "Own")]
assert gate("start")["status"] == "ok" and server.mqtt_settings()["builtin"] is False
tag_conns()[0]["options"]["publishTopic"] = ["other"]       # wrong topic, but the user chose this broker: only start
reader.calls.clear()
assert not gate("start")["set_up"] and reader.writes() == [START] and server.mqtt_settings()["builtin"] is False
for bad in ("http://192.0.2.2:bad/rfid", "https://192.0.2.2/rfid", "http://192.0.2.2/other", None):
    assert not reader_setup.is_post_to({"type": "httpPost", "options": {"URL": bad}}, "192.0.2.2", 80)

# --- refuse to write back a masked password, and notice a reader that ignores the change
reader.endpoints = copy.deepcopy(original)
reader.endpoints["control"]["commandResponse"]["connections"][0]["options"]["basicAuthentication"] = {
    "username": "u", "password": "****"}
reader.calls.clear()
assert "hides a password" in ask("apply", 400)["msg"] and reader.writes() == []
reader.endpoints = copy.deepcopy(original)
reader.keeps = False
warnings.clear()
ask("apply")
assert len(warnings) == 1 and "did not keep them" in warnings[0]
reader.keeps = True
ask("apply")

# --- new settings: the answer comes at once, the start follows when the reader is back, unless someone pressed Stop
server.in_background = later.append
for stop in (False, True):
    reader.endpoints = copy.deepcopy(original)
    ready.clear()
    assert ask("apply") == {"status": "ok", "connecting": True}
    assert reader.writes()[-1] == "/cloud/cloudConfig" and not ready and reader.scans == []
    reader.calls.clear()
    assert "still connecting" in ask("read", 400)["msg"] and "still connecting" in gate("start", code=400)["msg"]
    assert reader.calls == [], "a busy reader is left alone"
    if stop:
        gate("stop")
    later.pop(0)()
    assert bool(ready) is not stop and (START in [p for p, _ in reader.scans]) is not stop
    later.clear()
server.in_background = lambda fn: fn()

# --- a reader that drops its connections while it applies the change is asked again
reader.endpoints = copy.deepcopy(original)
real_sleep, reader_setup.time.sleep = reader_setup.time.sleep, lambda s: None
reader.hiccups = 2
assert ask("apply") ["status"] == "ok" and reader.hiccups == 0 and tag_conns()[0]["name"] == "TagSentry"
reader_setup.time.sleep = real_sleep

# --- scan type: RFID alone sends no body (older readers); Bluetooth is turned on first
reader.ble["ble"]["enable"] = False
gate("start", "rfid")
assert reader.scans == [(START, None)] and reader.ble["ble"]["enable"] is False
gate("start", "both")
assert reader.ble["ble"] == {"enable": True, "scanIntervalSec": 5, "additionalFilters": {}, "protocols": {}}
assert reader.scans == [(STOP, BOTH), (START, BOTH)]
gate("start", "rfid")
assert reader.scans == [(STOP, BOTH), (START, None)], "Bluetooth started earlier is stopped"
gate("start", "ble")
assert reader.scans[-1] == (START, {"scanType": ["ble"]})
gate("stop", "rfid")
assert reader.scans == [(STOP, BOTH)]
gate("stop", "rfid")
assert reader.scans == [(STOP, None)]
assert "scan type" in gate("start", "wifi", 400)["msg"]

# --- reader settings: read, then write antennas, power and scan type in one step


reader.mode = {"type": "INVENTORY", "antennas": [1, 6], "transmitPower": [17, 17], "other": 1}
got = ask("read")
assert (got["ports"], got["cabled"], got["antennas"], got["power"], got["editable"]) == ([1, 3, 6], [6], [1, 6], 17, True)
assert reader.scans == []
assert ask("apply", antennas=[6], power=24, scan="both") ["status"] == "ok"
assert reader.mode == {"type": "INVENTORY", "antennas": [6], "transmitPower": 24, "other": 1}
assert reader.scans[0][0] == STOP and reader.scans[-1] == (START, BOTH) and reader.running
before = copy.deepcopy(reader.mode)
for bad in ({"antennas": []}, {"antennas": [9]}, {"antennas": ["6"]}, {"power": 99}, {"power": "x"}, {"scan": "wifi"}):
    ask(code=400, **{"action": "apply", "antennas": [6], "power": 24, **bad})
assert reader.mode == before and reader.scans == []
reader.mode_error = True
assert "power too high" in ask("apply", 400, antennas=[6], power=30)["msg"]
assert reader.running and reader.mode == before, "reads on with the old settings"
reader.mode_error, reader.ble_runs = False, False
warnings.clear()
ask("apply", antennas=[6], power=24, scan="both")
assert len(warnings) == 1 and "Bluetooth is not running" in warnings[0]
server.in_background = later.append         # the check runs after the answer; a Stop in between makes it pointless
warnings.clear()
ask("apply", antennas=[6], power=24, scan="both")
gate("stop", "both")
later.pop()()
assert warnings == []
reader.calls.clear()
ask("apply", antennas=[6], power=24, scan="both")
assert ("GET", "/cloud/status") not in reader.calls, "the slow request is not waited for"
ask("read")
assert ("GET", "/cloud/status") not in reader.calls
server.state["ports"] = (IP, 0, server.state["ports"][2])
ask("read")
assert ("GET", "/cloud/status") in reader.calls, "an old answer is not used for the cable dots"
server.in_background = lambda fn: fn()
reader.mode = {"type": "DIRECTIONALITY", "antennas": [1]}
assert ask("read")["editable"] is False
ask("apply", antennas=[6], scan="rfid")
assert reader.mode["antennas"] == [1]

on = copy.deepcopy(reader.ble)
reader.forbid_ble_config = True     # the FXR60 answered a REST read of its Bluetooth settings with an error
assert gate("start", "both")["reader"] == "started" and reader.scans[-1] == (START, BOTH)
reader.forbid_ble_config, reader.ble = False, None
assert "refused to start Bluetooth scanning (code 400): unsupported scanType" in gate("start", "both", 400)["msg"]
reader.ble = on

T = c.get("/api/reader/timings").get_json()
assert any(t["what"] == "PUT /cloud/start" for t in T) and all(t["seconds"] >= 0 for t in T)
assert PW not in repr(T) and IP not in repr(T)
assert PW not in repr(logs) and "eyTOKEN" not in repr(logs), "no logins in the log"

# --- antennas
move = reader_setup.with_antennas
assert move({"antennas": [2], "transmitPower": 17}, [6]) == {"antennas": [6], "transmitPower": 17}
assert move({"antennas": [1, 2], "query": [{"a": 1}, {"a": 2}]}, [2, 6])["query"] == [{"a": 2}, {"a": 1}]

# --- settings: the built-in broker needs no host; a saved outside broker stays saved
r = c.post("/api/mqtt", json={"enabled": True, "builtin": False, "host": "b.test", "topic": "t", "username": "u",
                              "password": "pw"})
assert r.status_code == 200 and server.mqtt_client_settings()["host"] == "b.test"
c.post("/api/mqtt", json={"enabled": True, "builtin": True})
s = server.mqtt_client_settings()
assert s["host"] == "127.0.0.1" and s["password"] == "" and server.mqtt_settings()["host"] == "b.test"

# --- a missing Mosquitto is a status, not a crash
broker.answers, broker.find_exe = (lambda host, port: False), (lambda: None)
b = broker.Broker(1, logs.append)
b.ensure()
assert "winget install" in b.error
b.stop()

# --- a reader answering its own messages is explained
m = mqtt_source.MqttSource({**s, "topic": "x"}, lambda e: {"tags": 0}, log=logs.append)
m._connected = True
m._process([json.dumps({"command": "", "response": "failure", "payload": {}}).encode()])
assert "only Tag Data may use x" in m.status()["text"]
print("all reader setup tests passed")
