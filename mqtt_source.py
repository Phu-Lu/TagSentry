"""MQTT input: subscribes to a reader's tag data topic and hands events to the server.

One MqttSource is one connection with fixed settings. To change settings, stop it and create a new one.
It runs on its own threads, so a missing library or a dead broker never affects the web app or HTTP /rfid.

Payload format (Zebra IoT Connector, "Tag Data Events" schema): {"type", "timestamp", "data": {...}}, sent as one
object, or as an array when batching is on. data has idHex, plus optional antenna and peakRssi. DIRECTIONALITY mode
uses tagId instead of idHex.
"""
import json
import queue
import socket
import ssl
import threading
import time
from datetime import datetime

try:
    import paho.mqtt.client as paho
    LIBRARY_ERROR = None if hasattr(paho, "CallbackAPIVersion") else "paho-mqtt is too old. Run: pip install -U paho-mqtt"
except ImportError:
    paho = None
    LIBRARY_ERROR = "the paho-mqtt package is not installed. Run: pip install paho-mqtt"

BATCH_SEC = 0.3          # MQTT readers send one message per read; group them like an HTTP batch
QUEUE_MAX = 10000
RETRY_MAX_SEC = 30
ANSWER_SEC = 10          # how long a server may take to answer as an MQTT broker
PORT_HINT = "Check that the enabled antenna ports match the port with the cable"


def _reject_constant(name):
    raise ValueError(f"{name} is not valid JSON")


def normalize_event(event):
    """Map a DIRECTIONALITY tag event to the field names the shared handler reads. Others pass unchanged."""
    data = event.get("data")
    if isinstance(data, dict) and data.get("tagId") and not data.get("idHex"):
        direction = str(data.get("direction") or "").upper()
        data = {**data, "idHex": data["tagId"], "direction": direction if direction in ("IN", "OUT") else ""}
        return {**event, "data": data}
    return event


def parse_message(payload):
    """MQTT payload (bytes) -> list of events. Raises ValueError with a short reason if malformed."""
    try:
        data = json.loads(payload, parse_constant=_reject_constant)
    except (ValueError, RecursionError):
        raise ValueError("not valid JSON") from None
    events = data if isinstance(data, list) else [data]
    if not all(isinstance(e, dict) for e in events):
        raise ValueError("not a JSON object or an array of objects")
    return [normalize_event(e) for e in events]


def connect_reason(e):
    """Plain words for a connection error."""
    if isinstance(e, ssl.SSLError):
        return f"TLS failed ({getattr(e, 'verify_message', '') or e.reason or 'check the port and TLS setting'})"
    if isinstance(e, ConnectionRefusedError):
        return "connection refused. Check that the broker is running and the port is right"
    if isinstance(e, socket.gaierror):
        return "host name not found"
    if isinstance(e, TimeoutError):
        return "no answer from this host. Check the address and the firewall"
    return (getattr(e, "strerror", None) or str(e) or type(e).__name__).rstrip(".")


def _clock(dt):
    return dt.strftime("%H:%M:%S" if dt.date() == datetime.now().date() else "%d/%m %H:%M:%S")


class MqttSource:
    def __init__(self, settings, on_events, on_status=lambda: None, log=print):
        """settings: enabled, host, port, topic, username, password, tls, and optionally events_topic (heartbeats).
        on_events(events) returns {"tags": n, "ble": n}. on_status() is called when status() may have changed."""
        self.s = settings
        self._on_events, self._on_status, self._log = on_events, on_status, log
        self._stop = threading.Event()
        self._queue = queue.Queue(QUEUE_MAX)
        self._client = None
        self._connected = False
        self._accepted = False        # this attempt was accepted by the broker
        self._explained = False       # this attempt already has a reason for failing
        self._reason = "connecting"
        self._last_logged = None
        self._messages = self._tags = self._malformed = self._dropped = self._replies = self._ble = 0
        self._last_tag = self._last_beat = None

    # ---------------------------------------------------------- lifecycle
    def start(self):
        if not self.s["enabled"]:
            return
        if LIBRARY_ERROR:
            self._set_disconnected(LIBRARY_ERROR)
            return
        threading.Thread(target=self._connect_loop, name="mqtt-connect", daemon=True).start()
        threading.Thread(target=self._process_loop, name="mqtt-process", daemon=True).start()

    def stop(self):
        self._stop.set()
        client = self._client
        if client:
            client.disconnect()

    # ------------------------------------------------------------- status
    def status(self):
        """state: off | disconnected | waiting | no_tags | tags, and a sentence for the UI."""
        messages, tags, bad, last = self._messages, self._tags, self._malformed, self._last_tag
        if not self.s["enabled"]:
            state, text = "off", "MQTT is off."
        elif not self._connected:
            state, text = "disconnected", f"Not connected to the broker: {self._reason}."
        elif not messages:
            state = "waiting"
            text = (f"Connected to the broker, but no message yet on {self.s['topic']}. Check that the reader is started "
                    f"and publishes to this topic. {PORT_HINT}.")
        elif not tags and self._ble:
            state, text = "tags", f"Bluetooth arriving: {self._ble} messages. No RFID tags yet."
        elif not tags:
            state = "no_tags"
            text = f"Messages arriving ({messages}), but no tags. {PORT_HINT}."
            if self._replies:
                text = (f"Messages arriving ({messages}), but they are command replies, not tags. In the reader, only Tag "
                        f"Data may use {self.s['topic']}. Give every other interface its own topic.")
            if bad:
                text += f" {bad} of them could not be read as JSON."
        else:
            state, text = "tags", f"Tags arriving: {tags} read{'' if tags == 1 else 's'}, last one at {_clock(last)}."
            if self._ble:
                text += f" Bluetooth: {self._ble} messages."
        if self._last_beat and state != "disconnected":
            text += f" Heartbeat at {_clock(self._last_beat)}."
        return {"state": state, "text": text, "messages": messages, "tags": tags, "malformed": bad,
                "last_tag_ts": last.isoformat(timespec="seconds") if last else None}

    def _set_disconnected(self, reason):
        self._connected, self._reason, self._explained = False, reason, True
        if self._stop.is_set():
            return
        if reason != self._last_logged:      # a broker that stays down is logged once, not on every retry
            self._last_logged = reason
            self._log(f"MQTT not connected: {reason}")
        self._on_status()

    # --------------------------------------------------------- connection
    def _connect_loop(self):
        delay = 1
        while not self._stop.is_set():
            self._accepted = self._explained = False
            try:
                client = self._client = self._new_client()
                client.connect(self.s["host"], self.s["port"], keepalive=30)
                if self._stop.is_set():      # stop() ran while we were connecting
                    client.disconnect()
                deadline = time.monotonic() + ANSWER_SEC
                while client.loop(timeout=1) == paho.MQTT_ERR_SUCCESS:     # ends when the connection ends
                    if not self._accepted and time.monotonic() > deadline:
                        self._set_disconnected("no MQTT answer on this port. Check the port and the TLS setting")
                        client.disconnect()
                        break
            except Exception as e:           # bad host, refused, TLS... must never end this thread
                self._set_disconnected(connect_reason(e))
            if self._accepted:
                delay = 1
            self._stop.wait(delay)
            delay = min(delay * 2, RETRY_MAX_SEC)

    def _new_client(self):
        client = paho.Client(paho.CallbackAPIVersion.VERSION2)
        if self.s["username"]:
            client.username_pw_set(self.s["username"], self.s["password"] or None)
        if self.s["tls"]:
            client.tls_set()                 # verifies the broker against the CAs trusted by this PC
        client.on_connect = self._on_connect
        client.on_subscribe = self._on_subscribe
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        return client

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            self._set_disconnected(f"the broker refused the login ({reason_code})")
        else:
            topics = [self.s["topic"]] + [t for t in [self.s.get("events_topic")] if t and t != self.s["topic"]]
            client.subscribe([(t, 1) for t in topics])

    def _on_subscribe(self, client, userdata, mid, reason_codes, properties):
        if any(rc.is_failure for rc in reason_codes):
            self._set_disconnected(f"the broker does not allow this user to read {self.s['topic']}")
            client.disconnect()
            return
        if not self._tags and not self._ble:                   # do not judge the new connection by messages from the old one
            self._messages = self._malformed = self._replies = 0
        self._accepted = self._connected = True
        self._last_logged = None
        extra = f" and {self.s['events_topic']} (heartbeats)" if self.s.get("events_topic") else ""
        self._log(f"MQTT connected, listening on {self.s['topic']}{extra}")
        self._on_status()

    def _on_disconnect(self, client, userdata, flags, reason_code, properties):
        if self._connected:
            self._set_disconnected("connection lost, reconnecting")
        elif not self._explained:
            self._set_disconnected("the broker closed the connection. Check the port and the TLS setting")

    def _on_message(self, client, userdata, msg):
        if msg.retain:                       # an old copy kept by the broker, not a read happening now
            return
        try:
            self._queue.put_nowait((msg.topic, msg.payload))
        except queue.Full:
            self._dropped += 1

    # --------------------------------------------------------- processing
    def _process_loop(self):
        while not self._stop.is_set():
            try:
                payloads = [self._queue.get(timeout=1)]
            except queue.Empty:
                continue
            self._stop.wait(BATCH_SEC)
            while len(payloads) < 1000:
                try:
                    payloads.append(self._queue.get_nowait())
                except queue.Empty:
                    break
            if not self._stop.is_set():
                self._process(payloads)

    def _process(self, payloads):
        """payloads: (topic, bytes), or bytes for the tag topic. Only the tag topic counts as messages."""
        payloads = [p if isinstance(p, tuple) else (self.s["topic"], p) for p in payloads]
        tag_messages = sum(t != self.s.get("events_topic") or t == self.s["topic"] for t, _ in payloads)
        events, bad, reason = [], 0, ""
        for _, payload in payloads:
            try:
                events += parse_message(payload)
            except ValueError as e:
                bad, reason = bad + 1, str(e)
        # A reader that listens for commands on its tag topic answers its own messages, over and over.
        self._replies += sum("response" in e and "command" in e for e in events)
        tags = 0
        if events:
            try:
                result = self._on_events(events)
                tags = result["tags"]
                self._ble += result.get("ble", 0)
                if result.get("heartbeat"):
                    self._last_beat = datetime.now()
            except Exception as e:           # e.g. database locked; keep listening
                self._log(f"MQTT processing error: {type(e).__name__}")
        if tags:
            self._last_tag = datetime.now()  # before the count, so status() never sees a count without a time
            self._tags += tags
        self._malformed += bad
        self._messages += tag_messages
        if bad:
            self._log(f"MQTT: ignored {bad} malformed message(s): {reason}")
        if self._dropped:
            self._log(f"MQTT: {self._dropped} message(s) dropped, reads arrive faster than they can be stored")
            self._dropped = 0
        self._on_status()
