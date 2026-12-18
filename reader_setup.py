"""Points a Zebra reader's tag data at TagSentry's broker through the reader's local REST API.

Tag Data and Management Events (heartbeats) are replaced. So are Control and Management, but only where they use another
MQTT broker: a reader left half on a broker that is gone keeps looking for it. Cloud services are left alone.
`call(method, path, json=None)` does one REST request and returns the parsed body, or raises ValueError.
API reference: https://zebradevs.github.io/rfid-ziotc-docs/api_ref/local_rest/index.html
"""
import copy
import time
from urllib.parse import urlsplit

NAME = "TagSentry"


def read_gateway(call, **options):
    """The reader's connection settings: endpointConfig, batching, retention, managementEventConfig."""
    config = call("GET", "/cloud/config", **options)
    gateway = config.get("READER-GATEWAY") if isinstance(config, dict) else None
    if not isinstance(gateway, dict) or not isinstance(gateway.get("endpointConfig"), dict):
        raise ValueError("This reader did not return its endpoint settings. Set up MQTT on the reader's own web page")
    return gateway


def read_endpoints(call, **options):
    return read_gateway(call, **options)["endpointConfig"]


def tag_connections(endpoints):
    return (((endpoints.get("data") or {}).get("event") or {}).get("connections")) or []


def event_connections(endpoints):
    """Management Events: heartbeats, GPI changes, warnings and errors."""
    return (((endpoints.get("management") or {}).get("event") or {}).get("connections")) or []


def command_connections(endpoints):
    """Control and Management: the reader takes commands here."""
    return [c for k in ("control", "management")
            for c in ((endpoints.get(k) or {}).get("commandResponse") or {}).get("connections") or []]


def commands_elsewhere(endpoints, host, port):
    """The command connections to another plain MQTT broker."""
    return [c for c in command_connections(endpoints) if c.get("type") == "mqtt" and _address(c) != (host, str(port))]


def commands_here(section, short, reader_ip, host, port, tag_topic, link=None):
    """A copy of "control" or "management" with its commands moved to this broker. short: ctrl or mgmt, Zebra's names.
    The section's other settings stay, such as the one that allows the local REST API."""
    answers = (section or {}).get("commandResponse") or {}
    old = answers.get("connections") or []
    base = events_topic_for(tag_topic)[:-len("mevents")] + short
    changed = any(c.get("name") == NAME and (mqtt_topic_to(c, host, port) not in (None, f"{base}/rsp")
                                             or _link_differs(c, link)) for c in old)
    if not changed and not commands_elsewhere({"control": section}, host, port):
        return section
    new = connection(reader_ip, host, port, f"{base}/rsp", "Commands from TagSentry's broker", link)
    new["options"]["subscribeTopic"] = [f"{base}/cmds"]
    keep = [c for c in old if c.get("type") != "mqtt"]
    return {**section, "commandResponse": {**answers, "connections": [*keep, new]}}


def mqtt_topic_to(conn, host, port):
    """The topic of an MQTT connection to this broker, else None."""
    topics = (conn.get("options") or {}).get("publishTopic")
    topic = topics[0] if isinstance(topics, list) and len(topics) == 1 else topics
    ok = conn.get("type") == "mqtt" and _address(conn) == (host, str(port)) and isinstance(topic, str) and topic
    return topic if ok else None


def events_topic_for(tag_topic):
    """fxr60/tevents -> fxr60/mevents, Zebra's own naming. Never the tag topic itself."""
    if tag_topic.endswith("tevents"):
        return tag_topic[:-len("tevents")] + "mevents"
    return tag_topic.rstrip("/") + "/mevents"


LINK = {"clientId": "client_id", "qos": "qos", "keepAlive": "keep_alive"}     # the reader's names and ours


def link_of(endpoints, host, port):
    """Client ID, QoS and keep alive of the tag connection, if TagSentry made it or it already comes here."""
    for c in tag_connections(endpoints):
        if c.get("type") == "mqtt" and (c.get("name") == NAME or _address(c) == (host, str(port))):
            have = (c.get("options") or {}).get("additional") or {}
            return {k: have[k] for k in LINK if k in have}
    return {}


def _link_differs(conn, link):
    have = (conn.get("options") or {}).get("additional") or {}
    return any(have.get(k) != v for k, v in (link or {}).items())


def needs_update(endpoints, host, port, tag_topic, link=None):
    """True if a connection TagSentry made earlier still has the name of another tag topic, e.g. test/mevents beside
    fxr60/tevents, or another client ID, QoS or keep alive than wanted."""
    if any(_address(c) == (host, str(port)) and _link_differs(c, link)
           for c in tag_connections(endpoints) if c.get("type") == "mqtt"):
        return True
    events = events_topic_for(tag_topic)
    base = events[:-len("mevents")]
    expected = [(event_connections(endpoints), events)] + [
        (command_connections({k: endpoints.get(k)}), f"{base}{short}/rsp")
        for k, short in (("control", "ctrl"), ("management", "mgmt"))]
    return any(c.get("name") == NAME and (mqtt_topic_to(c, host, port) not in (None, topic) or _link_differs(c, link))
               for conns, topic in expected for c in conns)


def _address(conn):
    """(host, port) of an MQTT connection. The API allows an object or a "tcp://host:port" string."""
    endpoint = (conn.get("options") or {}).get("endpoint")
    if isinstance(endpoint, dict):
        return str(endpoint.get("hostName") or ""), str(endpoint.get("port") or "")
    host, _, port = str(endpoint or "").split("://")[-1].partition(":")
    return host, port


def describe(conn):
    """Where a connection sends tags, without any login."""
    options = conn.get("options") or {}
    if str(conn.get("type", "")).startswith("mqtt"):
        topic = options.get("publishTopic")
        topic = ", ".join(map(str, topic)) if isinstance(topic, list) else topic
        return f"MQTT {':'.join(_address(conn))}, topic {topic or '-'}"
    if conn.get("type") == "httpPost":
        return f"HTTP POST {str(options.get('URL') or '').split('?')[0].split('@')[-1]}"
    return str(conn.get("type") or "unknown")


def is_mqtt_to(conn, host, port, topic):
    topics = (conn.get("options") or {}).get("publishTopic")
    return conn.get("type") == "mqtt" and _address(conn) == (host, str(port)) and topics in ([topic], topic)


def is_post_to(conn, host, port):
    """True for HTTP POST to TagSentry's own /rfid address."""
    if conn.get("type") != "httpPost":
        return False
    try:
        url = urlsplit(str((conn.get("options") or {}).get("URL") or ""))
        return (url.scheme, url.hostname, url.port or 80, url.path.rstrip("/")) == ("http", host, port, "/rfid")
    except ValueError:
        return False


def connection(reader_ip, host, port, topic, description="Tag data to TagSentry", link=None):
    """A connection of its own: another name and client id than the reader's other interfaces may use.
    link: clientId, qos, keepAlive to use instead of the usual ones."""
    return {"type": "mqtt", "name": NAME, "description": description, "options": {
        "endpoint": {"hostName": host, "port": port, "protocol": "tcp"}, "enableSecurity": False,
        "additional": {"keepAlive": 60, "cleanSession": True, "debug": False, "reconnectDelay": 1,
                       "reconnectDelayMax": 30, "clientId": f"tagsentry-{reader_ip.replace('.', '-')}", "qos": 1,
                       **(link or {})},
        "publishTopic": [topic], "subscribeTopic": []}}     # the FXR60 refuses the connection without an empty list


def _has_hidden_password(node):
    """True if the reader masks or blanks a password, so sending the settings back would break that interface."""
    if isinstance(node, dict):
        auth = node.get("basicAuthentication")
        if isinstance(auth, dict) and auth.get("username") and not str(auth.get("password") or "").strip("*"):
            return True
        return any(_has_hidden_password(v) for v in node.values())
    return isinstance(node, list) and any(_has_hidden_password(v) for v in node)


def write_sections(call, sections):
    """Replace whole sections of the endpoint settings (data, management, control) and check that the reader kept the
    connections. Everything else goes back as it was read. Returns nothing, raises ValueError."""
    send_sections(call, sections)()


def send_sections(call, sections):
    """The quick half of write_sections. Returns the slow half: a function that waits for the reader and checks."""
    before = read_endpoints(call)
    others = {k: v for k, v in before.items() if k not in sections}
    if _has_hidden_password({k: v for k, v in before.items() if k != "data"}):     # Undo could not put it back either
        raise ValueError("The reader hides a password used by another interface, so its settings cannot be written back "
                         "safely. Set the Tag Data interface on the reader's own web page")
    try:
        call("PUT", "/cloud/cloudConfig", {"endpointConfig": {**copy.deepcopy(others), **sections}})
    except ValueError as e:
        if "does not answer" not in str(e):     # it can drop its connections while it applies the change
            raise
    return lambda: _check_sections(call, before, sections)


def _check_sections(call, before, sections):
    # The FXR60 takes the settings at once, then connects again. A question in the first seconds is lost, and later ones
    # wait in line, also those given up on. So leave it alone first, then ask one question and give it time.
    time.sleep(8)
    deadline = time.time() + 50
    while True:
        try:
            after = read_endpoints(call, timeout=18)
            break
        except ValueError:
            if time.time() > deadline:
                raise
            time.sleep(1)
    for get in (tag_connections, event_connections, command_connections):
        if [describe(c) for c in get(after)] != [describe(c) for c in get({**before, **sections})]:
            raise ValueError("The reader accepted the settings but did not keep them. Check its Zebra IoT Connector page")


# ------------------------------------------------------------ what the Reader page shows
def overview(endpoints, host, port):
    """One row per interface connection: where it goes, its topics, and whether that is TagSentry's broker."""
    get = lambda section, kind: ((endpoints.get(section) or {}).get(kind) or {}).get("connections") or []  # noqa: E731
    rows = []
    for what, conns in (("Tag data", get("data", "event")), ("Heartbeats", get("management", "event")),
                        ("Control", get("control", "commandResponse")),
                        ("Management", get("management", "commandResponse"))):
        for c in conns:
            options, mqtt = c.get("options") or {}, c.get("type") == "mqtt"
            topics = lambda key: ", ".join(map(str, options.get(key) or [])) if isinstance(  # noqa: E731
                options.get(key), list) else str(options.get(key) or "")
            rows.append({"what": what, "to": ":".join(_address(c)) if mqtt else describe(c), "sends": topics("publishTopic"),
                         "listens": topics("subscribeTopic"), "here": mqtt and _address(c) == (host, str(port))})
        if not conns:
            rows.append({"what": what, "to": "", "sends": "", "listens": "", "here": None})
    return rows


def masked(node, key=""):
    """A copy without logins, for showing the settings as text."""
    if isinstance(node, dict):
        return {k: masked(v, k) for k, v in node.items()}
    if isinstance(node, list):
        return [masked(v, key) for v in node]
    name = key.lower()
    if node and not isinstance(node, bool) and name != "keepalive" and any(
            w in name for w in ("password", "username", "secret", "token", "key", "cert", "authorization")):
        return "(hidden)"
    if isinstance(node, str) and "://" in node:
        return node.split("?")[0].split("://")[0] + "://" + node.split("?")[0].split("://", 1)[1].split("@")[-1]
    return node


# ------------------------------------------------------------ buffer, batching, heartbeat, warnings
_EVENTS = "managementEventConfig"
TUNING = {   # name: (path in the reader's settings, lowest, highest, label)
    "batch_ms": (("batching", "reportingInterval"), 0, 60000, "Tag batching time (ms)"),
    "batch_bytes": (("batching", "maxPayloadSizePerReport"), 0, 256000, "Tag batch size (bytes)"),
    "buffer_events": (("retention", "maxNumEvents"), 0, 150000, "Keep at most (events)"),
    "buffer_minutes": (("retention", "maxEventRetentionTimeInMin"), 0, 10080, "Keep for (minutes)"),
    "buffer_rate": (("retention", "throttle"), 1, 10000, "Resend speed (events per second)"),
    "heartbeat_sec": ((_EVENTS, "heartbeat", "interval"), 1, 3600, "Heartbeat every (seconds)"),
    "cpu_warning": ((_EVENTS, "warnings", "cpu", "threshold"), 1, 100, "CPU warning (%)"),
    "cpu_error": ((_EVENTS, "errors", "cpu", "threshold"), 1, 100, "CPU error (%)"),
    "ram_warning": ((_EVENTS, "warnings", "ram", "threshold"), 1, 100, "RAM warning (%)"),
    "ram_error": ((_EVENTS, "errors", "ram", "threshold"), 1, 100, "RAM error (%)"),
    "ambient_max": ((_EVENTS, "warnings", "temperature", "ambient"), 1, 150, "Ambient temperature warning (C)"),
    "pa_max": ((_EVENTS, "warnings", "temperature", "pa"), 1, 150, "Power amplifier temperature warning (C)"),
}


def tuning(gateway):
    """The values this reader has. Batching and retention come as a list with one entry per tag data connection."""
    found = {}
    for name, (path, *_) in TUNING.items():
        node = gateway
        for key in path:
            node = node[0] if isinstance(node, list) and node else node
            node = node.get(key) if isinstance(node, dict) else None
        if isinstance(node, (int, float)) and not isinstance(node, bool):
            found[name] = node
    return found


def check_tuning(values):
    """The values from the page, checked. Raises ValueError with the field's label."""
    if not isinstance(values, dict) or not set(values) <= set(TUNING):
        raise ValueError("Unknown reader setting")
    for name, v in values.items():
        _, low, high, label = TUNING[name]
        if isinstance(v, bool) or not isinstance(v, int) or not low <= v <= high:
            raise ValueError(f"{label}: enter a whole number from {low} to {high}")
    for what in ("cpu", "ram"):
        if values.get(f"{what}_warning", 0) > values.get(f"{what}_error", 100):
            raise ValueError(f"The {what.upper()} warning must not be higher than the {what.upper()} error")
    return values


def write_tuning(call, wanted):
    """Write what differs. The reader keeps its connections. It can correct a value by itself (the FXR60 makes 500 ms of a
    shorter batching time), so returns a list of such corrections in plain words."""
    now = tuning(read_gateway(call))
    wanted = {k: v for k, v in wanted.items() if k in now}
    changed = {k for k in wanted if wanted[k] != now[k]}
    if not changed:
        return []
    groups = {TUNING[k][0][0] for k in changed} - {_EVENTS}       # batching and retention are written as a whole
    payload = {}
    for name, value in {**now, **wanted}.items():
        path = TUNING[name][0]
        if name in changed or path[0] in groups:
            node = payload
            for key in path[:-1]:
                node = node.setdefault(key, {})
            node[path[-1]] = value
    call("PUT", "/cloud/config", {"READER-GATEWAY": payload})
    after = tuning(read_gateway(call))
    return [f"{TUNING[k][3]}: the reader uses {after.get(k)}, not {wanted[k]}" for k in TUNING
            if k in changed and after.get(k) != wanted[k]]


# ------------------------------------------------------------ antennas
def cabled_ports(status):
    ports = status.get("antennas") if isinstance(status, dict) else None
    return sorted(int(p) for p, s in (ports or {}).items() if s == "connected" and str(p).isdigit())


def with_antennas(mode, ports):
    """A copy of the operating mode that reads on these ports, with per-antenna values moved along."""
    new, enabled = copy.deepcopy(mode), mode.get("antennas") or []
    new["antennas"] = ports
    if not enabled:
        return new
    rows = [enabled.index(p) if p in enabled else 0 for p in ports]   # a port new to the list copies the first one
    for key in ("transmitPower", "antennaStopCondition", "query", "selects"):
        values = mode.get(key)
        per_antenna = isinstance(values, list) and len(values) == len(enabled)
        if per_antenna and (key != "selects" or all(isinstance(v, list) for v in values)):
            new[key] = [copy.deepcopy(values[i]) for i in rows]
    return new


def settings(mode, status):
    """Antennas and power for the Reader page."""
    ports = sorted(int(p) for p in (status.get("antennas") or {}) if str(p).isdigit() and int(p) > 0)
    power = mode.get("transmitPower")
    if isinstance(power, list):
        power = power[0] if power and len(set(power)) == 1 else None      # None: differs per antenna
    return {"ports": ports, "cabled": cabled_ports(status), "antennas": sorted(mode.get("antennas") or ports),
            "power": power, "per_antenna_power": isinstance(mode.get("transmitPower"), list) and power is None,
            "editable": mode.get("type") != "DIRECTIONALITY" and not mode.get("beams"), "mode": mode.get("type", "")}


def apply_settings(mode, antennas, power):
    """The new operating mode, or None if nothing changes. power None keeps the current power."""
    new = mode
    if antennas is not None and (sorted(mode.get("antennas") or []) != antennas):
        new = with_antennas(new, antennas)
    now = new.get("transmitPower")
    if power is not None and any(p != power for p in (now if isinstance(now, list) else [now])):
        new = {**copy.deepcopy(new), "transmitPower": power}
    return None if new is mode else new
