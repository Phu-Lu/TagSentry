# TagSentry: RFID Gate Control

A live demo for Zebra fixed readers (FX7500, FX9600, FXR60, FXR90). It reads real tags at a gate, tells you which way they
moved (In / Out), reconciles them against an order, and warns when an asset is in the wrong place, including where it belongs.

The reader is set up from the app: enter its IP and password once, press Apply, and tags arrive. No fake data: assets are
registered on screen from real tags during the demo.

## Quick start

Needs Windows, Python 3 and a browser. Nothing loads from the internet while it runs, so a demo works offline.

1. Double-click **Add desktop icon.bat** once, then start TagSentry with its icon on the desktop. It opens in the browser by
   itself. (Without the icon: double-click `TagSentry.bat`.) The first start on a PC installs the Python packages, which
   needs the internet once. To stop, close the TagSentry window in the taskbar. By hand: `pip install -r requirements.txt`,
   then `python server.py` and open `http://localhost:7500`.
2. Open **Reader** in the menu and enter the reader's IP and admin password. They are kept in this browser.
3. Press **Apply** when asked "Send this reader to TagSentry?". The reader connects in under a minute.
4. Open **Gate Portal**, press **Start reader** and present a tag.

Allow Python and Mosquitto through the Windows firewall when asked. Another port: `TagSentry.bat --port 7600`, or set
`TAGSENTRY_PORT`. The data is in `gate_demo.db` next to the server (another place: set `GATE_DB`); it is created on the first
start, and deleting it starts fresh.

## Files

| File | What it is |
|---|---|
| `server.py` | Web server: `/rfid` receiver, REST API, reader control, live updates |
| `db.py` | Data layer (SQLite): filters, order reconciliation, dashboard queries |
| `mqtt_source.py` | Receives tags, Bluetooth, heartbeats and GPI events over MQTT |
| `broker.py`, `mosquitto/`, `tagsentry.conf` | Built-in MQTT broker (Eclipse Mosquitto, its licenses are in the folder) |
| `reader_setup.py` | Reads and writes the reader's connections and settings |
| `index.html`, `socket.io.min.js` | The whole web UI |
| `TagSentry.bat`, `Add desktop icon.bat`, `tagsentry.ico` | Start with a double-click; put the icon on the desktop |
| `test_*.py` | Tests. They use a temporary database and a simulated reader, never `gate_demo.db` or a real reader |
| `UI_LAYOUT.md` | Screen-by-screen layout |
| `Directionality_1.0.0.deb` | Data App for the reader that works out In / Out |

Run the tests after a change:

```powershell
python test_db.py
python test_server.py
python test_mqtt.py
python test_reader_setup.py
```

**Tried on a real FXR60:** set-up from the app, Start and Stop, antennas, power, RFID and Bluetooth together, heartbeats,
batching. **Only tried with a simulated reader:** other models, and a GPI pin changing while the page is open.

**Not included:** direct LLRP connection, GPO control from the PC, SKU layer, Excel import, user roles.

**Do not share `gate_demo.db`:** it holds your data and, if you use your own broker, its password unencrypted. `.gitignore`
keeps it out of git.

## Architecture

```text
Tag -> Antenna -> Zebra fixed reader
Reader RFID engine / LLRP layer
Directionality Data App (on-reader, pyziotc)  -- determines In/Out from 2x GPI
ZIOT Connector -> MQTT -> built-in broker (port 1883)  ->  mqtt_source.py
              or -> HTTP POST  ->  PC Flask app /rfid
              (tags with direction, Bluetooth, GPI events, heartbeats)
handle_events()  ->  db.ingest_tag()  ->  SQLite (gate_demo.db)
Socket.IO + REST  ->  Browser UI (Dashboard, Gate Portal, Assets, ...)
```

This demo uses Zebra IoT Connector (HTTP POST or MQTT), not a direct PC-side LLRP client.
Direction detection happens **on the reader**, inside the `Directionality` Data
App, not in the PC app and not as a plain reader config setting.

The default port is **7500** (like the FX7500). Whatever port you run on, the reader's HTTP POST URL must use the same one; the console prints it at startup.

Do not configure the same GPI trigger in both LLRP GPIO and ZIOT GPIO for this demo.

## Features

- **Dashboard**: total assets, right place / wrong place / unseen, assets in the wrong place, latest events, unregistered tags being read.
- **Gate Portal**: pick an order, Start, watch Scanned vs Expected per line with a progress bar and alerts, then Commit. Stop pauses the reader; Detach stops scanning against the order without committing.
- **Tags in range (live)** on the Gate Portal counts every read report per tag in real time, even the ones the event log skips as duplicates.
- **Assets**: direct EPC mapping (no SKU layer). Register real tags on screen (name, category, color, size, Home Location) or bulk import from CSV. Each asset can have an optional photo, shown as a thumbnail in Assets and in the Image column of the Gate Portal.
- **Locations**: warehouses, gates and departments. "Reader is placed at" simulates the reader at another gate or dept.
- **Orders**: IN or OUT orders with lines by category (count) and/or by specific EPC.
- **Reader**: live reader information, antennas, power, MQTT connection, heartbeat and batching, all from the app.
- **History**: filterable event log, CSV export, and a Movement history timeline per asset.

Screen-by-screen wireframes: see `UI_LAYOUT.md`.

## Data model (SQLite)

| Table | Purpose |
|---|---|
| `locations` | id, name, type (WAREHOUSE / GATE / DEPT) |
| `assets` | `epc` (key), name, category, color, size, home location |
| `orders`, `order_lines` | order header (IN/OUT, status) and lines (by CATEGORY with qty, or by EPC) |
| `asset_images` | optional photo per asset (JPEG/PNG/WebP, shrunk to about 320 px in the browser before upload) |
| `events` | one row per logged read: time, EPC, antenna, RSSI, direction, location, order, result |
| `settings` | min RSSI, event interval, reader location, active order |

There is no separate "current location" table. An asset's current location is its latest
event, and its Movement history is all of its events.

Asset status on the Dashboard:

| Status | Meaning |
|---|---|
| Right place | Latest event is at the asset's Home Location |
| Wrong place | Latest event is at any other location |
| Unseen | Never read yet |

## Reconciliation rules

Every distinct tag read during an order session is classified in this order:

1. EPC is not registered: `UNKNOWN`
2. EPC is on an EPC line: `MATCHED`
3. Asset category is on a category line: `MATCHED`, or `OVER` once the count passes the line's quantity
4. Anything else: `UNEXPECTED`

EPC lines are checked before category lines, so a named item is never double counted
into a category line. `OUT` orders ignore reads with direction `In`; `IN` orders ignore
`Out`. A blank direction counts for both.

Commit closes the order as `COMPLETED` (every line done, no exceptions) or `DISCREPANCY`.

With no active order, a registered tag seen away from its Home Location is logged as
`WRONG_LOCATION` and the alert shows where it belongs. A tag that matches the active order is
treated as expected movement and is not flagged.

## CSV import: bring your own template

**Assets -> Import CSV** accepts the CSV layouts you already use in other RFID apps, unchanged. Pick the file and a
**Match columns** step shows the first rows and which file column feeds each field. The guess is made from the column
names (for example `location`, `site` or `dept` become Home location; `asset_id` becomes Asset ID; `serial`, `sn` or
`serial_number` become Serial number; `tag no`, `rfid` or `epc` become EPC), and you can change any of them.

| Our field | Notes |
|---|---|
| EPC | Required, hex only. |
| Name | Required. A new tag with no name is skipped (it stays in the unregistered list). |
| Category, Color, Size | Optional. |
| Home location | Matched by name. A new name creates a location, so `Zebra Office/SaiGon` becomes one location with that exact name. |
| Asset ID, Serial number | Optional first-class fields: shown in the Assets table, searchable, exported. |
| Image (URL) | An `http(s)` link is downloaded (JPEG, PNG or WebP, up to 600 KB, 50 per import). A local path such as `C:\photos\a.jpg` cannot be read by the server and is not imported; add that photo in Edit. |
| Other columns | Any column that matches no field can be kept as a **custom field**: shown in the asset's Edit dialog and added back as a column in the Assets export. |

The mapping is remembered per column layout, so the same template needs no setup the next time. Re-importing an
existing EPC updates it; blank cells never overwrite existing values. CSV, `;` and tab delimiters and a UTF-8 BOM are
accepted. Every row is validated first: if any row is bad, nothing is imported and the dialog lists the rows to fix.

Order lines still use a fixed template (`kind, category, epc, qty`).

**Fast way to register many tags:** on the Assets page, press **Export CSV** in the "Unregistered tags" card. The file
uses our template layout with the EPCs already filled in. Fill in `name` (and optionally the rest) in Excel, then
**Import CSV**. Tags left without a name are skipped.

EPCs must be hex. Excel turns long EPCs into scientific notation (for example `3.0E+23`), so format the EPC column as
Text before saving.

Our template: `/api/templates/assets.csv` (`epc, name, category, color, size, home_location, asset_id, serial_number`) and
`/api/templates/order-lines.csv`.

## CSV export

| Where | File | Contents |
|---|---|---|
| Assets -> Unregistered tags -> Export CSV | `unregistered_tags.csv` | Tags the reader has seen that are not registered yet, in our template layout, with last RSSI, read count and last seen. |
| Assets -> Export CSV | `assets.csv` | Every registered asset: template columns, then current location, status and last seen, then any custom fields. Re-importable as is. |
| Gate Portal / Orders -> Export result | `order_<code>.csv` | One `SCANNED` row per EPC read for the order (name, category, status MATCHED / OVER / UNKNOWN / UNEXPECTED, the line it counted against, first seen, direction, antenna, RSSI, location), plus `MISSING` rows for what is still expected. |
| History -> Export CSV | `gate_events.csv` | The event log, honoring the filters on screen. |

## Event filtering

Applied in `ingest_tag()` before anything is stored:

- Reads with RSSI below `min_rssi` (default -100 dBm) are dropped.
- A tag sitting in front of the reader is not re-logged until its location, direction or
  order changes, or `event_interval_sec` (default 30 s) has passed.

## Directionality Data App (on-reader)

`Directionality` is a Python **Data App (DA)** that runs directly on the reader
via the ZIOT Connector's local app framework (`pyziotc`). It is not a mode you
toggle in the web UI. It's a package (`Directionality_1.0.0.deb`) you install.

### Install

1. Reader Web UI -> **Apps** tab -> upload `Directionality_1.0.0.deb`.
2. The app extracts to `/apps/Directionality_1.0.0/` with `config.ini`,
   `start_Directionality.sh`, `stop_Directionality.sh`.
3. Start it from the Apps tab (or `start_Directionality.sh`). Check reader
   app logs / `Log_Only_To_Console` in `config.ini` if it doesn't come up.

### How direction is actually determined (2 GPI pins, not 1)

The DA runs a small state machine driven by **two** GPI pins. If you only
wire/configure one GPI pin, direction will never resolve correctly.

```text
STATE_WAITING
  GPI1 HIGH first -> Direction = "Out", state -> WAIT_GPI2_ON, startInventory()
  GPI2 HIGH first -> Direction = "In",  state -> WAIT_GPI1_ON, startInventory()
WAIT_GPI(other)_ON
  other GPI goes HIGH -> state -> WAIT_OFF
WAIT_OFF
  both GPI1 and GPI2 back to LOW -> stopInventory(), publish tags with
  "direction" field set, clear tag buffer, state -> WAITING
```

Physically you need two sensors (e.g. two photo-eyes at the gate, triggered in
sequence depending on which way someone walks through) wired to GPI1 and GPI2.
Whichever one trips first sets the direction for that whole pass. Tags collected
between "first GPI on" and "both GPI off" get tagged with that direction and
pushed out as `MSG_OUT_DATA`. This is the JSON the Flask `/rfid` endpoint
receives, and `direction` maps straight into `normalize_direction()` in `server.py`.

### Quick test

1. Watch reader logs while manually toggling GPI1 then GPI2 (or vice versa)
   on the reader's GPIO/status page.
2. Confirm `Direction` flips to `Out` vs `In` depending on order.
3. Confirm tags read during the window show up at `/rfid` with a
   `direction` field populated (not blank).

If direction is always blank: almost always means only one GPI pin is wired
or only one is configured. Go re-check both.

## GPIO / Light Setup (reader-side, static rules)

**This is the only reliable way to drive GPO/lights from the reader.** There is
no supported way for the PC app to flip a GPO in real time over the network
(see "Why the PC can't set GPO directly" below). The reader has to react to
its own GPI on its own, via a rule you configure once in the reader Web UI
under **GPIO Config**.

Recommended default output states:

- `GPO1 = LOW`
- `GPO2 = LOW`
- `GPO3 = LOW`
- `GPO4 = LOW`
- `LED3 = OFF`

If default `GPO1 = HIGH`, the red light can stay on constantly.

Example reader-side light rule:

- Event: `GPI`
- Number: `1`
- State: `HIGH`
- Entity: `GPO1`
- State: `HIGH`
- Post Action State: `LOW`
- On: `100 ms`
- Off: `100 ms`
- Blink Duration: `1000 ms`

For first test, leave conditions unchecked. After it works, optionally add
`Radio Ongoing`.

Because the Directionality DA is already installed and using GPI1/GPI2 for
direction, keep any GPIO Config light rules on **separate, unused GPI/GPO
pins** so they don't fight over the same inputs.

## Why the PC can't set GPO directly

The `/cloud/gpo` (and `/cloud/config`, `/cloud/mode`, `/cloud/pass-through`)
endpoints are only ever called from `RestAPI.py` against
`http.client.HTTPConnection("127.0.0.1")`, i.e. they are **loopback-only**,
reachable solely by a Data App running on the reader itself. They are not
the same thing as `/cloud/start`, `/cloud/stop`, `/cloud/status`,
`/cloud/version`, which genuinely are public HTTPS endpoints with JWT auth
(that's why reader start/stop and status polling from the PC app work fine,
while every guessed `/cloud/gpo` URL variant 404s).

So the app does not try to guess GPO endpoints over the network: that call is
guaranteed to fail by design. If real-time PC-triggered GPO is needed later, it
has to be a Data App on the reader (calling `setGPO`/`setFastGPO` locally), not a
remote REST call. Treat that as a separate project so it doesn't collide with
the running Directionality app.

For a reliable demo light:

- Use the reader-side GPIO Config rule above for the physical light.
- Use the PC app UI for alerts (visual/audio in the browser, not a physical GPO).
- If the light must follow app logic exactly (order exceptions, wrong location,
  not just raw GPI), use a PC-controlled USB or network relay instead of reader GPO.

## Connecting the reader

MQTT from the Reader page is the easy way (Option 2). HTTP POST needs the PC's IP typed in again whenever it changes.

### Option 1: HTTP POST

In reader Web UI, configure:

- `Tag Data Interface 1`: HTTP POST
- URL: `http://<PC_IP>:7500/rfid`
- Data format: JSON
- `Management Events Interface`: HTTP POST
- URL: `http://<PC_IP>:7500/rfid`
- Format: JSON if available

Management Events are needed if the app should show raw GPI status.

### Option 2: MQTT

Point each reader's tag data at **either** HTTP or MQTT. With both, every read is counted twice in "Tags in range" (the
event log still skips the repeat).

#### The quick way: the Reader page

Open **Reader** in the menu and enter the reader's IP and admin password once. If the reader sends its tags to another
program, TagSentry asks **"Send this reader to TagSentry?"**, on this page and when the app is opened. Apply does the rest.

The page has everything about the reader in one place:

| Part | What it sets |
|---|---|
| Reader information | Reading or stopped, last heartbeat, model, serial number, firmware, temperature, CPU, memory, power, and a box per GPI and GPO pin (green: HIGH; a ring marks one that just changed). Follows the heartbeats; a GPI change shows at once |
| Reading | Antennas (a dot marks a connected cable), transmit power, scan type |
| MQTT connection | Tag data topic, client ID, QoS, keep alive. The other topics follow the tag data topic |
| Where the reader sends its data now | Read only: broker and topics of the four interfaces, as the reader reports them |
| Heartbeat and warnings | Heartbeat interval; CPU, RAM and temperature limits |
| Batching and offline buffer | Batching time and size; how many tags the reader keeps while the network is down |
| All connection settings as JSON | Read only, logins hidden |

A change to the connection makes the reader connect again (under a minute). The last two groups of numbers do not. If the
reader corrects a value, a message says so: the FXR60 makes 500 ms of a shorter batching time. **Save and start** does
everything in one go:

1. If tags or heartbeats do not reach TagSentry yet, it starts the built-in broker (Mosquitto, port 1883) and points the
   reader's **Tag Data** and **Management Events** interfaces at it (topics `tagsentry/tevents` and `tagsentry/mevents`).
   Control and Management move too if they use another MQTT broker (for example, left by another tool); unused ones stay
   unused and cloud services stay as they are. The old settings are saved, and **Undo set-up** on the same page puts them back
   (the latest changed reader only; antennas and power are not undone). A reader that already sends to TagSentry, by
   HTTP, the built-in broker or your own broker, is left as it is. So a new reader needs nothing on its own web page.
2. Writes the antennas and power. If the reader refuses a value, it goes on reading with the old ones and the page says why.
3. Starts reading. After new tag data settings the reader needs some seconds to connect again (up to about 40 seconds on an
   FXR60), so the app does not wait: a message tells when it reads.

**Start reader** checks the same thing first. A reader whose tags go somewhere else, a new one for example, is set up the
same way by itself (tags and heartbeats), then started; a message says so, and Undo set-up is on the Reader page. A reader that
already sends tags to TagSentry is only started, and the Reader page shows "No heartbeat" if heartbeats are missing.

The page shows the step it is on and the seconds so far. If something is slow, `http://localhost:7500/api/reader/timings` lists
how long the reader took for each request (the FXR60 needs over 4 seconds just to report its status).

**A new reader, step by step:** connect it to the network and plug in the antenna, open TagSentry, enter the reader's IP and
password once (Reader page), press Apply. Nothing on the reader's own web page.

Heartbeats come every few seconds, also while the reader is not reading, so TagSentry knows the reader is alive. The
MQTT status line shows the last one. If Management Events already go to the same broker, TagSentry finds the topic itself.

Mosquitto comes with the app, in the `mosquitto` folder. Without that folder, install it with
`winget install EclipseFoundation.Mosquitto`. Allow it through the Windows firewall when asked. If any broker already
runs on port 1883, TagSentry uses that one. The Mosquitto Windows service only accepts this PC by default, so stop it.

The built-in broker has **no password**: anyone on the same network can read the tags, and can send commands to a reader
whose Control or Management uses it. Use it on demo networks only.
If this PC gets another IP address, press Start reader and accept the fix.

The FXR60 keeps one login at a time. If another program or the reader's web page logs in, TagSentry logs in again by itself,
which ends the other login.

#### By hand, or with your own broker

To run Mosquitto yourself, start it with `mosquitto -c tagsentry.conf -v` and this `tagsentry.conf` (no login either):

```text
listener 1883
allow_anonymous true
```

1. Reader Web UI -> **Communication -> Zebra IoT Connector -> Configuration** -> **Add Endpoint**, type **MQTT**.
2. Fill in the broker's server address and port, protocol TCP (or TLS), a client ID that no other device uses, and
   the login if the broker needs one. `localhost` would mean the reader itself, so use the broker PC's IP.
3. Under Topics, note the **tag events** topic, for example `fxr60/tevents`. Click Add.
4. Select this endpoint for **Tag Data Interface** and click Update. Then connect on the **Connection** page and
   start reading. Give **every interface its own topic** (tag events, management events, command and response of
   Management and Control). With one topic for all, the reader answers its own messages in an endless loop.
5. TagSentry -> Reader -> **Use your own broker**: tick "Receive reads from an MQTT broker", enter the broker
   host, port and **exactly the same topic**, and Save. The dialog stays open so you can watch the status line.
   With the built-in broker, Save also sets the topic on the reader you connected before, and starts it.

Menu names can differ a little between reader models and firmware. The broker PC's firewall must allow the port.

| Status line | What to check |
|---|---|
| Not connected to the broker: (reason) | Broker address, port, login, TLS. TagSentry keeps retrying by itself. |
| Connected, but no message yet | The reader is connected and started, the topic is identical (case and leading `/` count), and the antenna ports (below). |
| Messages arriving, but no tags | The antenna ports, or the topic carries something other than tag data. |
| Messages arriving, but they are command replies | Several reader interfaces share one topic. Give each its own. |
| Tags arriving | Working. Shows the read count since MQTT was last started and the time of the last read. |

**Antenna ports:** the ports enabled in the reader must include the port the cable is plugged into. With the cable on
port 2 and only ports 1, 3 and 6 enabled, MQTT is connected and nothing is ever read.

Good to know:

- With only the tag data topic, a reader that sees no tags sends nothing, so the line stays at "no message yet". For
  heartbeats and GPI events, select the same endpoint for Management Events Interface too, with its own topic, and press
  Save on the Reader page once: TagSentry finds that topic and listens to it.
- The payload is Zebra's Tag Data Events JSON, one object or an array. Antenna and RSSI are optional in it: without them
  TagSentry records antenna 1 and RSSI 0, so include both in the reader's tag metadata.
- Native DIRECTIONALITY mode messages (`tagId`) are accepted over MQTT only. Retained messages are ignored.
- TLS verifies the broker's certificate. For a private CA, install it in the Windows trusted root store first.
- The password is stored unencrypted in `gate_demo.db`. It is never logged or returned by the API, but do not share
  the database file.

### Bluetooth (FXR60 and FXR90 only)

These readers can also scan Bluetooth Low Energy. In Gate Portal, choose the scan type next to **Start reader** (RFID, RFID and
Bluetooth, or Bluetooth) and press Start reader. While the reader is reading, choosing another type changes it at once. TagSentry turns Bluetooth on in the
reader if it is off, then asks the reader whether it is really scanning. Needs reader firmware 4.0.11 or later. Keep "RFID" for
other readers.

The live view has two tabs, **RFID** and **Bluetooth**; a green dot means the reader is scanning that type. Any device that
advertises shows up, including phones, watches and headsets; tick **Beacons only** to hide those. Phones change their address
often, so one phone can appear as several devices. Bluetooth is not saved, and does not count for assets, orders or alerts.

Bluetooth data (`"type": "BLE_DATA"`) uses the Tag Data interface, so it arrives over the same MQTT topic or HTTP URL as tags.

Tried with a real FXR60: RFID and Bluetooth at the same time. iBeacon, AltBeacon and Eddystone only with sample messages.

## Troubleshooting

### App Shows GPI Waiting

If UI shows:

```text
GPI 1 Waiting
GPI 2 Waiting
```

Check:

1. Management Events go to TagSentry: the Reader page shows a recent heartbeat.
2. With HTTP POST, the URL is `http://<PC_IP>:7500/rfid`.
3. GPI physically changes in reader GPIO/status page.
4. Sensor has correct power and wiring.
5. Both GPI1 and GPI2 are wired and configured. Directionality needs both,
   not just one.

### Direction Always Blank on Tags

- Confirm both GPI1 and GPI2 are physically wired and triggering (check
  reader GPIO/status page directly, independent of the app).
- Confirm the Directionality DA is actually running (Apps tab / process
  status), not just installed.
- Confirm `Tag Data Interface` output includes the `direction` field. It's set
  by the DA (`tag["direction"] = Direction`) before publish, so if the DA isn't
  running you'll get tag data without direction at all.

### Tags Appear in History but Not in Assets

Expected for new tags. Unregistered EPCs are logged as `UNKNOWN` and listed under
"Unregistered tags" on the Assets page. Register them there.

### Delete Test Data

Settings (top right) -> "Delete data": clear reads and history only, or clear everything (assets, orders, locations, history). Reader IP and thresholds are kept. Asks for confirmation.

### Tag Is Read but Nothing New Shows Up

The ingest filter dropped it: RSSI is below `min_rssi`, or the tag is stationary and
`event_interval_sec` has not passed. Lower `min_rssi` or move the tag to trigger a
direction or location change.

### Wrong-Location Alert Shows the Wrong Place

Check "Reader is placed at" on the Locations page. Every new event is stamped with that
location, so it must match where the reader physically is.

### Reader Web UI Shows Invalid JSON Object Received

Usually one required ZIOT field is blank or the output format is not JSON.

Check:

- Trigger Interval is not blank.
- HTTP POST output format is JSON.
- Target URL is valid.
- Flask app is running.

### Red Light Constantly On

Check:

1. GPO default should be `LOW`.
2. Confirm NO/NC wiring on relay/light.
3. Confirm light is not powered always-on independent of GPO.
4. Confirm the reader-side GPIO Config rule (not a PC call) is what's
   driving it. See "Why the PC can't set GPO directly" above.
