"""Built-in MQTT broker: runs Eclipse Mosquitto next to TagSentry, so nobody has to start one by hand.

Mosquitto is looked for in: the TAGSENTRY_MOSQUITTO environment variable, a "mosquitto" folder next to this file,
the PATH, and Program Files. If a broker already runs on the port, that one is used instead.
No password: anyone on the same network can connect. For demo networks only.
"""
import atexit
import os
import shutil
import socket
import subprocess
import tempfile
import threading

PORT = 1883
CHECK_SEC = 3
HERE = os.path.dirname(os.path.abspath(__file__))
NOT_FOUND = ("Mosquitto was not found. Put its folder next to server.py, named mosquitto, "
             "or run: winget install EclipseFoundation.Mosquitto")


def find_exe():
    name = "mosquitto.exe" if os.name == "nt" else "mosquitto"
    candidates = [os.environ.get("TAGSENTRY_MOSQUITTO"), os.path.join(HERE, "mosquitto", name), shutil.which("mosquitto"),
                  os.path.join(os.environ.get("ProgramFiles", r"C:\Program Files"), "mosquitto", name)]
    return next((p for p in candidates if p and os.path.isfile(p)), None)


def answers(host, port):
    try:
        with socket.create_connection((host, port), timeout=2):
            return True
    except OSError:
        return False


class Broker:
    """Keeps a broker available on the port: starts one if none answers, and again if it goes away."""

    def __init__(self, port=PORT, log=print):
        self.port, self._log = port, log
        self.error = None            # why there is no broker, in plain words
        self._proc = None
        self._stop = threading.Event()
        self._lock = threading.Lock()

    def start(self):
        self.ensure()
        threading.Thread(target=self._watch, name="mqtt-broker", daemon=True).start()
        atexit.register(self.stop)

    def _watch(self):
        while not self._stop.wait(CHECK_SEC):
            self.ensure()

    def ensure(self):
        with self._lock:
            if self._stop.is_set() or (self._proc and self._proc.poll() is None):
                return
            if answers("127.0.0.1", self.port):
                self._set_error(None)
                return
            exe = find_exe()
            if not exe:
                self._set_error(NOT_FOUND)
                return
            conf = os.path.join(tempfile.gettempdir(), f"tagsentry-mosquitto-{self.port}.conf")
            try:
                with open(conf, "w", encoding="ascii") as f:
                    f.write(f"listener {self.port}\nallow_anonymous true\n")
                # Same console as the server, so closing that window also ends the broker.
                self._proc = subprocess.Popen([exe, "-c", conf], cwd=os.path.dirname(exe), stdin=subprocess.DEVNULL,
                                              stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            except OSError as e:
                self._set_error(f"Mosquitto could not start ({e.strerror or type(e).__name__})")
                return
            for _ in range(20):
                if answers("127.0.0.1", self.port):
                    self._set_error(None)
                    self._log(f"Built-in MQTT broker running on port {self.port}")
                    return
                if self._proc.poll() is not None:
                    break
                self._stop.wait(0.2)
            self._set_error(f"Mosquitto started but does not answer on port {self.port}")

    def _set_error(self, text):
        if text and text != self.error:
            self._log(f"MQTT broker: {text}")
        self.error = text

    def stop(self):
        """Ends only the broker started here, never one that was already running."""
        self._stop.set()
        atexit.unregister(self.stop)
        with self._lock:
            if self._proc and self._proc.poll() is None:
                self._proc.terminate()
                try:
                    self._proc.wait(5)
                except subprocess.TimeoutExpired:
                    self._proc.kill()
