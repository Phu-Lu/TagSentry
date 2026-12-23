@echo off
rem Starts TagSentry and opens it in the browser. Close this window to stop it.
title TagSentry (close this window to stop)
cd /d "%~dp0"

python --version >nul 2>&1
if errorlevel 1 (
  echo Python was not found. Install Python 3 from python.org, tick "Add python.exe to PATH", then try again.
  pause
  exit /b 1
)

python -c "import sys; from importlib.util import find_spec as f; sys.exit(not all(map(f, ('flask','flask_socketio','flask_cors','requests','simple_websocket','paho'))))" >nul 2>&1
if errorlevel 1 (
  echo First start on this PC: installing the Python packages. This needs the internet once.
  python -m pip install -r requirements.txt
)

python server.py --open %*
if errorlevel 1 pause
