#!/usr/bin/env bash
set -euo pipefail

export DISPLAY="${DISPLAY:-:99}"
export WINEPREFIX="${WINEPREFIX:-/root/.wine}"
export WINEARCH="${WINEARCH:-win64}"
export WINEDLLOVERRIDES="${WINEDLLOVERRIDES:-mscoree,mshtml=}"
export WINEDEBUG="${WINEDEBUG:-err+all}"
export PORT="${PORT:-8080}"

MT5_EXE="/root/.wine/drive_c/Program Files/MetaTrader 5/terminal64.exe"
MT5_INI="/app/mt5_config.ini"
MT5_INI_RUNTIME="/tmp/mt5_config.ini"
WINE_PY="/root/.wine/drive_c/Python310/python.exe"

XVFB_PID=""
MT5_PID=""
MT5LINUX_PID=""

cleanup() {
  for pid in "$MT5LINUX_PID" "$MT5_PID" "$XVFB_PID"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
    fi
  done
}
trap cleanup EXIT

# Remove stale X11 lock files from prior runs
rm -f /tmp/.X99-lock /tmp/.X11-unix/X99

Xvfb "$DISPLAY" -screen 0 1280x1024x24 -nolisten tcp &
XVFB_PID=$!

sleep 2

# Self-heal: if the prefix built into the image is incomplete (kernel32 missing -> "could not load kernel32.dll"),
# recreate it and restore the MT5 + Python copies saved at build time in /opt.
echo "wine: $(wine --version 2>&1 | head -1); kernel32: $(ls -la "$WINEPREFIX/drive_c/windows/system32/kernel32.dll" 2>&1 | head -1)"
if [ ! -s "$WINEPREFIX/drive_c/windows/system32/kernel32.dll" ] || [ ! -f "$MT5_EXE" ]; then
  echo "Wine prefix incomplete - rebuilding it"
  rm -rf "$WINEPREFIX"
  wineboot -i >/dev/null 2>&1 || true
  wineserver -w 2>/dev/null || true
  mkdir -p "$WINEPREFIX/drive_c/Program Files"
  [ -d /opt/MetaTrader5 ] && cp -a /opt/MetaTrader5 "$WINEPREFIX/drive_c/Program Files/MetaTrader 5"
  [ -d /opt/Python310 ] && cp -a /opt/Python310 "$WINEPREFIX/drive_c/Python310"
  wine winecfg -v win11 >/dev/null 2>&1 || true
  echo "kernel32 after rebuild: $(ls -la "$WINEPREFIX/drive_c/windows/system32/kernel32.dll" 2>&1 | head -1)"
fi

# Initialize Wine prefix cleanly without Mono/Gecko popups
wineboot -u || true
sleep 5

# Build the runtime config from env vars so credentials are not stored in the repo
if [ -f "$MT5_INI" ]; then
  if [ -n "${MT5_ACCOUNT_ID:-}" ] && [ -n "${MT5_PASSWORD:-}" ]; then
    {
      printf '[Common]\nLogin=%s\nPassword=%s\nServer=%s\n' "$MT5_ACCOUNT_ID" "$MT5_PASSWORD" "${MT5_SERVER:-Headway-Demo}"
      grep -v -E '^(\[Common\]|Login=|Password=|Server=)' "$MT5_INI"
    } > "$MT5_INI_RUNTIME"
  else
    grep -v -E '^(Login|Password)=' "$MT5_INI" > "$MT5_INI_RUNTIME"
  fi
fi

# The bundled terminal (build 5834) is rejected by the broker ("authorization failed (Old version)").
# Re-download the current MetaTrader 5 at startup, exactly like MetaQuotes' own Linux script:
# Windows 11 mode + WebView2 runtime first (the new installer needs it), then mt5setup.exe.
if [ "${MT5_UPDATE_AT_START:-0}" = "1" ]; then
  echo "Updating MetaTrader 5 to the current build..."
  wine winecfg -v win11 >/dev/null 2>&1 || true
  wget -q -O /tmp/webview2.exe "https://msedge.sf.dl.delivery.mp.microsoft.com/filestreamingservice/files/f2910a1e-e5a6-4f17-b52d-7faf525d17f8/MicrosoftEdgeWebview2Setup.exe" || echo "Warning: webview2 download failed"
  wget -q -O /tmp/mt5setup.exe "https://download.mql5.com/cdn/web/metaquotes.software.corp/mt5/mt5setup.exe" || echo "Warning: mt5setup download failed"
  if [ -s /tmp/webview2.exe ]; then timeout 300 wine /tmp/webview2.exe /silent /install >/tmp/webview2.log 2>&1 || echo "webview2 exit/timeout: $?"; fi
  if [ -s /tmp/mt5setup.exe ]; then timeout 600 wine /tmp/mt5setup.exe /auto >/tmp/mt5_setup.log 2>&1 || echo "mt5setup exit/timeout: $?"; fi
  pkill -f terminal64.exe 2>/dev/null || true
  sleep 5
  ls -la "/root/.wine/drive_c/Program Files/MetaTrader 5/terminal64.exe" || true
fi

if [ -f "$MT5_EXE" ]; then
  if [ -f "$MT5_INI_RUNTIME" ]; then
    wine "$MT5_EXE" /portable /config:"Z:\\tmp\\mt5_config.ini" >/tmp/mt5_terminal.log 2>&1 &
  else
    wine "$MT5_EXE" /portable >/tmp/mt5_terminal.log 2>&1 &
  fi
  MT5_PID=$!
  # wine forks, so check for the real terminal64.exe process instead of $MT5_PID
  TERMINAL_UP=0
  for _ in $(seq 1 60); do
    if pgrep -f terminal64.exe >/dev/null 2>&1; then
      TERMINAL_UP=1
      break
    fi
    sleep 1
  done
  if [ "$TERMINAL_UP" -ne 1 ]; then
    echo "Error: terminal64.exe did not start. Wine output:" >&2
    cat /tmp/mt5_terminal.log >&2 || true
  else
    echo "terminal64.exe is running; giving it 30s to finish initialising."
    sleep 30
    if ! pgrep -f terminal64.exe >/dev/null 2>&1; then
      echo "Error: terminal64.exe exited during startup. Wine output:" >&2
      cat /tmp/mt5_terminal.log >&2 || true
    fi
  fi
else
  echo "Warning: MT5 executable not found at $MT5_EXE"
fi

# The terminal shows an "Updates have been downloaded - Restart" dialog; the broker rejects the old build
# until it is installed. Click Restart so the terminal updates itself.
if pgrep -f terminal64.exe >/dev/null 2>&1; then
  MT5_LOG_DIR="/root/.wine/drive_c/Program Files/MetaTrader 5/logs"
  for _ in $(seq 1 30); do
    if cat "$MT5_LOG_DIR"/*.log 2>/dev/null | tr -d '\000' | grep -aq "downloaded successfully"; then
      sleep 3
      echo "LiveUpdate downloaded; clicking Restart to install it."
      xdotool mousemove 585 573 click 1 || true
      sleep 60
      break
    fi
    sleep 3
  done
  cat "$MT5_LOG_DIR"/*.log 2>/dev/null | tr -d '\000' | grep -a -E "build [0-9]+ started|authorization|authorized" | tail -5 || true
fi

if [ -f "$WINE_PY" ]; then
  python3 -m mt5linux -w wine "$WINE_PY" &
else
  python3 -m mt5linux -w wine python &
fi
MT5LINUX_PID=$!

echo "Waiting for mt5linux on port 18812..."
READY=0
for _ in $(seq 1 60); do
  if ! kill -0 "$MT5LINUX_PID" 2>/dev/null; then
    echo "Error: mt5linux exited unexpectedly before port 18812 became ready." >&2
    exit 1
  fi
  if python3 -c "import socket; s = socket.create_connection(('127.0.0.1', 18812), timeout=1); s.close()" 2>/dev/null; then
    echo "mt5linux is ready on port 18812."
    READY=1
    break
  fi
  sleep 1
done

if [ "$READY" -ne 1 ]; then
  echo "Error: Timed out waiting for mt5linux on port 18812." >&2
  exit 1
fi

exec gunicorn --bind "0.0.0.0:${PORT}" --workers 1 --threads 4 --timeout 120 app:app
