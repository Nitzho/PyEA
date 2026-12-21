#!/bin/bash
# Build-time: install the current MetaTrader 5 with MetaQuotes' installer (run under xvfb + Wine staging).
MT5_DIR="/root/.wine/drive_c/Program Files/MetaTrader 5"
wineboot -u >/dev/null 2>&1; sleep 5
wine winecfg -v win11 >/dev/null 2>&1
(timeout 900 wine /tmp/mt5setup.exe /auto >/tmp/mt5setup.log 2>&1 &)
for i in $(seq 1 120); do
  if [ -f "$MT5_DIR/terminal64.exe" ] && pgrep -f 'terminal64[.]exe' >/dev/null; then break; fi
  sleep 5
done
sleep 20
pkill -f 'terminal64[.]exe'; pkill -f 'mt5setup[.]exe'; sleep 3; wineserver -k
ls -la "$MT5_DIR" || true
exit 0
