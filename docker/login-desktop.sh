#!/usr/bin/env bash
# Starts a throwaway X desktop reachable through noVNC, then runs the given command in it.
# Usage (from the host):
#   docker compose --profile login run --rm --service-ports login pool add --label acct-01 --email you@x.com
#   then open http://127.0.0.1:6080/vnc.html and log in to kimi.com in the window that appears.
set -euo pipefail

export DISPLAY=:99
Xvfb :99 -screen 0 1360x900x24 -nolisten tcp >/tmp/xvfb.log 2>&1 &
sleep 1
fluxbox >/tmp/fluxbox.log 2>&1 &
# VNC listens on localhost inside the container only; noVNC (websockify) is the sole way in,
# and compose publishes it on the host's 127.0.0.1 only. Use an SSH tunnel for a remote server.
x11vnc -display :99 -localhost -forever -shared -nopw -quiet >/tmp/x11vnc.log 2>&1 &
websockify --web /usr/share/novnc 6080 localhost:5900 >/tmp/novnc.log 2>&1 &
sleep 1

echo "------------------------------------------------------------------"
echo " noVNC desktop ready:  http://127.0.0.1:6080/vnc.html"
echo " (remote server: ssh -L 6080:127.0.0.1:6080 you@server first)"
echo "------------------------------------------------------------------"

if [ "$#" -eq 0 ]; then
  exec bash
fi
exec "$@"
