#!/usr/bin/env bash
# The author-lane relay (reviewsys/author_lanes.py): a CLIProxyAPI on 127.0.0.1:8329, run as
# the reviewsys user and kept alive by cron (`* * * * * .../author-relay.sh start`), since that
# user has no systemd rights on the production host. Its config.yaml (0600) is written by
# `reviewsys author-lanes --sync-relay` from the owner files: the relay's client key and one
# entry per owner endpoint, which copies the owner's token and headers from each request (it
# stores none). Request logs stay off.
#
# Usage: author-relay.sh start|stop|status
set -euo pipefail
BASE="${REVIEWSYS_AUTHOR_RELAY_DIR:-$HOME/.reviewsys/author-relay}"
BIN="${CLIPROXY_BIN:-$HOME/.local/bin/cliproxyapi}"
CONF="$BASE/config.yaml"
PIDF="$BASE/relay.pid"

running() { [ -f "$PIDF" ] && kill -0 "$(cat "$PIDF")" 2>/dev/null; }

case "${1:-status}" in
  start)
    [ -f "$CONF" ] || { echo "no $CONF" >&2; exit 1; }
    exec 9>"$BASE/.lock"
    flock -n 9 || exit 0
    running && exit 0
    cd "$BASE"
    setsid "$BIN" -config "$CONF" >>"$BASE/relay.out" 2>&1 </dev/null &
    echo $! >"$PIDF"
    echo "author relay started (pid $!)"
    ;;
  stop)
    if running; then kill "$(cat "$PIDF")"; fi
    rm -f "$PIDF"
    ;;
  status)
    if running; then echo "author relay running (pid $(cat "$PIDF"))"; else echo "author relay not running"; exit 1; fi
    ;;
  *)
    echo "usage: $0 start|stop|status" >&2
    exit 2
    ;;
esac
