#!/usr/bin/env bash
set -euo pipefail

APPIMAGE="${1:-}"
BRIDGE_PORT="${BRIDGE_PORT:-8877}"
SITE_PORT="${SITE_PORT:-8080}"
HEALTH_TIMEOUT="${HEALTH_TIMEOUT:-15}"
PROCESS_TIMEOUT="${PROCESS_TIMEOUT:-10}"
# Every probe needs its own deadline. The launcher binds its ports before its
# accept loop is running, so a socket that is listening but not answering makes
# a bare `curl` wait forever -- the whole step then sits there instead of failing.
CURL_TIMEOUT="${CURL_TIMEOUT:-5}"
# Steady state after a stop: the launcher, its site and its bridge are gone.
TEARDOWN_TIMEOUT="${TEARDOWN_TIMEOUT:-10}"
# A dead child stays visible to `kill -0` as a zombie until it is reaped, and
# only `wait` can reap it. This bounds the poll that comes before that wait.
REAP_TIMEOUT="${REAP_TIMEOUT:-5}"
# The app writes here, never to the step's stdout. A process that survives the
# runner's timeout kill cannot hold the step log open through this file, and the
# log becomes the artifact that explains the next failure.
APP_LOG="${APP_LOG:-.tmp/appimage-smoke/appimage.log}"

if [ -z "$APPIMAGE" ]; then
    APPIMAGE="$(ls dist/Baluffo-*-x86_64.AppImage 2>/dev/null | sort -V | tail -1)"
fi

if [ -z "$APPIMAGE" ] || [ ! -f "$APPIMAGE" ]; then
    echo "Usage: $0 <path-to-AppImage>"
    echo "No AppImage found in dist/"
    exit 1
fi

mkdir -p "$(dirname "$APP_LOG")"
: > "$APP_LOG"

echo "[smoke] AppImage: $APPIMAGE"
echo "[smoke] App log: $APP_LOG"
echo "[smoke] Starting..."

# Its own session, so every process the app spawned can be inspected by sid.
# stdout, stderr and stdin are detached from the step: the AppImage used to
# inherit them, so one process that escaped the runner's kill kept the step's
# log pipe open and the step never concluded.
setsid "$APPIMAGE" --appimage-extract-and-run >"$APP_LOG" 2>&1 < /dev/null &
APP_PID=$!
# `setsid` forks only when its own process is already a group leader; read the
# session back from the kernel instead of assuming it matches the pid.
APP_SID="$(ps -o sid= -p "$APP_PID" 2>/dev/null | tr -d ' ')"
APP_SID="${APP_SID:-$APP_PID}"
echo "[smoke] PID: $APP_PID (session $APP_SID)"

session_pids() {
    ps -e -o pid=,sid= 2>/dev/null | awk -v sid="$APP_SID" '$2 == sid { print $1 }'
}

child_pids() {
    local pid
    for pid in $(session_pids); do
        if tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null | grep -q '__child_site__\|__child_bridge__'; then
            echo "$pid"
        fi
    done
}

app_pids() {
    local pid
    for pid in $(session_pids); do
        if ! tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null | grep -q '__child_site__\|__child_bridge__'; then
            echo "$pid"
        fi
    done
}

url_answers() {
    curl -sf --max-time "$CURL_TIMEOUT" "$1" > /dev/null 2>&1
}

dump_session() {
    echo "[smoke]   session processes: $(session_pids | tr '\n' ' ')"
    echo "[smoke]   session process cmdlines:"
    for pid in $(session_pids); do
        echo "[smoke]     $pid: $(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null | head -c 160)"
    done
    if [ -s "$APP_LOG" ]; then
        echo "[smoke]   app log (last 100 lines of $APP_LOG):"
        tail -n 100 "$APP_LOG" | sed 's/^/[smoke]     /' || true
    else
        echo "[smoke]   app log is empty: $APP_LOG"
    fi
}

CLEANED_UP=0

app_is_zombie() {
    local stat
    stat="$(ps -o stat= -p "$APP_PID" 2>/dev/null | tr -d '[:space:]')"
    [ "${stat#Z}" != "$stat" ]
}

reap_app() {
    local deadline
    deadline=$(($(date +%s) + REAP_TIMEOUT))
    # Bounded poll. The old cleanup ended in a bare wait on the app pid, the one
    # wait in this script with no deadline. A zombie answers `kill -0` but is
    # already dead, so stop polling for it and let `wait` reap it at once.
    while kill -0 "$APP_PID" 2>/dev/null && ! app_is_zombie; do
        if [ "$(date +%s)" -ge "$deadline" ]; then
            kill -KILL "$APP_PID" 2>/dev/null || true
            break
        fi
        sleep 0.1
    done
    wait "$APP_PID" 2>/dev/null || true
}

cleanup() {
    # The INT/TERM trap and the EXIT trap can both fire; the second call must
    # not signal or wait again.
    if [ "$CLEANED_UP" -eq 1 ]; then
        return
    fi
    CLEANED_UP=1
    local pid
    for pid in $(session_pids); do
        kill -KILL "$pid" 2>/dev/null || true
    done
    reap_app
}
trap cleanup EXIT
# A cancelled step runs the same bounded cleanup instead of dying mid-teardown
# and leaving the app alive in its own session.
trap 'cleanup; exit 143' INT TERM

echo "[smoke] Waiting for bridge health..."
DEADLINE=$(($(date +%s) + HEALTH_TIMEOUT))
BRIDGE_OK=0
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
    if curl -sf --max-time "$CURL_TIMEOUT" "http://127.0.0.1:${BRIDGE_PORT}/ops/health" > /dev/null 2>&1; then
        BRIDGE_OK=1
        break
    fi
    sleep 0.5
done

if [ "$BRIDGE_OK" -eq 0 ]; then
    echo "[smoke] FAIL: Bridge health check timed out"
    dump_session
    exit 1
fi
echo "[smoke] Bridge health OK"

echo "[smoke] Waiting for site..."
DEADLINE=$(($(date +%s) + HEALTH_TIMEOUT))
SITE_OK=0
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
    if curl -sf --max-time "$CURL_TIMEOUT" "http://127.0.0.1:${SITE_PORT}/jobs.html" > /dev/null 2>&1; then
        SITE_OK=1
        break
    fi
    sleep 0.5
done

if [ "$SITE_OK" -eq 0 ]; then
    echo "[smoke] FAIL: Site health check timed out"
    dump_session
    exit 1
fi
echo "[smoke] Site health OK"

BRIDGE_RESPONSE=$(curl -sf --max-time "$CURL_TIMEOUT" "http://127.0.0.1:${BRIDGE_PORT}/ops/health")
echo "[smoke] Bridge response: $(echo "$BRIDGE_RESPONSE" | head -c 200)"

# The app owns its servers: stopping it must stop them, or the next launch has
# to reclaim ports from processes nothing is left to close.
#
# The started pid is the AppImage runtime, which forks the payload so it can
# delete the extracted tree afterwards; signalling only the runtime orphans the
# launcher. Ask every app process in the session, leaving the site and bridge out
# on purpose -- they must go away because the launcher stops them, not because
# this script signalled them too.
echo "[smoke] Stopping the app (SIGTERM)..."
for pid in $(app_pids); do
    kill -TERM "$pid" 2>/dev/null || true
done
DEADLINE=$(($(date +%s) + TEARDOWN_TIMEOUT))
TEARDOWN_OK=0
while [ "$(date +%s)" -lt "$DEADLINE" ]; do
    if [ -z "$(child_pids)" ] \
        && ! url_answers "http://127.0.0.1:${SITE_PORT}/jobs.html" \
        && ! url_answers "http://127.0.0.1:${BRIDGE_PORT}/ops/health"; then
        TEARDOWN_OK=1
        break
    fi
    sleep 0.25
done

if [ "$TEARDOWN_OK" -eq 0 ]; then
    echo "[smoke] FAIL: the app left its servers running after SIGTERM"
    echo "[smoke]   surviving children: $(child_pids | tr '\n' ' ')"
    # `if` rather than `cmd && echo`: under `set -e` a non-matching probe would
    # end the script before the remaining diagnostics were printed.
    if url_answers "http://127.0.0.1:${SITE_PORT}/jobs.html"; then
        echo "[smoke]   site port ${SITE_PORT} still answers"
    fi
    if url_answers "http://127.0.0.1:${BRIDGE_PORT}/ops/health"; then
        echo "[smoke]   bridge port ${BRIDGE_PORT} still answers"
    fi
    dump_session
    exit 1
fi
echo "[smoke] Teardown OK: site and bridge stopped with the app"

echo "[smoke] PASSED"
exit 0
