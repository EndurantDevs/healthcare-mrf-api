#!/bin/sh
set -eu

if [ -n "${HLTHPRT_VENV_ACTIVATE:-}" ]; then
    . "${HLTHPRT_VENV_ACTIVATE}"
elif [ -f venv/bin/activate ]; then
    . venv/bin/activate
fi

API_HOST="${HLTHPRT_API_HOST:-127.0.0.1}"
API_PORT="${HLTHPRT_API_PORT:-8081}"
API_WORKERS="${HLTHPRT_API_WORKERS:-1}"
NGINX_BIN="${HLTHPRT_NGINX_BIN:-nginx}"
PYTHON_BIN="${HLTHPRT_PYTHON_BIN:-python}"
NGINX_PID_FILE="${HLTHPRT_NGINX_PID_FILE:-/run/nginx.pid}"
NGINX_DRAIN_SECONDS="${HLTHPRT_NGINX_DRAIN_SECONDS:-8}"

SHUTTING_DOWN=0
PY_PID=""

nginx_pid() {
    if [ -r "${NGINX_PID_FILE}" ]; then
        tr -d '[:space:]' < "${NGINX_PID_FILE}" 2>/dev/null || true
    fi
}

wait_for_nginx_exit() {
    remaining="${NGINX_DRAIN_SECONDS}"
    while [ "${remaining}" -gt 0 ]; do
        npid="$(nginx_pid)"
        if [ -z "${npid}" ] || ! kill -0 "${npid}" 2>/dev/null; then
            return 0
        fi
        sleep 1
        remaining=$((remaining - 1))
    done
    npid="$(nginx_pid)"
    if [ -n "${npid}" ] && kill -0 "${npid}" 2>/dev/null; then
        "${NGINX_BIN}" -s stop 2>/dev/null || kill -TERM "${npid}" 2>/dev/null || true
    fi
}

shutdown() {
    trap '' TERM INT
    if [ "${SHUTTING_DOWN}" = "1" ]; then
        return 0
    fi
    SHUTTING_DOWN=1
    npid="$(nginx_pid)"
    if [ -n "${npid}" ] && kill -0 "${npid}" 2>/dev/null; then
        "${NGINX_BIN}" -s quit 2>/dev/null || kill -QUIT "${npid}" 2>/dev/null || true
        wait_for_nginx_exit
    fi
    if [ -n "${PY_PID}" ] && kill -0 "${PY_PID}" 2>/dev/null; then
        kill -TERM "${PY_PID}" 2>/dev/null || true
        wait "${PY_PID}" 2>/dev/null || true
    fi
    exit 0
}

trap 'shutdown' TERM INT

"${NGINX_BIN}"
if [ "${API_WORKERS}" = "auto" ]; then
    "${PYTHON_BIN}" main.py server start --host "${API_HOST}" --port "${API_PORT}" &
else
    "${PYTHON_BIN}" main.py server start --host "${API_HOST}" --port "${API_PORT}" --workers "${API_WORKERS}" &
fi
PY_PID=$!

set +e
wait "${PY_PID}"
STATUS=$?
set -e
if [ "${SHUTTING_DOWN}" = "0" ]; then
    npid="$(nginx_pid)"
    if [ -n "${npid}" ] && kill -0 "${npid}" 2>/dev/null; then
        "${NGINX_BIN}" -s stop 2>/dev/null || kill -TERM "${npid}" 2>/dev/null || true
    fi
fi
exit "${STATUS}"
