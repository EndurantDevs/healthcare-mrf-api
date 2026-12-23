# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""Verify service/start_api.sh drains nginx before stopping Python and nginx worker count is bounded."""

import os
import re
import signal
import subprocess
import sys
import time
from contextlib import contextmanager, suppress
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
START_API_SCRIPT = ROOT / "service" / "start_api.sh"
NGINX_CONF = ROOT / "service" / "nginx.conf"


def _write_executable(path: Path, body: str) -> None:
    path.write_text(body)
    path.chmod(0o755)


def _write_fake_nginx_daemon(tmp_path: Path, events_file: Path, nginx_pid_file: Path) -> Path:
    daemon_script = tmp_path / "fake_nginx_daemon.py"
    daemon_script.write_text(
        f"""import os, signal, sys, time

events = {str(events_file)!r}
pid_file = {str(nginx_pid_file)!r}

def log(msg):
    with open(events, "a") as fh:
        fh.write(msg + "\\n")

def on_quit(_sig, _frame):
    time.sleep(0.3)
    log("nginx_exited")
    sys.exit(0)

def on_term(_sig, _frame):
    log("nginx_stopped")
    sys.exit(0)

signal.signal(signal.SIGQUIT, on_quit)
signal.signal(signal.SIGTERM, on_term)
with open(pid_file, "w") as fh:
    fh.write(str(os.getpid()))
log("nginx_started")
while True:
    time.sleep(1)
"""
    )
    return daemon_script


def _install_fake_nginx(tmp_path: Path, events_file: Path, nginx_pid_file: Path) -> Path:
    """Create a fake nginx launcher whose daemon handles SIGQUIT/SIGTERM and publishes its PID."""
    daemon_script = _write_fake_nginx_daemon(tmp_path, events_file, nginx_pid_file)
    launcher = tmp_path / "fake-nginx"
    _write_executable(
        launcher,
        f"""#!/bin/sh
set -eu
if [ "${{1:-}}" = "-s" ]; then
    action="${{2:-}}"
    printf 'nginx_signal:%s\\n' "${{action}}" >> "{events_file}"
    if [ -r "{nginx_pid_file}" ]; then
        pid="$(cat "{nginx_pid_file}")"
        if [ "${{action}}" = "quit" ]; then
            kill -QUIT "${{pid}}" 2>/dev/null || true
        else
            kill -TERM "${{pid}}" 2>/dev/null || true
        fi
    fi
    exit 0
fi
"{sys.executable}" "{daemon_script}" >/dev/null 2>&1 &
attempts=0
while [ ! -s "{nginx_pid_file}" ] && [ "${{attempts}}" -lt 50 ]; do
    sleep 0.05
    attempts=$((attempts + 1))
done
if [ ! -s "{nginx_pid_file}" ]; then
    exit 1
fi
""",
    )
    return launcher


@contextmanager
def _run_start_api_in_session(tmp_path: Path, env_by_name: dict[str, str]):
    """Launch service/start_api.sh in a dedicated process group and clean up all descendants."""
    env_map = os.environ.copy()
    env_map.update(env_by_name)
    process = subprocess.Popen(
        ["/bin/sh", str(START_API_SCRIPT)],
        cwd=str(tmp_path),
        env=env_map,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    process_group_id = process.pid
    try:
        yield process
    finally:
        with suppress(ProcessLookupError):
            os.killpg(process_group_id, signal.SIGKILL)
        if process.poll() is None:
            process.wait(timeout=5)


def _wait_for_events(events_file: Path, expected_markers: tuple[str, ...], timeout_seconds: float = 5.0) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if events_file.exists():
            content = events_file.read_text()
            if all(marker in content for marker in expected_markers):
                return
        time.sleep(0.05)
    observed = events_file.read_text() if events_file.exists() else ""
    raise AssertionError(f"Processes did not emit {expected_markers}: {observed}")


def test_nginx_worker_processes_is_bounded():
    """Avoid spawning one nginx worker per host CPU core inside bounded containers."""
    config = NGINX_CONF.read_text()
    match = re.search(r"^\s*worker_processes\s+(\S+)\s*;", config, re.MULTILINE)
    assert match is not None
    value = match.group(1)
    assert value != "auto"
    assert int(value) in range(1, 5)


def test_start_api_drains_nginx_before_stopping_python(tmp_path):
    """SIGTERM must gracefully quit nginx and wait for it before terminating Python, even on repeated signals."""
    events_file = tmp_path / "events.log"
    nginx_pid_file = tmp_path / "nginx.pid"
    fake_nginx = _install_fake_nginx(tmp_path, events_file, nginx_pid_file)
    fake_python = tmp_path / "fake-python"
    _write_executable(
        fake_python,
        f"""#!/bin/sh
set -eu
trap 'printf "python_term\\n" >> "{events_file}"; exit 0' TERM
printf "python_started\\n" >> "{events_file}"
while :; do sleep 1 & wait $!; done
""",
    )

    env_by_name = {
        "HLTHPRT_NGINX_BIN": str(fake_nginx),
        "HLTHPRT_PYTHON_BIN": str(fake_python),
        "HLTHPRT_NGINX_PID_FILE": str(nginx_pid_file),
        "HLTHPRT_NGINX_DRAIN_SECONDS": "5",
    }
    with _run_start_api_in_session(tmp_path, env_by_name) as launcher_process:
        _wait_for_events(events_file, ("nginx_started", "python_started"))
        launcher_process.send_signal(signal.SIGTERM)
        time.sleep(0.05)
        launcher_process.send_signal(signal.SIGTERM)
        exit_code = launcher_process.wait(timeout=8)
        stderr_output = launcher_process.stderr.read() if launcher_process.stderr else ""
        assert exit_code == 0, stderr_output

    events = events_file.read_text().splitlines()
    assert "nginx_signal:quit" in events
    assert "nginx_exited" in events
    assert "python_term" in events
    assert events.index("nginx_signal:quit") < events.index("nginx_exited") < events.index("python_term")


def test_start_api_stops_nginx_if_python_exits_unexpectedly(tmp_path):
    """If Python exits non-zero on its own, start_api.sh stops nginx and propagates status."""
    events_file = tmp_path / "events.log"
    nginx_pid_file = tmp_path / "nginx.pid"
    fake_nginx = _install_fake_nginx(tmp_path, events_file, nginx_pid_file)
    fake_python = tmp_path / "fake-python"
    _write_executable(
        fake_python,
        """#!/bin/sh
sleep 0.2
exit 42
""",
    )

    env_by_name = {
        "HLTHPRT_NGINX_BIN": str(fake_nginx),
        "HLTHPRT_PYTHON_BIN": str(fake_python),
        "HLTHPRT_NGINX_PID_FILE": str(nginx_pid_file),
    }
    with _run_start_api_in_session(tmp_path, env_by_name) as launcher_process:
        exit_code = launcher_process.wait(timeout=8)
        stderr_output = launcher_process.stderr.read() if launcher_process.stderr else ""
        assert exit_code == 42, stderr_output

    assert "nginx_signal:stop" in events_file.read_text().splitlines()
