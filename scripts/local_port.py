"""Check for occupied dashboard ports and stop this checkout's dashboards at teardown.

A server left running from an earlier deployment keeps answering on the port with
stale data, so a new `uv run airport-app` or `uv run f1-pitwall` would lose the bind
while the browser still shows the old page. Checking first names the old process.
"""

from __future__ import annotations

import errno
import os
import re
import socket
import time
from pathlib import Path

from scripts import processes


def stop_dashboard(root: Path, server: str) -> None:
    """Stop this project's dashboard, including the airline app served by deploy itself."""
    venv = (root / os.environ.get("UV_PROJECT_ENVIRONMENT", ".venv")).resolve()
    launcher_dir = venv / ("Scripts" if processes.WINDOWS else "bin")
    suffix = ".exe" if processes.WINDOWS else ""
    # Match the launcher directly (Windows), or as the script passed to Python. ps may leave paths unquoted.
    python = r'(?:"[^"\r\n]*?/|[^"\s]*/)?[Pp]ython[0-9.]*(?:\.exe)?"?\s+'
    flags = re.IGNORECASE if processes.WINDOWS else 0
    directory = re.escape(launcher_dir.as_posix())
    entry = rf'^(?:{python})?"?{directory}/'
    dashboard = re.compile(rf'{entry}{server}{re.escape(suffix)}"?(?:\s|$)', flags)
    deploy = re.compile(rf'{entry}deploy{re.escape(suffix)}"?(?:\s|$)', flags)
    # The deploy entry point also runs the app in-process on port 8000 after full airline deployment.
    deploy_listeners = (processes.listening_pids(8000) or []) if server == "airport-app" else []
    for pid, command in (processes.all_command_lines() or {}).items():
        invocation = command.replace("\\", "/")
        if not (dashboard.match(invocation) or (pid in deploy_listeners and deploy.match(invocation))):
            continue
        if not processes.stop(pid, command, require_command=True):
            if processes.pid_alive(pid):
                print(f"  ⚠ Could not stop {server} (PID {pid}).")
            continue
        deadline = time.monotonic() + 5
        while processes.pid_alive(pid) and time.monotonic() < deadline:
            time.sleep(0.1)
        if processes.pid_alive(pid):
            print(f"  ⚠ {server} (PID {pid}) is still shutting down.")
        else:
            print(f"  ✓ Stopped {server} (PID {pid}).")


def _listeners(port: int) -> list[tuple[str, str]]:
    """(PID, command line) of each process listening on the TCP port, when this computer can tell."""
    pids = processes.listening_pids(port) or []
    return [(str(pid), processes.command_line(pid) or "") for pid in pids]


def ensure_port_free(host: str, port: int, server: str) -> None:
    """Exit with the PID and command holding host:port, before the server starts in front of it."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        if processes.WINDOWS:
            # Windows' SO_REUSEADDR lets a socket share a port another one listens on, and Windows refuses the
            # probe with WSAEACCES instead of EADDRINUSE. An exclusive bind fails with EADDRINUSE as it should.
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)  # as uvicorn does, so TIME_WAIT doesn't count
        try:
            sock.bind((host, port))
            return
        except OSError as exc:
            if exc.errno != errno.EADDRINUSE:
                return  # let the server report anything other than a taken port
    lines = [f"Port {port} is already in use."]
    holders = _listeners(port)
    for pid, command in holders:
        lines.append(f"  PID {pid}: {command or '(command unknown)'}")
    if any(server in command for _, command in holders):
        lines.append(f"That is a {server} left running from an earlier run; it serves stale data.")
    if holders:
        stop = processes.stop_command([int(pid) for pid, _ in holders])
        lines.append(f"Stop it with `{stop}`, then run this again.")
    lines.append("Or choose another port with --port.")
    raise SystemExit("\n".join(lines))
