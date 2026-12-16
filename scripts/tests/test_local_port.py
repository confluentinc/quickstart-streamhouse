import os
import socket
import sys

import pytest

from scripts import local_port, processes


@pytest.mark.parametrize("windows", [False, True])
def test_stop_dashboard_matches_only_this_checkouts_launchers(tmp_path, monkeypatch, windows):
    root = tmp_path / "my checkout"
    launcher = root / (".venv/Scripts/airport-app.exe" if windows else ".venv/bin/airport-app")
    executable = f'"{launcher}"' if windows else f"/opt/Python.app/Contents/MacOS/Python {launcher}"
    command = f"{executable} --port 9100"
    other = command.replace("my checkout", "other checkout")
    deploy = command.replace("airport-app", "deploy").replace("--port 9100", "--with-labs")
    monkeypatch.delenv("UV_PROJECT_ENVIRONMENT", raising=False)
    monkeypatch.setattr(processes, "WINDOWS", windows)
    monkeypatch.setattr(processes, "listening_pids", lambda port: [14])
    monkeypatch.setattr(
        processes,
        "all_command_lines",
        lambda: {11: command, 12: other, 13: f"editor {launcher}", 14: deploy, 15: deploy},
    )
    monkeypatch.setattr(processes, "pid_alive", lambda pid: False)
    stopped = []

    def stop(pid, marker, *, require_command):
        stopped.append((pid, marker, require_command))
        return True

    monkeypatch.setattr(processes, "stop", stop)
    local_port.stop_dashboard(root, "airport-app")

    assert stopped == [(11, command, True), (14, deploy, True)]


def _listening_socket() -> socket.socket:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    sock.listen()
    return sock


def test_free_port_passes():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    local_port.ensure_port_free("127.0.0.1", port, "airport-app")


def test_taken_port_names_the_old_server_and_how_to_stop_it(monkeypatch):
    command = "/repo/.venv/bin/python /repo/.venv/bin/f1-pitwall"
    monkeypatch.setattr(local_port, "_listeners", lambda port: [("4242", command)])
    with _listening_socket() as old:
        with pytest.raises(SystemExit) as error:
            local_port.ensure_port_free("127.0.0.1", old.getsockname()[1], "f1-pitwall")
    message = str(error.value)
    assert f"PID 4242: {command}" in message
    assert "left running from an earlier run" in message
    assert ("taskkill /F /PID 4242" if sys.platform == "win32" else "kill 4242") in message


def test_listeners_finds_this_process():
    with _listening_socket() as sock:
        holders = local_port._listeners(sock.getsockname()[1])
    if not holders and sys.platform != "win32":
        pytest.skip("lsof is not available")  # Windows always has netstat and PowerShell
    assert holders[0][0] == str(os.getpid())
    assert "pytest" in holders[0][1]
