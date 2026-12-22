import json
import os
import shutil
import subprocess
import sys
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest
import yaml

BASH = shutil.which("bash") or "/bin/bash"
ROOT = Path(__file__).resolve().parents[1]
AIRFLOW = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]["airflow"]


def test_airflow_has_logins_not_all_admins() -> None:
    env = AIRFLOW["environment"]
    assert env["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS"] == "False"
    assert env["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS"] == "admin:admin,oncall_viewer:viewer"
    assert env["AIRFLOW_VIEWER_PASSWORD"].startswith("${AIRFLOW_VIEWER_PASSWORD:?")  # from .env
    assert AIRFLOW["command"] == ["bash", "/opt/oncall/infra/airflow/start.sh"]
    assert "./infra/airflow/start.sh:/opt/oncall/infra/airflow/start.sh:ro" in AIRFLOW["volumes"]
    example = (ROOT / ".env.example").read_text()
    assert "AIRFLOW_ADMIN_PASSWORD=\n" in example and "AIRFLOW_VIEWER_PASSWORD=\n" in example


def test_start_script_writes_passwords_and_drops_them(tmp_path: Path) -> None:
    # Runs start.sh with a stand-in `airflow` that prints what it can still see.
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake = bin_dir / "airflow"
    fake.write_text(
        "#!/usr/bin/env bash\n"
        'echo "args=$*" "admin_env=${AIRFLOW_ADMIN_PASSWORD:-unset}" '
        '"viewer_env=${AIRFLOW_VIEWER_PASSWORD:-unset}"\n'
    )
    fake.chmod(0o755)
    passwords = tmp_path / "passwords.json"
    env = {
        "PATH": f"{bin_dir}:{os.environ['PATH']}",
        "AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE": str(passwords),
        "AIRFLOW_ADMIN_PASSWORD": "admin-pw-123",
        "AIRFLOW_VIEWER_PASSWORD": "viewer-pw-456",
    }
    out = subprocess.run(  # noqa: S603 - fixed test commands
        [BASH, str(ROOT / "infra/airflow/start.sh")],
        env=env,
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    assert out.strip() == "args=standalone admin_env=unset viewer_env=unset"
    assert json.loads(passwords.read_text()) == {
        "admin": "admin-pw-123",
        "oncall_viewer": "viewer-pw-456",
    }
    assert passwords.stat().st_mode & 0o777 == 0o600


def test_start_script_needs_both_passwords(tmp_path: Path) -> None:
    env = {"PATH": os.environ["PATH"], "AIRFLOW_ADMIN_PASSWORD": "x"}
    result = subprocess.run(  # noqa: S603 - fixed test commands
        [BASH, str(ROOT / "infra/airflow/start.sh")], env=env, capture_output=True, text=True
    )
    assert result.returncode != 0 and "AIRFLOW_VIEWER_PASSWORD" in result.stderr


class FakeAirflow(BaseHTTPRequestHandler):
    """Airflow's simple auth manager as the check sees it: POST /auth/token, GETs for a viewer,
    403 on writes for a viewer (or 200 if `viewer_can_write`), 401 without a token."""

    viewer_can_write = False

    def _send(self, status: int, body: Any = None) -> None:
        raw = json.dumps(body or {}).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _authed(self) -> bool:
        return self.headers.get("Authorization") == "Bearer viewer-token"

    def do_POST(self) -> None:
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if self.path == "/auth/token" and body == {"username": "oncall_viewer", "password": "pw"}:
            self._send(201, {"access_token": "viewer-token"})
        else:
            self._send(401)

    def do_GET(self) -> None:
        self._send(200, {"dag_id": "lab_c_daily"}) if self._authed() else self._send(401)

    def do_PATCH(self) -> None:
        self.rfile.read(int(self.headers["Content-Length"]))
        if not self._authed():
            self._send(401)
        else:
            self._send(200 if self.viewer_can_write else 403)

    def log_message(self, *_: Any) -> None:
        pass


@pytest.fixture
def airflow() -> Iterator[str]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), FakeAirflow)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_address[1]}"
    server.shutdown()
    FakeAirflow.viewer_can_write = False


def _check(url: str) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "AIRFLOW_URL": url, "AIRFLOW_VIEWER_PASSWORD": "pw"}
    return subprocess.run(  # noqa: S603 - fixed test commands
        [sys.executable, str(ROOT / "scripts/check_airflow_auth.py")],
        env=env,
        capture_output=True,
        text=True,
    )


def test_check_passes_when_viewer_is_read_only(airflow: str) -> None:
    result = _check(airflow)
    assert result.returncode == 0, result.stdout
    assert result.stdout.startswith("OK: viewer login, wrong password refused, no token refused")


def test_check_fails_when_viewer_can_write(airflow: str) -> None:
    FakeAirflow.viewer_can_write = True
    result = _check(airflow)
    assert result.returncode == 1 and result.stdout.strip() == "FAILED: viewer cannot write"
