from __future__ import annotations

import base64
import contextlib
import http.client
import json
import os
import subprocess
import sys
import time
import urllib.parse
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PROJECT_KEY = "tenant-provisioning-control-plane"


def _http_json(
    host: str,
    port: int,
    path: str,
    *,
    method: str = "GET",
    username: str | None = None,
    password: str | None = None,
    form_data: dict[str, str] | None = None,
) -> tuple[int, dict[str, object]]:
    headers: dict[str, str] = {}
    if username is not None and password is not None:
        raw_auth = f"{username}:{password}".encode()
        headers["Authorization"] = f"Basic {base64.b64encode(raw_auth).decode('ascii')}"
    body: bytes | None = None
    if form_data is not None:
        body = urllib.parse.urlencode(form_data).encode()
        headers["Content-Type"] = "application/x-www-form-urlencoded"

    conn = http.client.HTTPConnection(host, port, timeout=10)
    try:
        conn.request(method, path, body=body, headers=headers)
        resp = conn.getresponse()
        raw = resp.read().decode("utf-8")
        parsed: dict[str, object] = json.loads(raw) if raw.startswith("{") else {"raw": raw}
        return resp.status, parsed
    finally:
        conn.close()


def _wait_for_sonarqube(host: str, port: int, timeout_seconds: int = 180) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        with contextlib.suppress(OSError, http.client.HTTPException, json.JSONDecodeError):
            status_code, body = _http_json(host, port, "/api/system/status")
            if status_code == 200 and body.get("status") == "UP":
                return
        time.sleep(3)
    raise RuntimeError(
        f"SonarQube did not reach UP status at http://{host}:{port} within {timeout_seconds}s"
    )


def _ensure_admin_and_token(host: str, port: int, admin_password: str) -> str:
    status, valid_body = _http_json(
        host,
        port,
        "/api/authentication/validate",
        username="admin",
        password=admin_password,
    )
    if status != 200 or not valid_body.get("valid"):
        bootstrap_secret = os.environ.get("SONAR_BOOTSTRAP_PASSWORD", "admin")
        rot_status, rot_body = _http_json(
            host,
            port,
            "/api/users/change_password",
            method="POST",
            username="admin",
            password=bootstrap_secret,
            form_data={
                "login": "admin",
                "previousPassword": bootstrap_secret,
                "password": admin_password,
            },
        )
        if rot_status not in (200, 204):
            raise RuntimeError(f"Failed to configure SonarQube admin credentials: {rot_body}")

    token_name = f"cp-scanner-{int(time.time())}"
    tok_status, tok_body = _http_json(
        host,
        port,
        "/api/user_tokens/generate",
        method="POST",
        username="admin",
        password=admin_password,
        form_data={"name": token_name},
    )
    if tok_status != 200 or "token" not in tok_body:
        raise RuntimeError(f"Failed to generate SonarQube scanner token: {tok_body}")
    return str(tok_body["token"])


def main() -> int:
    port = int(os.environ.get("SONARQUBE_PORT", "9000"))
    host = "127.0.0.1"
    admin_password = os.environ.get("SONAR_ADMIN_PASSWORD")
    if not admin_password:
        raise RuntimeError("SONAR_ADMIN_PASSWORD must be set (run via `make sonar`)")

    print(f"Waiting for SonarQube at http://{host}:{port}...")
    _wait_for_sonarqube(host, port)

    token = _ensure_admin_and_token(host, port, admin_password)

    env = {**os.environ, "SONAR_TOKEN": token}
    cmd = [
        "docker",
        "compose",
        "-p",
        "cp-sonar",
        "-f",
        "docker-compose.sonar.yml",
        "--profile",
        "scanner",
        "run",
        "--rm",
        "sonar-scanner",
    ]
    subprocess.run(cmd, cwd=ROOT, env=env, check=True)  # noqa: S603

    qg_status, qg_body = _http_json(
        host,
        port,
        f"/api/qualitygates/project_status?projectKey={PROJECT_KEY}",
        username=token,
        password="",
    )
    if qg_status != 200:
        raise RuntimeError(f"Failed to query SonarQube quality gate: {qg_body}")

    project_status = qg_body.get("projectStatus", {})
    gate = project_status.get("status") if isinstance(project_status, dict) else "UNKNOWN"
    _, measures_body = _http_json(
        host,
        port,
        f"/api/measures/component?component={PROJECT_KEY}"
        "&metricKeys=coverage,bugs,vulnerabilities,code_smells,"
        "security_hotspots,duplicated_lines_density",
        username=token,
        password="",
    )
    measures = measures_body.get("component", {})
    metric_list = measures.get("measures", []) if isinstance(measures, dict) else []
    summary = {m["metric"]: m.get("value") for m in metric_list if isinstance(m, dict)}

    print(f"SonarQube Quality Gate: {gate}")
    print(f"SonarQube Measures: {json.dumps(summary, sort_keys=True)}")
    return 0 if gate == "OK" else 1


if __name__ == "__main__":
    sys.exit(main())
