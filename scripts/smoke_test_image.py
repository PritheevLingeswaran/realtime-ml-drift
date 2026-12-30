"""Start the production image the way docker-compose.prod.yml does and check that it works.

    docker build -t realtime-ml-drift:test .
    python scripts/smoke_test_image.py realtime-ml-drift:test

Checks startup rules, authentication, scoring, and that a restart keeps the model and state.
Uses only the standard library and the docker command.
"""

from __future__ import annotations

import json
import secrets
import subprocess
import sys
import time
import urllib.error
import urllib.request
from typing import Any

# From configs/base.yaml: 300 seconds of burn-in, then 1500 events to fit the model.
BURN_IN_STEPS, WARMUP_EVENTS = 31, 1500


def docker(*args: str, check: bool = True) -> str:
    result = subprocess.run(["docker", *args], capture_output=True, text=True, check=False)
    if check and result.returncode != 0:
        raise RuntimeError(f"docker {args[0]} failed: {result.stderr.strip()}")
    return (result.stdout + result.stderr).strip()


def expect(what: str, actual: Any, wanted: Any) -> None:
    if actual != wanted:
        raise AssertionError(f"{what}: expected {wanted!r}, got {actual!r}")
    print(f"ok: {what}")


class Service:
    def __init__(self, image: str, name: str) -> None:
        self.name = name
        self.api_key, self.admin_key = secrets.token_hex(16), secrets.token_hex(16)
        docker(
            "run", "-d", "--name", name, "-p", "127.0.0.1::8000", "--read-only", "--tmpfs", "/tmp",
            "--cap-drop", "ALL", "--security-opt", "no-new-privileges:true",
            "-v", f"{name}:/app/data/processed",
            "-e", f"RTML_API_KEY={self.api_key}", "-e", f"RTML_ADMIN_API_KEY={self.admin_key}", image,
        )  # fmt: skip
        self.wait_until_healthy()

    def wait_until_healthy(self) -> None:
        # Docker may pick a new port after a restart.
        self.url = "http://" + docker("port", self.name, "8000").splitlines()[0]
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                if self.call("/health/ready")[0] == 200:
                    return
            except OSError:
                time.sleep(0.3)
        raise TimeoutError("service did not start:\n" + docker("logs", "--tail", "30", self.name))

    def call(self, path: str, body: Any = None, key: str | None = None) -> tuple[int, Any]:
        headers = {"content-type": "application/json", **({"x-api-key": key} if key else {})}
        data = json.dumps(body).encode() if body is not None else None
        request = urllib.request.Request(self.url + path, data=data, headers=headers)
        try:
            with urllib.request.urlopen(request, timeout=10) as response:
                return response.status, json.loads(response.read())
        except urllib.error.HTTPError as ex:
            return ex.code, None

    def score(self, i: int, ts: float) -> str:
        event = {
            "event_id": f"smoke-{i}", "ts": ts, "entity_id": f"acct_{i % 20}",
            "amount": 10.0 + i % 37, "merchant_id": f"m_{i % 7}", "merchant_category": "grocery",
            "country": "US", "channel": "web",
        }  # fmt: skip
        code, body = self.call("/score", event, self.api_key)
        expect(f"event {i} accepted", code, 200) if code != 200 else None
        return str(body["status"])


def check(image: str, name: str) -> None:
    refused = docker("run", "--rm", image, check=False)
    expect("refuses to start without keys", "Set RTML_ADMIN_API_KEY" in refused, True)

    service = Service(image, name)
    expect("runs without root", docker("exec", name, "id", "-u"), "10001")
    expect("state needs a key", service.call("/state")[0], 401)
    expect("wrong key is refused", service.call("/state", key="wrong")[0], 401)

    # Event times start in the past, so that filling the windows takes no real time.
    start = time.time() - 1000
    for i in range(BURN_IN_STEPS):
        service.score(i, start + i * 10)
    at = start + BURN_IN_STEPS * 10
    for i in range(WARMUP_EVENTS):
        service.score(BURN_IN_STEPS + i, at + i * 0.1)
    n = BURN_IN_STEPS + WARMUP_EVENTS
    at += WARMUP_EVENTS * 0.1
    expect("scores events after warm-up", service.score(n, at), "scored")

    docker("stop", "--time", "20", name)
    code = docker("inspect", "-f", "{{.State.ExitCode}}", name)
    expect("stops cleanly", code, "0")
    lines = docker("logs", name).splitlines()
    expect("logs are JSON", all(isinstance(json.loads(x), dict) for x in lines if x), True)

    docker("start", name)
    service.wait_until_healthy()
    state = service.call("/state", key=service.api_key)[1]
    expect("restart restores state", (state["restored_state"], state["model_ready"]), (True, True))
    expect("repeated event is recognised", service.score(n, at), "duplicate")
    expect("scores without a new warm-up", service.score(n + 1, at + 0.1), "scored")


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__)
        return 2
    name = f"rtml-smoke-{secrets.token_hex(4)}"
    try:
        check(sys.argv[1], name)
    except Exception:
        print(docker("logs", "--tail", "40", name, check=False), file=sys.stderr)
        raise
    finally:
        docker("rm", "-f", name, check=False)
        docker("volume", "rm", name, check=False)
    print("Smoke test passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
