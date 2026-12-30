"""Start the API and measure how fast it scores single events over HTTP.

    PYTHONPATH=. python scripts/load_test_api.py

Clients are separate processes, so that a slow client is not mistaken for a slow service. They
share the machine with the service, so numbers from a real network and server will differ.
"""

from __future__ import annotations

import argparse
import http.client
import json
import multiprocessing
import random
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import numpy as np

# No request limit, and nothing saved to disk that a later run could pick up.
CONFIG = """
app: {env: load-test}
api: {start_background_stream: false, max_requests_per_minute_per_ip: 1000000000}
state: {snapshot: {enabled: false}}
"""
# With the default settings: 300 s for the windows to fill, then 1500 events to train on.
WARM_UP_EVENTS = 3800
WARM_UP_SPACING_S = 0.16


def _body(rng: random.Random, event_id: str, ts: float) -> str:
    return json.dumps(
        {
            "event_id": event_id,
            "ts": ts,
            "entity_id": str(rng.randrange(200)),
            "amount": rng.lognormvariate(3.0, 0.5),
            "merchant_id": rng.choice("abcdef"),
            "merchant_category": "food",
            "country": "US",
            "channel": "web",
        }
    )


def _score(connection: http.client.HTTPConnection, body: str) -> dict:
    connection.request("POST", "/score", body, {"content-type": "application/json"})
    response = connection.getresponse()
    answer = response.read()
    if response.status != 200:
        raise RuntimeError(f"status {response.status}: {answer!r}")
    return json.loads(answer)


def _client(args: tuple[int, str, int]) -> list[float]:
    port, name, requests = args
    rng = random.Random(name)
    connection = http.client.HTTPConnection("127.0.0.1", port)
    seconds = []
    for i in range(requests):
        body = _body(rng, f"{name}-{i}", time.time())
        start = time.perf_counter()
        _score(connection, body)
        seconds.append(time.perf_counter() - start)
    return seconds


def _wait_until_up(port: int, service: subprocess.Popen) -> None:
    for _ in range(300):
        if service.poll() is not None:
            raise RuntimeError("The service stopped during start-up.")
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError("The service did not start within 30 seconds.")


def _warm_up(port: int) -> None:
    rng = random.Random(0)
    connection = http.client.HTTPConnection("127.0.0.1", port)
    start = time.time() - WARM_UP_EVENTS * WARM_UP_SPACING_S
    answer = {}
    for i in range(WARM_UP_EVENTS):
        answer = _score(connection, _body(rng, f"warm-{i}", start + i * WARM_UP_SPACING_S))
    if answer["status"] != "scored":
        raise RuntimeError(f"The model is still not ready: {answer}")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--port", type=int, default=8899)
    p.add_argument("--requests", type=int, default=6000, help="per measurement")
    p.add_argument("--clients", type=int, nargs="+", default=[1, 3])
    args = p.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        config = Path(tmp) / "config.yaml"
        config.write_text(CONFIG, encoding="utf-8")
        code = (
            "import sys, uvicorn; from src.api.app import create_app; "
            "uvicorn.run(create_app(sys.argv[1]), host='127.0.0.1', port=int(sys.argv[2]), "
            "log_level='warning')"
        )
        service = subprocess.Popen(
            [sys.executable, "-c", code, str(config), str(args.port)], stdout=subprocess.DEVNULL
        )
        try:
            _wait_until_up(args.port, service)
            _warm_up(args.port)
            for clients in args.clients:
                jobs = [(args.port, f"{clients}-{c}", args.requests // clients) for c in range(clients)]
                with multiprocessing.get_context("spawn").Pool(clients) as pool:
                    pool.map(abs, range(clients))  # Do not measure how long the clients take to start.
                    start = time.perf_counter()
                    seconds = [s for part in pool.map(_client, jobs, chunksize=1) for s in part]
                    elapsed = time.perf_counter() - start
                p50, p95, p99 = np.percentile(np.array(seconds) * 1000.0, [50, 95, 99])
                print(
                    f"{clients} client(s): {len(seconds) / elapsed:.0f} requests/s, "
                    f"p50 {p50:.2f} ms, p95 {p95:.2f} ms, p99 {p99:.2f} ms"
                )
        finally:
            service.terminate()
            service.wait(timeout=30)


if __name__ == "__main__":
    main()
