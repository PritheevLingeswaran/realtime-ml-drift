from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from src.api.app import create_app
from src.api.middleware import RateLimiter
from src.streaming import runner
from src.streaming.runner import build_state, run_stream_forever
from src.utils.config_schema import ConfigError

ADMIN_KEY = "admin-key-for-tests-0001"
CLIENT_KEY = "client-key-for-tests-001"


def _config(tmp_path: Path, **sections: Any) -> str:
    cfg = {"api": {"start_background_stream": False}, "state": {"snapshot": {"enabled": False}}}
    for name, values in sections.items():
        cfg[name] = {**cfg.get(name, {}), **values}
    path = tmp_path / "cfg.yaml"
    path.write_text(json.dumps(cfg))
    return str(path)


def _event(**kw: Any) -> dict[str, Any]:
    return {
        "event_id": "e1", "ts": time.time(), "entity_id": "a", "amount": 5.0, "merchant_id": "m",
        "merchant_category": "food", "country": "US", "channel": "web", **kw,
    }


@pytest.fixture()
def prod(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.chdir(Path(__file__).resolve().parents[1])
    monkeypatch.setenv("RTML_ADMIN_API_KEY", ADMIN_KEY)
    monkeypatch.setenv("RTML_API_KEY", CLIENT_KEY)
    overlay = tmp_path / "overlay.yaml"
    overlay.write_text(json.dumps({"state": {"snapshot": {"path": str(tmp_path / "snap.json")}}}))
    monkeypatch.setenv("CONFIG_OVERLAYS", str(overlay))
    return monkeypatch


def test_production_config_needs_keys_and_accepts_them(prod: Any) -> None:
    with TestClient(create_app("configs/prod.yaml")) as client:
        for path in ("/state", "/alerts"):
            assert client.get(path).status_code == 401
            assert client.get(path, headers={"x-api-key": "wrong"}).status_code == 401
            assert client.get(path, headers={"x-api-key": CLIENT_KEY}).status_code == 200
        for path in ("/score", "/predict", "/detect_drift"):
            assert client.post(path, json=_event()).status_code == 401
        ok = client.post("/score", json=_event(), headers={"x-api-key": CLIENT_KEY})
        assert ok.json()["status"] == "warming_up"
        # A client key must not open the admin endpoints.
        admin = "/admin/freeze_adaptation"
        assert client.post(admin, headers={"x-api-key": CLIENT_KEY}).status_code == 401
        assert client.post(admin, headers={"x-api-key": ADMIN_KEY}).status_code == 200
        assert client.get("/openapi.json").status_code == 404
        for path in ("/health", "/health/live", "/health/ready", "/metrics"):
            assert client.get(path).status_code == 200


@pytest.mark.parametrize(
    ("env", "message"),
    [
        ({"RTML_ADMIN_API_KEY": ""}, "RTML_ADMIN_API_KEY"),
        ({"RTML_ADMIN_API_KEY": "change-me"}, "RTML_ADMIN_API_KEY"),
        ({"RTML_API_KEY": ""}, "RTML_API_KEY"),
        ({"RTML_API_KEY": ADMIN_KEY}, "must be different"),
    ],
)
def test_production_refuses_unsafe_keys(prod: Any, env: dict[str, str], message: str) -> None:
    for k, v in env.items():
        prod.setenv(k, v)
    with pytest.raises(ConfigError, match=message):
        create_app("configs/prod.yaml")


def test_production_refuses_synthetic_traffic(prod: Any) -> None:
    prod.setenv("APP_ENV", "prod")
    with pytest.raises(ConfigError, match="mix test data"):
        create_app("configs/demo.yaml")


def test_kafka_login_without_credentials_is_refused(prod: Any) -> None:
    prod.setenv("START_BACKGROUND_STREAM", "true")
    prod.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    with pytest.raises(ConfigError, match="KAFKA_USERNAME"):
        create_app("configs/prod.yaml")
    prod.setenv("KAFKA_USERNAME", "u")
    prod.setenv("KAFKA_PASSWORD", "p")
    create_app("configs/prod.yaml")


def test_config_mistakes_are_reported_by_name(tmp_path: Path) -> None:
    path = _config(
        tmp_path,
        drift={"min_sampels": 5},
        adaptation={"min_threshold": 0.99, "initial_threshold": 0.5},
        feature_engineering={"features": ["count", "typo"]},
    )
    with pytest.raises(ConfigError) as ex:
        build_state(path)
    assert "drift.min_sampels" in str(ex.value)
    assert "min_threshold <= initial_threshold" in str(ex.value)
    assert "feature_engineering.features: typo not in use case payments" in str(ex.value)


SERVICE_CONFIGS = ("base", "benchmark", "demo", "dev", "drift", "prod", "replay")


@pytest.mark.parametrize("name", SERVICE_CONFIGS)
def test_every_shipped_config_is_valid(name: str) -> None:
    build_state(f"configs/{name}.yaml", allow_restore=False)


def test_body_limit_covers_chunked_requests(tmp_path: Path) -> None:
    app = create_app(_config(tmp_path, api={"max_request_bytes": 500}))
    with TestClient(app) as client:
        assert client.post("/score", json=_event()).status_code == 200
        big = json.dumps(_event(drift_tag="x" * 600)).encode()
        assert client.post("/score", content=big).status_code == 413
        chunks = (big[i : i + 50] for i in range(0, len(big), 50))
        assert client.post("/score", content=chunks).status_code == 413


def test_infinite_and_future_values_are_rejected(tmp_path: Path) -> None:
    with TestClient(create_app(_config(tmp_path))) as client:
        for raw in ("1e999", "Infinity", "NaN"):
            body = json.dumps(_event()).replace("5.0", raw)
            headers = {"content-type": "application/json"}
            assert client.post("/score", content=body, headers=headers).status_code == 422
        response = client.post("/score", json=_event(ts=time.time() * 1000))
        assert response.status_code == 422
        assert "future" in response.json()["detail"]
        assert client.get("/state").json()["tracked_entities"] == 0


def test_rate_limit_spares_health_checks(tmp_path: Path) -> None:
    app = create_app(_config(tmp_path, api={"max_requests_per_minute_per_ip": 3}))
    with TestClient(app) as client:
        assert [client.get("/state").status_code for _ in range(4)] == [200, 200, 200, 429]
        assert all(client.get("/health/live").status_code == 200 for _ in range(10))


def test_rate_limiter_refills_and_forgets_old_clients() -> None:
    limiter = RateLimiter(per_minute=60, max_clients=5)
    assert sum(limiter.allow("a", 0.0) for _ in range(100)) == 60
    assert not limiter.allow("a", 0.5)
    assert limiter.allow("a", 1.6)
    for i in range(50):
        limiter.allow(f"c{i}", 2.0)
    assert len(limiter._buckets) == 5


def test_cors_is_off_unless_configured(tmp_path: Path) -> None:
    origin = {"origin": "https://dash.example"}
    with TestClient(create_app(_config(tmp_path))) as client:
        assert "access-control-allow-origin" not in client.get("/health", headers=origin).headers
    app = create_app(_config(tmp_path, api={"cors_allowed_origins": ["https://dash.example"]}))
    with TestClient(app) as client:
        allowed = client.get("/health", headers=origin).headers["access-control-allow-origin"]
        assert allowed == "https://dash.example"


def test_shutdown_saves_state(tmp_path: Path) -> None:
    snapshot = tmp_path / "s" / "snap.json"
    path = _config(tmp_path, state={"snapshot": {"path": str(snapshot)}})
    with TestClient(create_app(path)) as client:
        client.post("/score", json=_event())
        assert not snapshot.exists()
    assert build_state(path).runtime.last_event_ts is not None


def test_failed_stream_restarts_and_shows_in_readiness(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    attempts = 0

    class Flaky:
        async def stream(self) -> Any:
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise ConnectionError("broker down")
            return
            yield

    monkeypatch.setattr(runner, "_build_source", lambda _cfg: (Flaky(), False))
    state = build_state(_config(tmp_path))
    asyncio.run(asyncio.wait_for(run_stream_forever(state, initial_backoff_s=0.01), 5))
    assert attempts == 3
    assert state.runtime.stream_status == "finished"

    app = create_app(_config(tmp_path, api={"start_background_stream": True}))
    attempts = -100
    with TestClient(app) as client:
        deadline = time.time() + 5
        while client.get("/health/ready").status_code != 503 and time.time() < deadline:
            time.sleep(0.01)
        ready, live = client.get("/health/ready"), client.get("/health/live")
    assert ready.status_code == 503
    assert ready.json()["stream_status"] == "failed"
    assert live.status_code == 200


def test_logs_are_one_json_object_per_line(capfd: pytest.CaptureFixture[str]) -> None:
    import logging

    from src.monitoring.logger import configure_logging

    configure_logging("INFO")
    runner.structlog.get_logger("svc").info("from_service", count=1)
    logging.getLogger("uvicorn.error").warning("from %s", "library")
    lines = [json.loads(line) for line in capfd.readouterr().err.splitlines()]
    assert [x["event"] for x in lines] == ["from_service", "from library"]
    assert all(x["level"] and x["timestamp"] for x in lines)
