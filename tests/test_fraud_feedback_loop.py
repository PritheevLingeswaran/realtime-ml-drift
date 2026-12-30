"""From an alert, to an answer, to a model that learned from it, through the API."""

from __future__ import annotations

import asyncio
import random
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from src.api.app import create_app
from src.monitoring import metrics as m
from src.schemas.event_schema import Event
from src.streaming.runner import ServiceState, process_events_batch
from tests.test_shadow_model import ADMIN

CONFIG = """
feature_engineering: {{window_seconds: 60}}
model: {{warmup_events: 500, isolation_forest: {{n_estimators: 50}}}}
shadow_model: {{train_events: 800, min_shadow_events: 400, comparison_events: 600}}
feedback: {{label_delay_seconds: 0, min_frauds: 40}}
api: {{start_background_stream: false}}
security: {{admin_api_key: test-key}}
state: {{snapshot: {{path: "{path}"}}}}
"""


def _is_fraud(e: Event) -> bool:
    # Ordinary amounts, so that only someone who knows about this fraud can find it.
    return e.merchant_category == "games" and e.channel == "mobile" and e.amount > 20


def _events(start: int, n: int) -> list[Event]:
    rng = random.Random(start)
    return [
        Event(
            event_id=f"e{i}",
            ts=1000.0 + i,
            entity_id=str(rng.randrange(20)),
            amount=rng.lognormvariate(3.0, 0.5),
            merchant_id=rng.choice("mnop"),
            merchant_category=rng.choices(["food", "travel", "games"], [10, 10, 1])[0],
            country="US",
            channel=rng.choice(["web", "mobile"]),
        )
        for i in range(start, start + n)
    ]


def _run(app: object, events: list[Event]) -> list[dict]:
    service: ServiceState = app.state.service  # type: ignore[attr-defined]
    out = []
    for i in range(0, len(events), 100):
        out += asyncio.run(process_events_batch(service, events[i : i + 100], source="api"))
    return out


def _report(client: TestClient, events: list[Event]) -> None:
    frauds = [{"event_id": e.event_id, "is_fraud": True} for e in events if _is_fraud(e)]
    response = client.post("/feedback", json={"labels": frauds}, headers=ADMIN)
    assert response.json() == {
        "status": "ok", "actor": "ops", "saved": len(frauds), "unknown_event_ids": []
    }  # fmt: skip


def _recall(events: list[Event], out: list[dict]) -> float:
    found = [o["is_anomaly"] for e, o in zip(events, out, strict=True) if _is_fraud(e)]
    return sum(found) / len(found)


@pytest.fixture
def config(tmp_path: Path) -> str:
    path = tmp_path / "config.yaml"
    path.write_text(CONFIG.format(path=(tmp_path / "snapshot.json").as_posix()), encoding="utf-8")
    return str(path)


def test_the_service_learns_from_feedback(config: str) -> None:
    app = create_app(config)
    with TestClient(app) as client:
        warm_up, events = _events(0, 700), _events(700, 3300)
        _run(app, warm_up)
        before = _recall(events, _run(app, events))
        assert before < 0.3
        refused = client.post("/admin/model/train?kind=fraud", headers=ADMIN)
        assert refused.status_code == 409 and "0 known frauds" in refused.json()["detail"]
        _report(client, events)

        trained = client.post("/admin/model/train?kind=fraud", headers=ADMIN).json()
        assert (trained["live_kind"], trained["shadow_kind"]) == ("anomaly", "fraud")
        test = trained["shadow_details"]["test_on_newest_events"]
        assert test["new_model"]["recall"] > test["alerts_that_were_sent"]["recall"] + 0.3
        shadow_run = _run(app, _events(4000, 500))
        assert {o["model_version"] for o in shadow_run} == {1}
        promoted = client.post("/admin/model/promote", headers=ADMIN).json()
        assert (promoted["live_kind"], promoted["shadow_kind"]) == ("fraud", "anomaly")
        assert client.get("/state").json()["model_kind"] == "fraud"

        # The same number of alerts as before now finds far more fraud.
        events = _events(4500, 1000)
        out = _run(app, events)
        assert _recall(events, out) > before + 0.2
        assert sum(o["is_anomaly"] for o in out) < 0.05 * len(out)
        flagged = next(o for o in out if o["is_anomaly"])
        assert "merchant category is games" in flagged["reasons"]
        alert = next(
            a for a in client.get("/alerts").json() if a["event_id"] == flagged["event_id"]
        )
        assert alert["reason"] == "; ".join(flagged["reasons"])
        assert alert["reasons"][0]["score_without"] < alert["score"]
        # The new model scoring in another way must not look like a change of the traffic.
        assert not any(o["drift_active"] for o in out)

        _report(client, events)
        versions = client.get("/feedback/quality", headers=ADMIN).json()["models"]
        assert [v["model_version"] for v in versions] == [1, 2]
        assert versions[1]["recall"] > versions[0]["recall"] + 0.2

    # Nothing of this is lost by a restart.
    restarted = create_app(config)
    service: ServiceState = restarted.state.service  # type: ignore[attr-defined]
    assert service.runtime.restored and service.scorer.kind == "fraud"
    events = _events(5500, 300)
    for a, b in zip(_run(app, events), _run(restarted, events), strict=True):
        assert (a["score"], a["threshold"], a["reasons"]) == (b["score"], b["threshold"], b["reasons"])
    with TestClient(restarted) as client:
        back = client.post("/admin/model/promote", headers=ADMIN).json()
        assert (back["live_kind"], back["live_version"]) == ("anomaly", 1)
        quality = client.get("/feedback/quality", headers=ADMIN).json()["models"]
        assert quality[0]["known_frauds"] == versions[0]["known_frauds"]


def test_feedback_is_protected_and_checked(config: str) -> None:
    app = create_app(config)
    label = {"labels": [{"event_id": "e900", "is_fraud": False}]}
    with TestClient(app) as client:
        _run(app, _events(0, 1000))
        assert client.post("/feedback", json=label).status_code == 401
        assert client.get("/feedback/quality").status_code == 401
        assert client.post("/feedback", json={"labels": []}, headers=ADMIN).status_code == 422
        unknown = {"labels": [{"event_id": "x", "is_fraud": True}]}
        assert client.post("/feedback", json=unknown, headers=ADMIN).status_code == 404

        def counted() -> float:
            return sum(
                m.FEEDBACK_TOTAL.labels(is_fraud="false", was_flagged=f)._value.get()
                for f in ("true", "false")
            )

        before = counted()
        for _ in range(2):  # The second time is not news.
            assert client.post("/feedback", json=label, headers=ADMIN).json()["saved"] == 1
        assert counted() == before + 1


def test_unreadable_feedback_file_is_reported_and_scoring_goes_on(config: str, tmp_path: Path) -> None:
    (tmp_path / "snapshot.feedback.db").write_bytes(b"this is not a database" * 100)
    app = create_app(config)
    with TestClient(app) as client:
        out = _run(app, _events(0, 1500))
        assert out[-1]["status"] == "scored"
        assert client.get("/feedback/quality", headers=ADMIN).status_code == 503
        assert client.post("/admin/model/train?kind=fraud", headers=ADMIN).status_code == 503
