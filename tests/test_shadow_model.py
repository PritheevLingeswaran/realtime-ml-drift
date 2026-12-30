from __future__ import annotations

import asyncio
import json
import random
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from src.api.app import create_app
from src.models.shadow import ModelActionError
from src.schemas.event_schema import Event
from src.streaming.runner import (
    ServiceState,
    build_state,
    process_events_batch,
    promote_shadow_model,
    train_shadow_model,
)
from src.streaming.state_store import build_snapshot_payload, restore_snapshot_payload

CONFIG = """
feature_engineering: {window_seconds: 60}
model: {warmup_events: 500, isolation_forest: {n_estimators: 50}}
shadow_model: {train_events: 800, min_shadow_events: 400, comparison_events: 600}
api: {start_background_stream: false}
security: {admin_api_key: test-key}
state: {snapshot: {enabled: false}}
"""
ADMIN = {"x-api-key": "test-key", "x-admin-actor": "ops"}


def _events(start: int, n: int, scale: float = 1.0) -> list[Event]:
    rng = random.Random(start)
    return [
        Event(
            event_id=f"e{i}",
            ts=1000.0 + i,
            entity_id=str(rng.randrange(20)),
            amount=rng.lognormvariate(3.0, 0.5) * scale,
            merchant_id=rng.choice("mnop"),
            merchant_category="food",
            country="US",
            channel="web",
        )
        for i in range(start, start + n)
    ]


def _run(state: ServiceState, events: list[Event]) -> list[dict]:
    out = []
    for i in range(0, len(events), 100):
        out += asyncio.run(process_events_batch(state, events[i : i + 100], source="api"))
    return out


@pytest.fixture
def config(tmp_path: Path) -> str:
    path = tmp_path / "config.yaml"
    path.write_text(CONFIG, encoding="utf-8")
    return str(path)


@pytest.fixture
def state(config: str) -> ServiceState:
    """A service whose traffic has doubled since its model was trained."""
    state = build_state(config, allow_restore=False)
    _run(state, _events(0, 3000))
    _run(state, _events(3000, 1500, scale=2.0))
    return state


def test_shadow_model_changes_nothing_until_it_is_promoted(state: ServiceState, config: str) -> None:
    other = build_state(config, allow_restore=False)
    restore_snapshot_payload(other, json.loads(json.dumps(build_snapshot_payload(state))))
    asyncio.run(train_shadow_model(state))
    events = _events(4500, 700, scale=2.0)
    with_shadow, without = _run(state, events), _run(other, events)
    for a, b in zip(with_shadow, without, strict=True):
        for key in ("score", "threshold", "is_anomaly", "drift_active", "model_version"):
            assert a[key] == b[key]


def test_promotion_switches_scores_and_threshold_and_can_be_undone(state: ServiceState) -> None:
    old = state.scorer
    asyncio.run(train_shadow_model(state))
    new = state.models.shadow
    before = _run(state, _events(4500, 700, scale=2.0))
    # Trained before the amounts doubled, so the old model finds normal events unusual.
    assert sum(o["is_anomaly"] for o in before) > 0.02 * len(before)
    shadow_scores = state.models.shadow_scores()

    promote_shadow_model(state)
    assert state.scorer is new and state.models.shadow is old
    assert state.threshold.threshold == state.threshold.threshold_for(shadow_scores)
    after = _run(state, _events(5200, 700, scale=2.0))
    assert {o["model_version"] for o in after} == {2}
    assert sum(o["is_anomaly"] for o in after) <= 0.03 * len(after)

    promote_shadow_model(state)
    assert state.scorer is old and state.models.shadow is new
    assert _run(state, _events(5900, 1))[0]["model_version"] == 1


def test_a_new_model_does_not_look_like_drift(config: str) -> None:
    state = build_state(config, allow_restore=False)
    _run(state, _events(0, 4500))
    asyncio.run(train_shadow_model(state))
    _run(state, _events(4500, 500))
    reference_features = {k: list(v) for k, v in state.drift._ref_feats.items()}
    promote_shadow_model(state)
    rows = [
        dict(zip(state.drift.feature_names, values, strict=True))
        for values in zip(*(state.drift._ref_feats[k] for k in state.drift.feature_names), strict=True)
    ]
    assert state.drift._ref_scores == [s for s, _ in state.scorer.score_batch(rows)]
    assert state.drift._ref_feats == reference_features
    out = _run(state, _events(5000, 2500))
    assert not any(o["drift_active"] for o in out)
    assert not any(s.triggered for s in state.drift.state.score_stats if s.kind == "psi")


def test_steps_are_refused_while_they_make_no_sense(config: str) -> None:
    state = build_state(config, allow_restore=False)
    with pytest.raises(ModelActionError, match="0 of 800 training events"):
        asyncio.run(train_shadow_model(state))
    for action in (promote_shadow_model, lambda s: s.models.discard()):
        with pytest.raises(ModelActionError, match="no shadow model"):
            action(state)
    _run(state, _events(0, 1500))
    asyncio.run(train_shadow_model(state))
    with pytest.raises(ModelActionError, match="only 0 of 400"):
        promote_shadow_model(state)
    assert state.models.live_version == 1
    state.models.discard()
    assert state.models.shadow is None


def test_two_trainings_cannot_run_at_once(state: ServiceState) -> None:
    async def both() -> list:
        return await asyncio.gather(
            train_shadow_model(state), train_shadow_model(state), return_exceptions=True
        )

    first, second = asyncio.run(both())
    assert first is None
    assert isinstance(second, ModelActionError)
    assert state.models.training is False


def test_restart_keeps_both_models_and_their_comparison(state: ServiceState, config: str) -> None:
    asyncio.run(train_shadow_model(state))
    _run(state, _events(4500, 700, scale=2.0))
    promote_shadow_model(state)
    restored = build_state(config, allow_restore=False)
    restore_snapshot_payload(restored, json.loads(json.dumps(build_snapshot_payload(state))))
    events = _events(5200, 300, scale=2.0)
    for a, b in zip(_run(state, events), _run(restored, events), strict=True):
        assert (a["score"], a["threshold"], a["model_version"]) == (
            b["score"],
            b["threshold"],
            b["model_version"],
        )
    for s in (state, restored):
        assert s.models.live_version == 2 and s.models.shadow_version == 1
    assert state.models._pairs == restored.models._pairs


def test_api_reports_and_protects_model_changes(config: str) -> None:
    app = create_app(config)
    service: ServiceState = app.state.service  # type: ignore[attr-defined]
    _run(service, _events(0, 1500))
    with TestClient(app) as client:
        assert client.get("/admin/model").status_code == 401
        assert client.post("/admin/model/train").status_code == 401
        assert client.post("/admin/model/delete", headers=ADMIN).status_code == 422
        assert client.post("/admin/model/promote", headers=ADMIN).status_code == 409

        trained = client.post("/admin/model/train", headers=ADMIN).json()
        assert (trained["live_version"], trained["shadow_version"]) == (1, 2)
        assert trained["can_promote"] is False and "comparison" not in trained

        _run(service, _events(1500, 500))
        report = client.get("/admin/model", headers=ADMIN).json()
        assert report["can_promote"] is True and report["events_compared"] == 500
        comparison = report["comparison"]
        assert 0 < comparison["shadow_alert_rate"] < 0.05
        only_live = comparison["live_alert_rate"] * 500 - comparison["alerts_from_both"]
        assert len(comparison["latest_only_live"]) == min(10, round(only_live))

        assert client.post("/admin/model/promote", headers=ADMIN).json()["live_version"] == 2
        assert client.get("/state").json()["model_version"] == 2
        assert client.post("/admin/model/discard", headers=ADMIN).json()["shadow_version"] is None
