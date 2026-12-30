from __future__ import annotations

import asyncio
import random

from scripts.evaluate_drift_scenarios import make_events
from src.schemas.event_schema import Event
from src.streaming.runner import build_state, process_events_batch


def test_new_category_raises_drift_and_warm_traffic_still_alerts() -> None:
    state = build_state("configs/demo.yaml", allow_restore=False)
    stable, drift = 13000, 1200
    events = make_events(state.config, "new_category", 3, stable, drift, 0)
    out = []
    for i in range(0, len(events), 500):
        out += asyncio.run(process_events_batch(state, events[i : i + 500], source="test"))

    before, during = out[:stable], out[stable:]
    assert not any(o.get("drift_active") for o in before)
    # The adaptive threshold must be reachable once the feature windows are full.
    scored = [o for o in before if o["status"] == "scored"]
    assert 0.002 <= sum(o["is_anomaly"] for o in scored) / len(scored) <= 0.03

    assert during[-1]["drift_active"] is True
    assert during[-1]["drift_reasons"] == ["merchant_category:psi"]

    restored = build_state("configs/demo.yaml", allow_restore=False)
    restored.drift.load_snapshot_state(state.drift.snapshot_state())
    assert restored.drift.state.drift_active is True
    # A restored raw verdict must not be mistaken for a window-feature verdict.
    assert restored.drift._window_active is False


def test_unusual_amount_raises_the_score_of_the_payment_itself() -> None:
    state = build_state("configs/base.yaml", allow_restore=False)
    rng = random.Random(1)

    def event(i: int, amount: float) -> Event:
        return Event(
            event_id=str(i),
            ts=1000.0 + i,
            entity_id=str(i % 20),
            amount=amount,
            merchant_id=rng.choice("mn"),
            merchant_category="food",
            country="US",
            channel="web",
        )

    history = [event(i, rng.lognormvariate(3.0, 0.4)) for i in range(2500)]
    asyncio.run(process_events_batch(state, history, source="test"))
    assert state.scorer.ready
    # The same place in the stream for the same entity: only the amount differs.
    store = state.featurizer.store
    usual, unusual = (store.compute_features(event(2500, amount)) for amount in (20.0, 2000.0))
    scores = [score for score, _ in state.scorer.score_batch([usual, unusual])]
    assert scores[1] > scores[0]
