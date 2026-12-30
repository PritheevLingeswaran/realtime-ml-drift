from __future__ import annotations

import asyncio

from scripts.evaluate_drift_scenarios import make_events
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
