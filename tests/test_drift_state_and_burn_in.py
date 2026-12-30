from __future__ import annotations

import asyncio

from src.schemas.event_schema import Event
from src.streaming.runner import build_state, process_event, process_events_batch
from tests.test_drift_monitor_pipeline import FEATURES, build_monitor


def test_drift_stays_active_between_evaluations() -> None:
    mon = build_monitor()
    for i in range(100):
        base = (i % 10) / 100.0
        mon.update(feats=dict.fromkeys(FEATURES, 0.1 + base), score=0.2 + base, ts=float(i))

    verdict = False
    held_true = 0
    for i in range(150):
        st = mon.update(feats=dict.fromkeys(FEATURES, 4.0), score=0.9, ts=100.0 + i)
        if st.drift_evaluated:
            verdict = st.drift_active
        else:
            assert st.drift_active is verdict
            held_true += int(st.drift_active)
    assert held_true > 0


def _event(i: int) -> Event:
    return Event(
        event_id=f"e{i}", ts=1000.0 + i, entity_id=f"a{i % 3}", amount=10.0 + i % 7, merchant_id="m",
        merchant_category="food", country="US", channel="web", device_type="ios", drift_tag=None,
    )


def test_model_is_not_fitted_during_burn_in() -> None:
    for batched in (False, True):
        state = build_state("configs/demo.yaml", allow_restore=False)
        events = [_event(i) for i in range(70)]
        if batched:
            asyncio.run(process_events_batch(state, events))
        else:
            for e in events:
                asyncio.run(process_event(state, e))
        # burn_in_seconds is 60 and events are 1s apart, so only the last 10 are used for fitting.
        assert len(state.scorer._warm_X) == 10
