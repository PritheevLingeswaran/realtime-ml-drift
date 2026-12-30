from __future__ import annotations

import json
import random

import pytest
from pydantic import ValidationError

from src.feature_engineering.window_store import EntityWindowStore, WindowConfig
from src.schemas.event_schema import Event


def _event(i: int, ts: float, entity: str = "a", amount: float = 10.0) -> Event:
    return Event(
        event_id=f"e{i}", ts=ts, entity_id=entity, amount=amount, merchant_id=f"m{i % 5}",
        merchant_category="food", country="US", channel="web",
    )


def _store(**kw: int) -> EntityWindowStore:
    return EntityWindowStore(WindowConfig(**{"window_seconds": 100, "max_events_per_entity": 50, **kw}))


def test_time_since_last_measures_the_previous_event() -> None:
    store = _store()
    seen = []
    for i, ts in enumerate([1000.0, 1007.0, 1007.5, 1500.0]):
        e = _event(i, ts)
        store.add(e)
        seen.append(store.compute_features(e)["time_since_last"])
    # No earlier event, or one older than the window, counts as a full window.
    assert seen == [100.0, 7.0, 0.5, 100.0]


def test_idle_entities_are_forgotten() -> None:
    store = _store()
    for i in range(5000):
        store.add(_event(i, 1000.0 + i, entity=f"once_{i}"))
    assert len(store) <= 101


def test_entity_count_is_capped_and_keeps_the_most_recent() -> None:
    store = _store(max_entities=10)
    for i in range(100):
        store.add(_event(i, 1000.0, entity=f"x{i}"))
    assert len(store) == 10
    assert len(list(store.get_window("x99"))) == 1
    assert not list(store.get_window("x0"))


def test_late_event_does_not_evict_active_entities() -> None:
    store = _store()
    store.add(_event(0, 1000.0, entity="active"))
    store.add(_event(1, 10.0, entity="late"))
    assert len(list(store.get_window("active"))) == 1


def test_snapshot_round_trip_gives_identical_features() -> None:
    rng = random.Random(3)
    store = _store(max_events_per_entity=8)
    for i in range(500):
        store.add(_event(i, 1000.0 + i, entity=f"a{rng.randrange(6)}", amount=rng.uniform(1, 90)))
    restored = _store(max_events_per_entity=8)
    restored.load_snapshot_state(json.loads(json.dumps(store.snapshot_state())))
    for entity in range(6):
        probe = _event(9999, 1501.0, entity=f"a{entity}")
        for s in (store, restored):
            s.add(probe)
        assert restored.compute_features(probe) == pytest.approx(store.compute_features(probe))


@pytest.mark.parametrize(
    "bad",
    [
        {"amount": float("inf")}, {"amount": float("nan")}, {"amount": 1e13}, {"amount": -1},
        {"ts": float("inf")}, {"ts": float("nan")}, {"ts": -1}, {"entity_id": ""},
        {"entity_id": "x" * 257}, {"merchant_category": "x" * 129},
    ],
)
def test_values_that_would_corrupt_state_are_rejected(bad: dict) -> None:
    with pytest.raises(ValidationError):
        Event(**{**_event(1, 1000.0).model_dump(), **bad})
