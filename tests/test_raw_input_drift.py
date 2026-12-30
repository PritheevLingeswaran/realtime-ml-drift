from __future__ import annotations

import random

import pytest

from src.drift.raw_inputs import RawInputConfig, RawInputDetector
from src.streaming.runner import build_state

CATEGORIES = ["grocery", "fuel", "food", "travel"]


def _row(rng: random.Random, *, scale: float = 1.0, spikes: float = 0.0, new: float = 0.0) -> dict:
    amount = rng.lognormvariate(3.2, 0.55) * scale
    if rng.random() < spikes:
        amount *= 12.0
    category = "crypto" if rng.random() < new else rng.choice(CATEGORIES)
    return {"amount": amount, "merchant_category": category}


def _run(det: RawInputDetector, rng: random.Random, n: int, **kw: float) -> int | None:
    """Feed n events, evaluate every 200, and return how many it took to raise drift."""
    for i in range(1, n + 1):
        det.observe(_row(rng, **kw))
        if i % 200 == 0 and det.evaluate():
            return i
    return None


@pytest.mark.parametrize(
    ("drift", "check"),
    [
        ({"scale": 2.0}, "amount:ks"),
        ({"spikes": 0.03}, "amount:tail_ratio"),
        ({"new": 0.15}, "merchant_category:psi"),
    ],
)
def test_each_drift_type_is_caught_by_the_expected_check(drift: dict, check: str) -> None:
    det, rng = RawInputDetector(RawInputConfig()), random.Random(7)
    assert _run(det, rng, 6000) is None
    assert _run(det, rng, 1600, **drift) is not None
    assert check in det.triggered


def test_drift_clears_after_traffic_returns_to_normal() -> None:
    det, rng = RawInputDetector(RawInputConfig()), random.Random(8)
    _run(det, rng, 4000)
    assert _run(det, rng, 1600, new=0.2) is not None
    for i in range(1, 2001):
        det.observe(_row(rng))
        if i % 200 == 0:
            # Drift must always come with a reason, also while it waits to clear.
            assert det.evaluate() is bool(det.reasons)
    assert det.active is False


def test_single_odd_evaluation_does_not_raise_drift() -> None:
    det, rng = RawInputDetector(RawInputConfig(window_events=200)), random.Random(9)
    _run(det, rng, 3000)
    assert _run(det, rng, 200, new=0.5) is None
    assert det.triggered
    assert _run(det, rng, 1000) is None


def test_constant_values_do_not_raise_drift() -> None:
    det = RawInputDetector(RawInputConfig())
    for i in range(1, 4001):
        det.observe({"amount": 10.0, "merchant_category": "food"})
        if i % 200 == 0:
            assert det.evaluate() is False


def test_snapshot_keeps_reference_and_verdict_after_refresh() -> None:
    det, rng = RawInputDetector(RawInputConfig()), random.Random(10)
    _run(det, rng, 4000)
    det.refresh_reference()  # New reference has 1000 events, fewer than reference_events.
    assert _run(det, rng, 1600, new=0.2) is not None

    restored = RawInputDetector(RawInputConfig())
    restored.load_snapshot_state(det.snapshot_state())
    assert restored.ready and restored.active
    assert restored.evaluate() is True


@pytest.mark.parametrize("config", ["base", "dev", "prod", "demo"])
def test_burn_in_defaults_to_the_feature_window(config: str) -> None:
    from src.streaming.runner import _in_burn_in
    from tests.test_drift_state_and_burn_in import _event

    state = build_state(f"configs/{config}.yaml", allow_restore=False)
    window = int(state.config["feature_engineering"]["window_seconds"])
    assert _in_burn_in(state, _event(0))
    assert _in_burn_in(state, _event(window - 1))
    assert not _in_burn_in(state, _event(window))
