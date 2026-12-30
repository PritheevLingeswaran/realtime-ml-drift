from __future__ import annotations

import json
import random

import pytest

from src.drift.monitor import DriftMonitor
from src.drift.raw_inputs import RawInputConfig, RawInputDetector
from src.streaming.runner import build_state

HOUR = 3600.0
DAY = 24 * HOUR


def _day_night_row(rng: random.Random, ts: float) -> dict:
    """Small daytime purchases, large ones at night."""
    night = ts % DAY < 8 * HOUR
    return {
        "amount": rng.lognormvariate(4.5 if night else 3.0, 0.5),
        "merchant_category": rng.choice(["fuel", "hotel"] if night else ["food", "books"]),
    }


def _feed(det: RawInputDetector, rng: random.Random, start: float, end: float, at=None) -> int:
    """Send one event a minute. Return the number of evaluations with active drift."""
    active, ts, i = 0, start, 0
    while ts < end:
        det.observe(_day_night_row(rng, ts if at is None else at), ts)
        i += 1
        if i % 100 == 0:
            active += det.evaluate()
        ts += 60.0
    return active


def _detector(cycle: str, **kw) -> RawInputDetector:
    return RawInputDetector(RawInputConfig(cycle=cycle, window_events=400, reference_events=1000, **kw))


def test_day_and_night_look_like_drift_only_without_a_cycle() -> None:
    assert _feed(_detector("none"), random.Random(1), 0, 6 * DAY) > 0
    assert _feed(_detector("day"), random.Random(1), 0, 6 * DAY) == 0


def test_night_purchases_at_noon_are_drift() -> None:
    # Every value is normal for some hour, so a reference without hours could not notice this.
    det, rng = _detector("day"), random.Random(2)
    noon = 3 * DAY + 12 * HOUR
    assert _feed(det, rng, 0, noon) == 0
    assert _feed(det, rng, noon, noon + 8 * HOUR, at=0.0) > 0
    assert set(det.reasons) >= {"amount:ks", "merchant_category:psi"}


def test_weekends_have_their_own_reference() -> None:
    det = _detector("week")
    saturday = 2 * DAY + 5 * HOUR  # 3 January 1970
    assert det._slot(saturday) == det._slot(saturday + DAY) == 29
    assert det._slot(saturday - DAY) == det._slot(saturday + 2 * DAY) == 5


def test_reference_covers_the_whole_cycle_even_if_one_clock_is_wrong() -> None:
    det, rng = _detector("day"), random.Random(3)
    _feed(det, rng, 0, 20 * HOUR)
    det.observe(_day_night_row(rng, 0.0), 400 * DAY)
    _feed(det, rng, 20 * HOUR, 23 * HOUR)
    assert not det.ready
    _feed(det, rng, 23 * HOUR, 25 * HOUR)
    assert det.ready


def test_hours_missing_from_the_reference_are_not_judged() -> None:
    det, rng = _detector("day"), random.Random(4)
    for day in range(3):
        _feed(det, rng, day * DAY + 8 * HOUR, day * DAY + 20 * HOUR)
    assert det.ready
    assert _feed(det, rng, 4 * DAY, 4 * DAY + 7 * HOUR) == 0


def test_reference_sample_is_limited_and_spread_over_the_period() -> None:
    det = _detector("day", reference_events_per_hour=50, reference_cycles=4)
    rng = random.Random(5)
    ts = 0.0
    while not det.ready:
        det.observe({"amount": ts // DAY, "merchant_category": "x"}, ts)
        ts += 60.0 + rng.random()
    assert len(det._ref_slots) == 24 * 50
    per_day = [det._ref["amount"].count(d) for d in (0.0, 1.0, 2.0, 3.0)]
    assert min(per_day) > 200


def test_restart_while_learning_changes_nothing() -> None:
    whole, rng = _detector("day", reference_events_per_hour=100), random.Random(6)
    _feed(whole, rng, 0, 15 * HOUR)
    restored = _detector("day", reference_events_per_hour=100)
    restored.load_snapshot_state(json.loads(json.dumps(whole.snapshot_state())))
    state = rng.getstate()
    for det in (whole, restored):
        rng.setstate(state)
        _feed(det, rng, 15 * HOUR, 3 * DAY)
    assert whole.ready and whole.stats
    assert restored.snapshot_state() == whole.snapshot_state()
    assert restored.stats == whole.stats


def test_snapshot_with_another_cycle_is_ignored() -> None:
    det = _detector("none")
    _feed(det, random.Random(7), 0, DAY)
    other = _detector("day")
    other.load_snapshot_state(det.snapshot_state())
    assert not other.ready and not other._ref_slots


def test_accepting_new_traffic_learns_a_full_new_cycle() -> None:
    det, rng = _detector("day"), random.Random(8)
    noon = 2 * DAY + 12 * HOUR
    _feed(det, rng, 0, noon)
    _feed(det, rng, noon, noon + 8 * HOUR, at=0.0)
    assert det.active
    det.refresh_reference()
    assert not det.active and not det.ready and not det.reasons


def _monitor_with_small_drift() -> DriftMonitor:
    return build_state("configs/demo.yaml", allow_restore=False).drift


def _update(monitor: DriftMonitor, rng: random.Random, n: int, new: float) -> list[tuple[bool, bool]]:
    out = []
    for i in range(n):
        raw = {
            "amount": rng.lognormvariate(3.2, 0.55),
            "merchant_category": "new" if rng.random() < new else rng.choice("abcd"),
            "country": "US",
            "channel": "web",
            "device_type": "ios",
        }
        feats = {name: rng.gauss(0, 1) for name in monitor.feature_names}
        s = monitor.update(feats=feats, score=rng.random(), ts=float(i), raw=raw)
        out.append((s.drift_active, s.small_drift_active))
    return out


@pytest.fixture(scope="module")
def after_small_change() -> DriftMonitor:
    monitor, rng = _monitor_with_small_drift(), random.Random(9)
    assert not any(any(x) for x in _update(monitor, rng, 12000, 0.0))
    # Too rare for the short window: its PSI limit needs about 2.5%.
    verdicts = _update(monitor, rng, 6000, 0.01)
    assert not any(drift for drift, _ in verdicts)
    assert verdicts[-1][1]
    return monitor


def test_small_change_only_warns(after_small_change: DriftMonitor) -> None:
    assert after_small_change.state.small_drift_reasons == ["merchant_category:psi"]
    assert after_small_change.state.drift_reasons == []


def test_small_drift_survives_a_restart_and_ends_when_accepted(after_small_change: DriftMonitor) -> None:
    restored = _monitor_with_small_drift()
    restored.load_snapshot_state(json.loads(json.dumps(after_small_change.snapshot_state())))
    assert restored.state.small_drift_reasons == ["merchant_category:psi"]
    assert restored.state.small_drift_active and not restored.state.drift_active

    restored.refresh_reference()
    assert not restored.state.small_drift_active
    assert not any(small for _, small in _update(restored, random.Random(10), 9000, 0.01))


def test_small_drift_uses_the_raw_input_settings_it_does_not_override() -> None:
    cfg = _monitor_with_small_drift().cfg
    assert cfg.small_drift.categorical_fields == cfg.raw_inputs.categorical_fields
    assert cfg.small_drift.window_events > cfg.raw_inputs.window_events
