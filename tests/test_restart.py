from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any

import pytest

from scripts.evaluate_drift_scenarios import make_events
from src.feedback.store import FeedbackStoreError
from src.monitoring import metrics as m
from src.monitoring.alerts import AlertStore
from src.schemas.alert_schema import Alert
from src.schemas.event_schema import Event
from src.streaming import runner
from src.streaming.runner import (
    _in_burn_in,
    build_state,
    process_events_batch,
    save_final_snapshot,
    state_view,
)


@pytest.fixture()
def config(tmp_path: Path) -> str:
    path = tmp_path / "restart.yaml"
    path.write_text(
        json.dumps(
            {
                "streaming": {"event_rate_per_sec": 100, "entity_cardinality": 200},
                "feature_engineering": {"window_seconds": 10},
                "model": {"warmup_events": 500, "isolation_forest": {"n_estimators": 50}},
                "drift": {"reference_window_events": 1000},
                "state": {
                    "snapshot": {"path": str(tmp_path / "s" / "snap.json"), "interval_seconds": 0}
                },
            }
        )
    )
    return str(path)


def _process(state: Any, events: list[Event]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = []
    for i in range(0, len(events), 250):
        out += asyncio.run(process_events_batch(state, events[i : i + 250], source="test"))
    return out


def test_restart_continues_as_if_nothing_happened(config: str) -> None:
    events = make_events(build_state(config).config, "none", 1, 6000, 0, 0)
    running = build_state(config, allow_restore=False)
    _process(running, events[:4000])
    save_final_snapshot(running)

    restarted = build_state(config)
    assert restarted.runtime.restored and restarted.scorer.ready
    # ADWIN is not saved, and it only affects the warning level, not these results.
    keys = ("status", "score", "is_anomaly", "threshold", "drift_active", "drift_reasons")
    expected = _process(running, events[4000:])
    actual = _process(restarted, events[4000:])
    assert [o["status"] for o in actual] == ["scored"] * 2000
    for a, b in zip(actual, expected, strict=True):
        for k in keys:
            assert a[k] == (pytest.approx(b[k]) if isinstance(b[k], float) else b[k])


def test_long_downtime_refills_windows_before_scoring(config: str) -> None:
    state = build_state(config, allow_restore=False)
    events = make_events(state.config, "none", 1, 6000, 0, 0)
    _process(state, events[:4000])
    save_final_snapshot(state)

    later = [e.model_copy(update={"ts": e.ts + 3600}) for e in events[4000:]]
    out = _process(build_state(config), later)
    statuses = [o["status"] for o in out]
    # 10 s of burn-in at 100 events/s, and no new warm-up because the model was restored.
    assert statuses == ["warming_up"] * 1000 + ["scored"] * 1000


def test_one_stale_timestamp_does_not_end_burn_in(config: str) -> None:
    state = build_state(config, allow_restore=False)
    base = make_events(state.config, "none", 1, 1, 0, 0)[0]
    at = [base.ts - 1e6, base.ts, base.ts + 4, base.ts + 9, base.ts + 10, base.ts + 2]
    assert [_in_burn_in(state, base.model_copy(update={"ts": ts})) for ts in at] == [
        True, True, True, True, False, False,
    ]


@pytest.mark.parametrize("damage", ["truncate", "wrong_shape", "model_setting"])
def test_unusable_snapshot_is_set_aside_and_service_starts_clean(config: str, damage: str) -> None:
    state = build_state(config, allow_restore=False)
    _process(state, make_events(state.config, "none", 1, 2500, 0, 0))
    save_final_snapshot(state)
    path = Path(state.snapshot_store.path)  # type: ignore[union-attr]
    if damage == "truncate":
        path.write_bytes(path.read_bytes()[:1000])
    elif damage == "wrong_shape":
        payload = json.loads(path.read_text())
        payload["features"] = {"entities": 7}  # Fails halfway through the restore.
        path.write_text(json.dumps(payload))
    else:
        cfg = json.loads(Path(config).read_text())
        cfg["model"]["isolation_forest"]["n_estimators"] = 60
        Path(config).write_text(json.dumps(cfg))

    clean = build_state(config)
    assert clean.runtime.restored is False
    assert clean.scorer.ready is False
    assert clean.drift.snapshot_state()["ref_scores"] == []
    assert clean.threshold.threshold == clean.config["adaptation"]["initial_threshold"]
    assert not path.exists()
    assert path.with_name("snap.json.rejected").exists()


def test_disk_failure_does_not_stop_scoring(config: str, tmp_path: Path) -> None:
    state = build_state(config, allow_restore=False)
    events = make_events(state.config, "none", 1, 3000, 0, 0)
    blocker = tmp_path / "file"
    blocker.write_text("")
    state.snapshot_store.path = str(blocker / "snap.json")  # type: ignore[union-attr]
    state.alerts.sink_path = str(blocker / "alerts.jsonl")
    state.threshold.cfg.enabled = False
    state.threshold.threshold = 0.5
    before = {
        c: m.ERRORS_TOTAL.labels(component=c)._value.get() for c in ("snapshot", "alert_sink")
    }

    out = _process(state, events)
    state.snapshot_store.close()  # type: ignore[union-attr]
    assert out[-1]["status"] == "scored"
    assert state.alerts.list()
    for component, count in before.items():
        assert m.ERRORS_TOTAL.labels(component=component)._value.get() > count
    assert state.runtime.last_snapshot_unix is None


def test_alert_file_is_rotated(config: str, tmp_path: Path) -> None:
    from src.schemas.alert_schema import Alert

    alerts = build_state(config, allow_restore=False).alerts
    alerts.sink_path, alerts.max_sink_bytes = str(tmp_path / "a.jsonl"), 2000
    for i in range(100):
        alerts.add(
            Alert(
                alert_id=str(i), ts=1.0, entity_id="a", event_id=str(i), score=1.0, threshold=0.5,
                severity="low", reason="test",
            )
        )
    sizes = [p.stat().st_size for p in tmp_path.glob("a.jsonl*")]
    assert len(sizes) == 2
    assert max(sizes) < 2300


def test_a_new_model_never_gets_the_number_of_an_old_one(config: str) -> None:
    state = build_state(config, allow_restore=False)
    _process(state, make_events(state.config, "none", 1, 2500, 0, 0))
    save_final_snapshot(state)
    # The saved state is lost, but the events and what people said about them are not.
    Path(state.snapshot_store.path).unlink()  # type: ignore[union-attr]
    fresh = build_state(config)
    assert fresh.models.live_version == 2  # Or the two models would be mixed up in /feedback/quality.
    save_final_snapshot(fresh)
    assert build_state(config).models.live_version == 2


def _alert(i: int) -> Alert:
    return Alert(
        alert_id=f"a{i}", ts=i, entity_id="x", event_id=f"e{i}", score=1.0, threshold=0.9, severity="low", reason="r",
        drift_state={}, metadata={},
    )  # fmt: skip


def test_smaller_alert_buffer_keeps_the_newest() -> None:
    store = AlertStore(max_size=5, dedupe_size=5)
    for i in range(5):
        store.add(_alert(i))
    smaller = AlertStore(max_size=2, dedupe_size=2)
    smaller.load_state_dict(store.state_dict())
    assert [a.event_id for a in smaller.list()] == ["e4", "e3"]


def test_feedback_that_cannot_be_saved_does_not_stop_the_stream(config: str, monkeypatch: pytest.MonkeyPatch) -> None:
    state = build_state(config, allow_restore=False)
    starts, answers = [], []

    class Source:
        def __init__(self, report: Any) -> None:
            self.report = report

        async def stream(self) -> Any:
            starts.append(1)
            answers.append(await self.report({"e1": True}))
            for event in ():
                yield event

    def full(*_args: Any) -> None:
        raise FeedbackStoreError("disk full")

    monkeypatch.setattr(state.feedback, "label", full)
    monkeypatch.setattr(runner, "_build_source", lambda _config, report, _last_scored: (Source(report), False))
    asyncio.run(asyncio.wait_for(runner.run_stream_forever(state), 5))
    assert (starts, answers, state.runtime.stream_status) == ([1], [["e1"]], "finished")


def test_old_lag_is_forgotten(config: str) -> None:
    state = build_state(config, allow_restore=False)
    now = time.time()
    state.runtime.lag_samples.extend([(now - 600, 2.5)] * 1000 + [(now, 0.001)] * 10)
    assert state_view(state)["processing_lag_p95_seconds"] == 0.001
