from __future__ import annotations

import threading
from pathlib import Path

import pytest

from src.feedback import store as store_module
from src.feedback.store import DAY_S, FeedbackConfig, FeedbackStore, FeedbackStoreError


def _store(path: Path | None = None, **settings: float) -> tuple[FeedbackStore, list[Exception]]:
    errors: list[Exception] = []
    cfg = FeedbackConfig(path=None if path is None else str(path), **settings)  # type: ignore[arg-type]
    return FeedbackStore(cfg, errors.append), errors


def _remember(store: FeedbackStore, ids: range, day: float = 0.0, version: int = 1) -> None:
    """Every tenth event is flagged."""
    for i in ids:
        store.remember(f"e{i}", day * DAY_S + i, 0.5, i % 10 == 0, version, {"amount": float(i)})
    store.flush()


def test_quality_counts_what_people_answered() -> None:
    store, errors = _store()
    _remember(store, range(100))
    _remember(store, range(100, 200), version=2)
    # Of the ten alerts of version 1, three were checked and two were fraud. Two frauds were missed.
    found, unknown = store.label(
        {"e0": True, "e10": True, "e20": False, "e1": True, "e2": True, "nope": True}, "ann"
    )
    assert unknown == ["nope"]
    assert [(f["was_flagged"], f["is_new"]) for f in found] == [(True, True)] * 3 + [(False, True)] * 2
    first, second = store.quality(30)["models"]
    assert (first["events"], first["alerts"], first["alerts_checked"]) == (100, 10, 3)
    assert (first["precision"], first["recall"]) == (2 / 3, 2 / 4)
    assert (second["model_version"], second["precision"], second["recall"]) == (2, None, None)
    # An answer can be corrected, and repeating it changes nothing.
    assert store.label({"e10": False}, "bob")[0][0]["is_new"] is True
    assert store.label({"e10": False}, "bob")[0][0]["is_new"] is False
    assert store.quality(30)["models"][0]["precision"] == 1 / 3
    assert errors == []


def test_silence_means_wrong_where_problems_report_themselves() -> None:
    store, errors = _store(label_delay_seconds=50, problems_report_themselves=True)
    _remember(store, range(100))
    store.label({"e0": True, "e90": True}, "stream")
    # Alerts are e0, e10, ... e90. The newest event is 99, so silence counts up to 48: e10, e20, e30, e40.
    # e50 to e80 may still be reported.
    [model] = store.quality(30)["models"]
    assert (model["alerts"], model["alerts_checked"], model["precision"]) == (10, 6, 2 / 6)
    assert errors == []


def test_events_nobody_had_time_to_report_are_not_called_normal() -> None:
    store, _ = _store(label_delay_seconds=7 * DAY_S)
    _remember(store, range(100), day=0)
    _remember(store, range(100, 200), day=20)
    store.label({"e5": True, "e105": True}, "ann")
    data = store.training_data(["amount"])
    assert [r["amount"] for r in data.rows] == [float(i) for i in range(100)]
    assert data.is_fraud.tolist() == [i == 5 for i in range(100)]
    assert data.was_flagged.sum() == 10
    # Events from before a feature was added cannot be used.
    assert store.training_data(["amount", "new_feature"]).rows == []


def test_sampled_events_stand_for_all_events() -> None:
    store, _ = _store(label_delay_seconds=0)
    _remember(store, range(1000))
    store.label({f"e{i}": True for i in range(0, 1000, 100)}, "ann")
    data = store._ask(store._training_data, ["amount"], 99)
    assert data.is_fraud.sum() == 10 and len(data.rows) == 109
    assert data.weight[~data.is_fraud].sum() == pytest.approx(990)
    assert data.weight[data.is_fraud].tolist() == [1.0] * 10


def test_old_events_are_forgotten_but_known_frauds_are_not() -> None:
    store, _ = _store(max_events=300)
    _remember(store, range(200))
    store.label({"e3": True, "e4": False}, "ann")
    _remember(store, range(200, 1000))
    _, unknown = store.label({"e3": True, "e4": False, "e699": True, "e700": True}, "ann")
    assert unknown == ["e4", "e699"]


def test_events_and_answers_survive_a_restart(tmp_path: Path) -> None:
    path = tmp_path / "state" / "feedback.db"
    store, _ = _store(path)
    store.remember("e1", 1.0, 0.9, True, 1, {"amount": 1.0})
    store.close()
    store, errors = _store(path)
    # Sent again after a crash. The score that people acted on must stay.
    store.remember("e1", 1.0, 0.1, False, 2, {"amount": 1.0})
    store.flush()
    assert store.label({"e1": True}, "ann")[0][0]["was_flagged"] is True
    store.close()
    assert store.quality(1)["models"][0]["model_version"] == 1  # Still usable after close.
    store.close()
    assert errors == []


def test_a_broken_disk_does_not_stop_scoring(tmp_path: Path) -> None:
    (tmp_path / "file").write_text("not a directory")
    store, errors = _store(tmp_path / "file" / "feedback.db")
    _remember(store, range(store_module.FLUSH_EVENTS + 1))
    with pytest.raises(FeedbackStoreError):
        store.label({"e1": True}, "ann")
    store.close()
    assert len(errors) == 3  # Two writes and one question.


def test_a_slow_disk_does_not_fill_the_memory(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(store_module, "MAX_WAITING_WRITES", 2)
    store, errors = _store()
    disk = threading.Event()
    store._worker.submit(disk.wait)
    for start in (0, 10, 20):
        _remember(store, range(start, start + 10))
    assert len(errors) == 1
    disk.set()
    assert store.quality(1)["models"][0]["events"] == 20
    _remember(store, range(30, 40))
    assert store.quality(1)["models"][0]["events"] == 30
