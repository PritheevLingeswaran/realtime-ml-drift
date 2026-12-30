from __future__ import annotations

import csv
import io
import random
import zipfile
from pathlib import Path

import numpy as np
import pytest

from scripts import evaluate_fraud_model as fraud
from scripts import evaluate_public_data as pub


def _cards_zip(path: Path) -> Path:
    header = ["unix_time", "trans_num", "cc_num", "first", "last", "dob", "amt", "merchant", "category", "is_fraud"]
    start = 1325376018
    rows = [
        # Not sorted, and two people who share a rounded card number.
        [start + int(280 * pub.DAY), "t3", "4.6E+15", "B", "Y", "2/2/80", "9.5", "shop", "misc_net", "1"],
        [start, "t1", "4.6E+15", "A", "X", "1/1/80", "5.0", "shop", "gas_transport", "0"],
        [start + int(280 * pub.DAY) - 60, "t2", "4.6E+15", "A", "X", "1/1/80", "7.0", "shop", "home", "0"],
    ]
    text = io.StringIO()
    csv.writer(text).writerows([header, *rows])
    with zipfile.ZipFile(path, "w") as z:
        z.writestr("credit_card_fraud_transactions.csv", text.getvalue())
    return path


def test_cards_are_split_by_time_and_told_apart(tmp_path: Path) -> None:
    path = _cards_zip(tmp_path / "cards.zip")
    dev, test = pub.load_cards(path, "dev"), pub.load_cards(path, "test")
    assert [e.event_id for e, _ in dev] == ["t1"]
    assert [(e.event_id, fraud) for e, fraud in test] == [("t2", False), ("t3", True)]
    assert test[0][0].entity_id == dev[0][0].entity_id != test[1][0].entity_id
    assert [e.channel for e, _ in test] == ["pos", "web"]


def test_changed_file_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pub, "DATA_DIR", tmp_path)
    _cards_zip(tmp_path / "cards.zip")
    with pytest.raises(ValueError, match="unexpected hash"):
        pub.fetch("cards")


def test_label_metrics_match_hand_calculation() -> None:
    labels = np.array([True, False, True, False, True])
    scores = np.array([0.9, 0.8, 0.7, 0.2, 0.1])
    result = pub.label_metrics(labels, scores, scores >= 0.7, ["a", "b", "a", "b", "c"])
    assert result["precision"] == pytest.approx(2 / 3)
    assert result["recall"] == pytest.approx(2 / 3)
    assert (result["cards_caught"], result["cards_with_fraud"]) == (1, 2)
    assert result["average_precision"] == pytest.approx((1 + 2 / 3 + 3 / 5) / 3)


def _purchases(n: int) -> list[pub.LabelledEvent]:
    rng = random.Random(1)
    return [
        (
            pub.Event(
                event_id=str(i),
                ts=1000.0 + i,
                entity_id=str(rng.randrange(50)),
                amount=rng.lognormvariate(3.0, 0.5) * (30 if i % 100 == 0 else 1),
                merchant_id="m",
                merchant_category=rng.choice("abc"),
                country="US",
                channel="web",
            ),
            i % 100 == 0,
        )
        for i in range(n)
    ]


def test_evaluation_leaves_out_warm_up_and_compares_with_a_simple_rule() -> None:
    result = pub.evaluate(_purchases(6000), "configs/base.yaml")
    assert result["events_scored"] == 6000 - 300 - 1500
    assert result["fraud_rate"] == pytest.approx(0.01)
    assert result["service"]["average_precision"] > 5 * result["fraud_rate"]
    # Here every fraud is a very large amount, so the simple rule finds them all.
    assert result["largest_amounts_rule"]["average_precision"] > 0.99
    assert result["largest_amounts_rule"]["alerts"] == result["service"]["alerts"]
    assert result["drift"]["alarms"] == 0


def test_injected_changes_are_counted() -> None:
    events = [e for e, _ in _purchases(24000)]
    result = pub.inject(events, "configs/base.yaml")
    found = result["drift"]["new category, 15% of events"]
    assert found["noticed"] == found["trials"] == pub.INJECTION_STARTS
    assert result["drift"]["new category, 1% of events"]["noticed"] == 0
    small = result["small_drift"]["new category, 1% of events"]
    assert small["noticed"] == small["trials"] > 0


def test_fraud_model_is_tested_on_later_events_only() -> None:
    # Fraud is an ordinary amount in category "c", so it takes labels to find it.
    events = [
        (e.model_copy(update={"amount": min(e.amount, 60.0)}), e.merchant_category == "c" and e.amount > 30)
        for e, _ in _purchases(9000)
    ]
    learn, test = events[:7000], events[7000:]
    result = fraud.evaluate(
        learn, test, "configs/demo.yaml", reported=0.5, with_unknown_kinds=True, log=lambda _: None
    )
    assert result["test_events"] == 2000
    assert result["test_frauds"] == sum(y for _, y in test)
    known = sum(y for _, y in learn)
    assert 0.3 * known < result["frauds_learned_from"] < 0.6 * known
    new, old = result["fraud_model"], result["anomaly_model"]
    assert new["average_precision"] > 0.9 > 0.5 > old["average_precision"]
    assert new["reasons"]["share_where_reasons_are_enough"] == 1.0
    # All fraud is in one category. Without it there is nothing left to learn from.
    assert set(result["frauds_of_a_kind_never_reported_before"]) == {"c"}
