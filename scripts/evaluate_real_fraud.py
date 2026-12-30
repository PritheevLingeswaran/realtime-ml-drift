"""Test both models on real card fraud: 284,807 payments over two days in 2013, 492 of them fraud.

    python scripts/evaluate_real_fraud.py

The models learn from the first day and are tested on the second. The model classes and settings are
the ones the service uses. They were chosen on other data and not changed for this test.

The data has no card ids, so the features of the service about a card's history cannot be tested.
Instead there are 28 numbers per payment (V1 to V28), which the bank made from its own, secret
features. So two sets of inputs are compared:
- "amount and hour": all that this service could know here
- "with bank features": what the same models can do with better inputs
"""

from __future__ import annotations

import argparse
import csv
import json
from pathlib import Path
from typing import Any

import numpy as np

from scripts.evaluate_public_data import DAY, average_precision, fetch
from src.feature_engineering.featurizer import Row
from src.models.fraud_model import TrainingData, train_and_test
from src.models.scorer import ModelScorer
from src.utils.config import load_config

BANK_FEATURES = [f"V{i}" for i in range(1, 29)]
INPUTS = {
    "amount and hour": ["amount", "hour"],
    "with bank features": ["amount", "hour", *BANK_FEATURES],
}
# The default alert rate of the service, and one close to the real share of fraud.
ALERT_RATES = (0.01, 0.002)


def load(path: Path) -> tuple[list[Row], np.ndarray, np.ndarray]:
    """Rows, fraud labels and seconds since the first payment, in order of time."""
    rows: list[Row] = []
    fraud, seconds = [], []
    with path.open(newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            t = float(r["Time"])
            row: Row = {name: float(r[name]) for name in BANK_FEATURES}
            row |= {"amount": float(r["Amount"]), "hour": t % DAY // 3600}
            row |= {"merchant_category": "?", "country": "?", "channel": "?", "device_type": "?"}
            rows.append(row)
            fraud.append(r["Class"] == "1")
            seconds.append(t)
    return rows, np.array(fraud), np.array(seconds)


def quality(scores: np.ndarray, fraud: np.ndarray) -> dict[str, Any]:
    order = np.argsort(-scores, kind="stable")
    result: dict[str, Any] = {"average_precision": average_precision(fraud, scores)}
    rng = np.random.default_rng(0)
    for rate in ALERT_RATES:
        alerts = int(rate * len(scores))
        flagged = np.zeros(len(scores), dtype=bool)
        flagged[order[:alerts]] = True
        found = flagged[fraud]
        # How much recall could differ with another couple of hundred frauds of the same kind.
        repeated = rng.choice(found, (2000, len(found))).mean(axis=1)
        result[f"flagging {rate:.1%}"] = {
            "alerts": alerts,
            "precision": float(found.sum() / alerts),
            "recall": float(found.mean()),
            "recall_95_percent_range": np.quantile(repeated, [0.025, 0.975]).tolist(),
        }
    return result


def evaluate(
    rows: list[Row], fraud: np.ndarray, seconds: np.ndarray, reported: float = 1.0
) -> dict[str, Any]:
    cfg = load_config(None).raw
    first_day = seconds < DAY
    learn = [r for r, first in zip(rows, first_day, strict=True) if first]
    test = [r for r, first in zip(rows, first_day, strict=True) if not first]
    truth = fraud[~first_day]
    known = fraud[first_day] & (np.random.default_rng(0).random(len(learn)) < reported)

    result: dict[str, Any] = {
        "reported_share_of_frauds": reported,
        "learned_from": {"payments": len(learn), "frauds": int(known.sum())},
        "tested_on": {"payments": len(test), "frauds": int(truth.sum())},
        "largest amounts": quality(np.array([float(r["amount"]) for r in test]), truth),
    }
    for name, numeric in INPUTS.items():
        # Trained on the most recent payments, as POST /admin/model/train does.
        anomaly = ModelScorer(
            cfg["model"]["type"], numeric, cfg["model"]["warmup_events"], cfg["model"]["isolation_forest"]
        )
        recent = learn[-int(cfg["shadow_model"]["train_events"]) :]
        anomaly.fit(np.array([[float(r[n]) for n in numeric] for r in recent]))
        data = TrainingData(
            rows=learn,
            is_fraud=known,
            weight=np.ones(len(learn)),
            ts=seconds[first_day],
            was_flagged=np.zeros(len(learn), dtype=bool),
        )
        model = train_and_test(data, numeric, int(cfg["feedback"]["min_frauds"]))
        unusual = np.array([s for i in range(0, len(test), 2000) for s, _ in anomaly.score_batch(test[i : i + 2000])])
        result[name] = {
            "anomaly model": quality(unusual, truth),
            "fraud model": quality(model.raw_scores(test), truth),
        }
    return result


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", type=Path)
    args = p.parse_args()
    data = load(fetch("ulb"))
    result = {"all_reported": evaluate(*data), "40_percent_reported": evaluate(*data, reported=0.4)}
    text = json.dumps(result, indent=2)
    print(text)
    if args.out:
        args.out.write_text(text + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
