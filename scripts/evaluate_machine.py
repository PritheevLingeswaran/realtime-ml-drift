"""Does learning from reports also work for a machine? Real sensor data of a metro compressor.

    python scripts/evaluate_machine.py

MetroPT-3 (UCI, CC BY 4.0): the sensors of one compressor on a train in Porto, February to August
2020, and the four air leaks its operator reported. The models learn from everything until 15 May,
which includes the first leak. Then they are tested on the months with the other three. The model
settings are the ones chosen for payments, and one reading per minute is used.
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import zipfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np

from scripts.evaluate_public_data import average_precision, fetch
from src.feature_engineering.featurizer import Row
from src.models.fraud_model import TrainingData, train_and_test
from src.schemas.event_schema import BaseEvent
from src.schemas.use_case import UseCase
from src.streaming.runner import _in_burn_in, build_state

CONFIG = "configs/public_metro.yaml"
EVERY = 6  # The file has a reading every ten seconds.
SENSORS = {
    "compressor_pressure": "TP2",
    "panel_pressure": "TP3",
    "separator_pressure": "H1",
    "dryer_pressure": "DV_pressure",
    "oil_temperature": "Oil_temperature",
    "motor_current": "Motor_current",
}
SWITCHES = {"low_pressure_switch": "LPS", "oil_level_switch": "Oil_level"}
# From the description that comes with the data.
FAILURES = [
    ("2020-04-18 00:00", "2020-04-18 23:59"),
    ("2020-05-29 23:30", "2020-05-30 06:00"),
    ("2020-06-05 10:00", "2020-06-07 14:30"),
    ("2020-07-15 14:30", "2020-07-15 19:00"),
]
TEST_START = "2020-05-15 00:00"
ALERT_RATES = (0.01, 0.03)


def unix(text: str) -> float:
    return datetime.fromisoformat(text).replace(tzinfo=UTC).timestamp()


def load(path: Path, case: UseCase) -> list[BaseEvent]:
    event_model = case.event_model()
    with zipfile.ZipFile(path) as z, z.open("MetroPT3(AirCompressor).csv") as f:
        rows = csv.DictReader(io.TextIOWrapper(f, encoding="utf-8"))
        return [
            event_model(
                event_id=str(i),
                ts=unix(r["timestamp"]),
                entity_id="compressor 1",
                **{name: float(r[column]) for name, column in SENSORS.items()},
                **{name: "on" if float(r[column]) else "off" for name, column in SWITCHES.items()},
            )
            for i, r in enumerate(rows)
            if i % EVERY == 0
        ]


def quality(scores: np.ndarray, ts: np.ndarray, failing: np.ndarray) -> dict[str, Any]:
    result: dict[str, Any] = {"average_precision": average_precision(failing, scores)}
    order = np.argsort(-scores, kind="stable")
    weeks = (ts[-1] - ts[0]) / (7 * 86400)
    for rate in ALERT_RATES:
        flagged = np.zeros(len(scores), dtype=bool)
        flagged[order[: int(rate * len(scores))]] = True
        false_days = len(np.unique(ts[flagged & ~failing] // 86400))
        failures = []
        for start, end in FAILURES[1:]:
            inside = (ts >= unix(start)) & (ts <= unix(end))
            hits = ts[inside & flagged]
            failures.append(
                {
                    "start": start,
                    "readings": int(inside.sum()),
                    "share_flagged": float(flagged[inside].mean()),
                    "hours_to_first_alert": float((hits[0] - unix(start)) / 3600) if len(hits) else None,
                }
            )
        result[f"flagging {rate:.0%}"] = {
            "precision": float(failing[flagged].mean()),
            "recall": float(flagged[failing].mean()),
            "days_per_week_with_a_false_alert": false_days / weeks,
            "failures": failures,
        }
    return result


def evaluate(events: list[BaseEvent]) -> dict[str, Any]:
    state = build_state(CONFIG, allow_restore=False)
    rows: list[Row] = []
    times: list[float] = []
    for e in events:
        feats = state.featurizer.ingest_and_featurize(e)
        # Right after a pause, there is no history to compare with.
        if not _in_burn_in(state, e):
            rows.append(state.featurizer.with_context(feats, e))
            times.append(e.ts)
    ts = np.array(times)
    failing = np.zeros(len(ts), dtype=bool)
    for start, end in FAILURES:
        failing |= (ts >= unix(start)) & (ts <= unix(end))
    old = ts < unix(TEST_START)
    learn = [r for r, o in zip(rows, old, strict=True) if o]
    test = [r for r, o in zip(rows, old, strict=True) if not o]

    numeric = [*state.featurizer.enabled_features, "hour"]
    data = TrainingData(learn, failing[old], np.ones(len(learn)), ts[old], np.zeros(len(learn), dtype=bool))
    learned = train_and_test(data, numeric, state.featurizer.categories, state.feedback.cfg.min_frauds)
    # Trained on the most recent readings, as POST /admin/model/train does.
    names = state.featurizer.enabled_features
    recent = learn[-state.models.cfg.train_events :]
    anomaly = state.models.fit_anomaly_model(np.array([[float(r[n]) for n in names] for r in recent]))
    unusual = [raw for i in range(0, len(test), 2000) for _, raw in anomaly.score_batch(test[i : i + 2000])]
    return {
        "learned_from": {"readings": len(learn), "during_a_failure": int(failing[old].sum())},
        "tested_on": {"readings": len(test), "during_a_failure": int(failing[~old].sum())},
        "anomaly_model": quality(np.array(unusual), ts[~old], failing[~old]),
        "learned_model": quality(learned.raw_scores(test), ts[~old], failing[~old]),
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", type=Path)
    args = p.parse_args()
    case = build_state(CONFIG, allow_restore=False).use_case
    text = json.dumps(evaluate(load(fetch("metro"), case)), indent=2)
    print(text)
    if args.out:
        args.out.write_text(text + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
