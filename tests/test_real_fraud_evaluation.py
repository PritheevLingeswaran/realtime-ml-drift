from __future__ import annotations

import csv
from pathlib import Path

import numpy as np
import pytest

from scripts import evaluate_real_fraud as real


def _file(path: Path, n: int = 6000) -> Path:
    """Two days of payments. Only V3 tells fraud from the rest. The amount says nothing."""
    rng = np.random.default_rng(0)
    seconds = np.sort(rng.uniform(0, 2 * real.DAY, n))
    with path.open("w", newline="", encoding="utf-8") as f:
        out = csv.writer(f)
        out.writerow(["Time", *real.BANK_FEATURES, "Amount", "Class"])
        for i, t in enumerate(seconds):
            fraud = i % 40 == 0
            v = rng.normal(size=28)
            v[2] += 6.0 * fraud
            out.writerow([t, *v, rng.lognormal(3.0, 0.5), int(fraud)])
    return path


def test_models_learn_from_the_first_day_only(tmp_path: Path) -> None:
    rows, fraud, seconds = real.load(_file(tmp_path / "ulb.csv"))
    result = real.evaluate(rows, fraud, seconds)
    first_day = seconds < real.DAY
    assert result["learned_from"] == {"payments": first_day.sum(), "frauds": fraud[first_day].sum()}
    assert result["tested_on"] == {"payments": (~first_day).sum(), "frauds": fraud[~first_day].sum()}
    assert result["with bank features"]["fraud model"]["average_precision"] > 0.9
    assert result["amount and hour"]["fraud model"]["average_precision"] < 0.1


def test_quality_matches_hand_calculation() -> None:
    scores = np.arange(1000, dtype=float)
    fraud = np.zeros(1000, dtype=bool)
    fraud[[999, 995, 10, 20]] = True
    result = real.quality(scores, fraud)["flagging 1.0%"]
    assert (result["alerts"], result["precision"], result["recall"]) == (10, 0.2, 0.5)
    low, high = result["recall_95_percent_range"]
    assert low == pytest.approx(0.0, abs=0.01) and high == pytest.approx(1.0, abs=0.01)
