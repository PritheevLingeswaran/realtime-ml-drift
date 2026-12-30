from __future__ import annotations

import json

import numpy as np
import pytest

from src.feature_engineering.featurizer import Row
from src.models.errors import ModelActionError
from src.models.fraud_model import (
    SCORE_AT_99TH_PERCENTILE,
    FraudScorer,
    TrainingData,
    compare_on_newest,
    train_and_test,
)

NUMERIC = ["amount", "count", "hour"]
CATEGORICAL = ["merchant_category", "country", "channel", "device_type"]


def _data(n: int = 6000, seed: int = 0) -> TrainingData:
    """Fraud is an ordinary amount, but at night and in one category. Nothing about it is unusual."""
    rng = np.random.default_rng(seed)
    rows: list[Row] = [
        {
            "amount": float(rng.lognormal(3.0, 0.5)),
            "count": float(rng.poisson(2)),
            "hour": float(rng.integers(24)),
            "merchant_category": str(rng.choice(["food", "games", "travel"])),
            "country": "US",
            "channel": "web",
            "device_type": "ios",
        }
        for _ in range(n)
    ]
    fraud = np.array(
        [r["hour"] < 3 and r["merchant_category"] == "games" and r["amount"] > 25 for r in rows]
    )
    # The live model flags large amounts, which has nothing to do with this fraud.
    flagged = np.array([r["amount"] > 60 for r in rows])
    return TrainingData(rows, fraud, np.where(fraud, 1.0, 4.0), np.arange(n, dtype=float), flagged)


@pytest.fixture(scope="module")
def data() -> TrainingData:
    return _data()


@pytest.fixture(scope="module")
def scorer(data: TrainingData) -> FraudScorer:
    return train_and_test(data, NUMERIC, CATEGORICAL, min_frauds=50)


def test_it_finds_fraud_that_looks_ordinary(scorer: FraudScorer) -> None:
    new = _data(seed=1)
    scores = np.array([s for s, _ in scorer.score_batch(new.rows)])
    assert scores[new.is_fraud].min() > np.quantile(scores[~new.is_fraud], 0.99)
    test = scorer.details["test_on_newest_events"]
    assert test["alerts_that_were_sent"]["recall"] < 0.3
    assert test["new_model"]["recall"] > 0.9
    # Both send the same number of alerts, so that the comparison is fair.
    newest = data_after(_data(), test["tested_on_events"])
    assert test["alerts"] == int(newest.weight[newest.was_flagged].sum())


def data_after(data: TrainingData, events: int) -> TrainingData:
    """The newest events that together stand for this many."""
    from_the_end = np.cumsum(data.weight[::-1])[::-1]
    return data.select(from_the_end <= events + 0.5)


def test_scores_fit_the_limits_of_the_threshold(data: TrainingData, scorer: FraudScorer) -> None:
    scores = np.array([s for s, _ in scorer.score_batch(data.rows)])
    repeated = np.repeat(scores, data.weight.astype(int))
    assert np.quantile(repeated, 0.99) == pytest.approx(SCORE_AT_99TH_PERCENTILE, abs=0.005)
    assert np.quantile(repeated, 0.5) == pytest.approx(0.5, abs=0.01)


def test_a_saved_model_gives_the_same_scores(data: TrainingData, scorer: FraudScorer) -> None:
    loaded = FraudScorer.from_state(json.loads(json.dumps(scorer.snapshot_state())))
    assert loaded.score_batch(data.rows[:500]) == scorer.score_batch(data.rows[:500])
    assert loaded.score(data.rows[0]) == scorer.score_batch(data.rows)[0]
    assert loaded.typical == scorer.typical and loaded.details == scorer.details


def test_unknown_categories_and_empty_batches_are_scored(
    data: TrainingData, scorer: FraudScorer
) -> None:
    score, _ = scorer.score({**data.rows[0], "merchant_category": "never seen", "country": "??"})
    assert 0.0 <= score <= 1.0
    assert scorer.score_batch([]) == []


def test_too_little_feedback_is_refused(data: TrainingData) -> None:
    frauds = int(data.is_fraud.sum())
    with pytest.raises(ModelActionError, match=f"{frauds} known frauds"):
        train_and_test(data, NUMERIC, CATEGORICAL, min_frauds=frauds + 1)
    only_frauds = data.select(data.is_fraud)
    with pytest.raises(ModelActionError, match="0 other events"):
        train_and_test(only_frauds, NUMERIC, CATEGORICAL, min_frauds=50)
    nothing = data.select(np.zeros(len(data.rows), dtype=bool))
    with pytest.raises(ModelActionError, match="0 known frauds"):
        train_and_test(nothing, NUMERIC, CATEGORICAL, min_frauds=50)


def test_frauds_at_a_single_moment_cannot_be_split_by_time(data: TrainingData) -> None:
    ts = np.where(data.is_fraud, 100.0, data.ts)
    same_time = TrainingData(data.rows, data.is_fraud, data.weight, ts, data.was_flagged)
    assert compare_on_newest(same_time, NUMERIC, CATEGORICAL) is None
    details = train_and_test(same_time, NUMERIC, CATEGORICAL, min_frauds=50).details
    assert details["test_on_newest_events"] is None
