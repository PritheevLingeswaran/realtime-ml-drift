from __future__ import annotations

import numpy as np
import pytest
from sklearn.ensemble import IsolationForest

from src.models import anomaly_model
from src.models.anomaly_model import IsolationForestModel
from src.models.small_batch_forest import SmallBatchForest


@pytest.mark.parametrize("rows", [2, 100, 1500])
def test_scores_equal_scikit_learn_exactly(rows: int) -> None:
    rng = np.random.default_rng(rows)
    x = rng.lognormal(1.0, 1.0, (rows, 5))
    x[:, 1] = np.round(x[:, 1])  # Many equal values.
    x[:, 2] = 7.0  # A constant feature cannot be split.
    forest = IsolationForest(n_estimators=50, random_state=1).fit(x)
    query = rng.lognormal(1.0, 1.5, (400, 5))
    # Values exactly on a split are where "<" and "<=" or 32 and 64 bits would differ.
    splits = np.concatenate([e.tree_.threshold[e.tree_.feature == 0] for e in forest.estimators_])
    query[: min(200, len(splits)), 0] = splits[:200]
    query[-1] = 1e6
    query[-2] = -1e6
    np.testing.assert_array_equal(SmallBatchForest(forest).score_samples(query), forest.score_samples(query))


def test_batch_size_does_not_change_scores() -> None:
    x = np.random.default_rng(1).normal(size=(500, 4))
    model = IsolationForestModel(n_estimators=50, contamination=0.01, random_state=1)
    model.fit(x)
    assert model._small is not None
    assert len(x) > anomaly_model.SMALL_BATCH
    np.testing.assert_array_equal(model.score(x), np.concatenate([model.score(row[None]) for row in x]))


def test_falls_back_to_scikit_learn_when_scores_differ(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(SmallBatchForest, "score_samples", lambda self, x: np.zeros(len(x)))
    x = np.random.default_rng(2).normal(size=(300, 4))
    model = IsolationForestModel(n_estimators=20, contamination=0.01, random_state=1)
    model.fit(x)
    assert model._small is None
    np.testing.assert_array_equal(model.score(x[:3]), model._m.score_samples(x[:3]))
