"""A model that learns from events people have marked as fraud, or whatever else is looked for.

The Isolation Forest only knows what is unusual. Fraud is often not very unusual, and unusual
events are mostly not fraud. With enough known frauds, gradient boosted trees find far more of them
(docs/evaluation_public_data.md). They only find the kinds of fraud they were shown, though.
"""

from __future__ import annotations

from collections import Counter
from dataclasses import dataclass
from typing import Any

import numpy as np
from sklearn.ensemble import HistGradientBoostingClassifier

from src.feature_engineering.featurizer import Row
from src.models.errors import ModelActionError
from src.models.flat_trees import FlatTrees, Tree
from src.models.normalization import ScoreNormalizer

# A category value needs this many training events to become an input of its own.
MIN_CATEGORY_EVENTS = 20
MAX_CATEGORY_VALUES = 50
# The adaptive threshold has limits that fit the anomaly model, whose 99th percentile is near 0.97.
SCORE_AT_99TH_PERCENTILE = 0.97
MIN_NORMAL_EVENTS = 500


@dataclass(frozen=True)
class TrainingData:
    """Labelled events, oldest first. Normal events are a sample, so each counts `weight` times."""

    rows: list[Row]
    is_fraud: np.ndarray
    weight: np.ndarray
    ts: np.ndarray
    was_flagged: np.ndarray

    def select(self, chosen: np.ndarray) -> TrainingData:
        return TrainingData(
            [r for r, use in zip(self.rows, chosen, strict=True) if use],
            self.is_fraud[chosen],
            self.weight[chosen],
            self.ts[chosen],
            self.was_flagged[chosen],
        )


def _weighted_quantile(values: np.ndarray, weight: np.ndarray, q: float) -> float:
    order = np.argsort(values)
    share = np.cumsum(weight[order]) / weight.sum()
    return float(values[order][min(len(values) - 1, int(np.searchsorted(share, q)))])


class FraudScorer:
    """Has the same methods as ModelScorer, so that either can be the live or the shadow model."""

    kind = "fraud"
    ready = True

    def __init__(
        self,
        numeric: list[str],
        categories: dict[str, list[str]],
        trees: FlatTrees,
        baseline: float,
        normalizer: ScoreNormalizer,
        typical: Row,
        details: dict[str, Any],
    ) -> None:
        self.numeric = numeric
        self.categories = categories
        self.normalizer = normalizer
        self.typical = typical
        # What is known about its quality, for the person who decides about it.
        self.details = details
        self._trees = trees
        self._baseline = baseline
        self._columns = _category_columns(numeric, categories)

    @classmethod
    def train(cls, data: TrainingData, numeric: list[str], categorical: list[str]) -> FraudScorer:
        categories = {
            f: [
                value
                for value, n in Counter(str(r[f]) for r in data.rows).most_common(MAX_CATEGORY_VALUES)
                if n >= MIN_CATEGORY_EVENTS
            ]
            for f in categorical
        }
        x = _matrix(data.rows, numeric, _category_columns(numeric, categories))
        # Frauds are rare. Without this much regularization a few of them give huge leaf values,
        # and the scores of other events become useless.
        model = HistGradientBoostingClassifier(
            max_iter=100,
            learning_rate=0.1,
            max_leaf_nodes=15,
            min_samples_leaf=20,
            l2_regularization=10.0,
            early_stopping=False,
            random_state=0,
        ).fit(x, data.is_fraud, sample_weight=data.weight)
        trees = FlatTrees(_boosted_tree(p[0].nodes) for p in model._predictors)
        baseline = float(model._baseline_prediction[0, 0])
        raw = trees.sum_values(x, baseline)
        # The lines above read private parts of scikit-learn, which a new version may change.
        if not np.array_equal(raw, model.decision_function(x)):
            raise RuntimeError("The trees of this scikit-learn version cannot be read.")

        middle = _weighted_quantile(raw, data.weight, 0.5)
        high = _weighted_quantile(raw, data.weight, 0.99)
        normalizer = ScoreNormalizer()
        z = float(np.log(SCORE_AT_99TH_PERCENTILE / (1.0 - SCORE_AT_99TH_PERCENTILE)))
        normalizer.load_state(middle, (high - middle) / z)

        normal = [r for r, fraud in zip(data.rows, data.is_fraud, strict=True) if not fraud]
        typical: Row = {n: float(np.median([float(r[n]) for r in normal])) for n in numeric}
        for f in categorical:
            typical[f] = Counter(str(r[f]) for r in normal).most_common(1)[0][0]
        return cls(numeric, categories, trees, baseline, normalizer, typical, {})

    def raw_scores(self, rows: list[Row]) -> np.ndarray:
        """Log-odds of fraud."""
        # In parts, because all trees are walked at once and memory grows with every row.
        parts = [
            self._trees.sum_values(
                _matrix(rows[i : i + 2000], self.numeric, self._columns), self._baseline
            )
            for i in range(0, len(rows), 2000)
        ]
        return np.concatenate(parts) if parts else np.empty(0)

    def score_batch(self, rows: list[Row]) -> list[tuple[float, float]]:
        raw = self.raw_scores(rows)
        return list(zip(self.normalizer.transform(raw).tolist(), raw.tolist(), strict=True))

    def score(self, row: Row) -> tuple[float, float]:
        return self.score_batch([row])[0]

    def snapshot_state(self) -> dict[str, Any]:
        mean, std = self.normalizer.state()
        return {
            "kind": self.kind,
            "numeric": self.numeric,
            "categories": self.categories,
            "trees": self._trees.to_dict(),
            "baseline": self._baseline,
            "normalizer_mean": mean,
            "normalizer_std": std,
            "typical": self.typical,
            "details": self.details,
        }

    @classmethod
    def from_state(cls, state: dict[str, Any]) -> FraudScorer:
        normalizer = ScoreNormalizer()
        normalizer.load_state(state["normalizer_mean"], state["normalizer_std"])
        return cls(
            list(state["numeric"]),
            {f: list(values) for f, values in state["categories"].items()},
            FlatTrees.from_dict(state["trees"]),
            float(state["baseline"]),
            normalizer,
            dict(state["typical"]),
            dict(state["details"]),
        )


def _boosted_tree(nodes: np.ndarray) -> Tree:
    return Tree(
        left=nodes["left"].astype(np.int64),
        right=nodes["right"].astype(np.int64),
        feature=nodes["feature_idx"],
        threshold=nodes["num_threshold"],
        value=nodes["value"],
        is_leaf=nodes["is_leaf"].astype(bool),
        depth=int(nodes["depth"].max()),
    )


def _category_columns(numeric: list[str], categories: dict[str, list[str]]) -> dict[tuple[str, str], int]:
    pairs = [(f, value) for f, values in categories.items() for value in values]
    return {pair: len(numeric) + i for i, pair in enumerate(pairs)}


def _matrix(rows: list[Row], numeric: list[str], columns: dict[tuple[str, str], int]) -> np.ndarray:
    x = np.zeros((len(rows), len(numeric) + len(columns)))
    if rows:
        x[:, : len(numeric)] = [[float(r[n]) for n in numeric] for r in rows]
    fields = sorted({f for f, _ in columns})
    for i, r in enumerate(rows):
        for f in fields:
            column = columns.get((f, str(r[f])))
            if column is not None:  # Values that were rare or unknown in training have no input.
                x[i, column] = 1.0
    return x


def train_and_test(
    data: TrainingData, numeric: list[str], categorical: list[str], min_frauds: int
) -> FraudScorer:
    """Slow, and touches no shared state, so it can run in another thread."""
    frauds, normal = int(data.is_fraud.sum()), int((~data.is_fraud).sum())
    if frauds < min_frauds or normal < MIN_NORMAL_EVENTS:
        raise ModelActionError(
            f"{frauds} known frauds and {normal} other events are old enough to learn from, but "
            f"{min_frauds} and {MIN_NORMAL_EVENTS} are needed"
        )
    test = compare_on_newest(data, numeric, categorical)
    scorer = FraudScorer.train(data, numeric, categorical)
    scorer.details = {
        "frauds_learned_from": frauds,
        "test_on_newest_events": test,
    }
    return scorer


def compare_on_newest(
    data: TrainingData, numeric: list[str], categorical: list[str]
) -> dict[str, Any] | None:
    """Train on older events and test on newer ones, next to the alerts that were really sent.

    Returns None if the frauds are too close together in time to do that. Events without a label count as normal, so both precisions are too low if fraud goes unreported.
    """
    fraud_ts = data.ts[data.is_fraud]
    newest = data.ts > np.quantile(fraud_ts, 0.75)
    old, new = data.select(~newest), data.select(newest)
    if not new.is_fraud.any() or not old.is_fraud.any() or old.is_fraud.all():
        return None
    scores = FraudScorer.train(old, numeric, categorical).raw_scores(new.rows)
    frauds = float(new.is_fraud.sum())
    # Same number of alerts for both, because sending more of them always finds more fraud.
    alerts = float(new.weight[new.was_flagged].sum()) or frauds
    order = np.argsort(-scores, kind="stable")
    flagged = np.zeros(len(scores), dtype=bool)
    flagged[order] = np.cumsum(new.weight[order]) <= alerts

    def quality(chosen: np.ndarray) -> dict[str, float]:
        found = float(new.is_fraud[chosen].sum())
        return {
            "precision": round(found / max(1.0, float(new.weight[chosen].sum())), 4),
            "recall": round(found / frauds, 4),
        }

    return {
        "trained_on_frauds": int(old.is_fraud.sum()),
        "tested_on_frauds": int(frauds),
        "tested_on_events": int(new.weight.sum()),
        "alerts": int(alerts),
        "alerts_that_were_sent": quality(new.was_flagged),
        "new_model": quality(flagged),
    }
