from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol

import numpy as np
from sklearn.ensemble import IsolationForest

from src.models.small_batch_forest import SmallBatchForest

# Up to about this many events, SmallBatchForest is faster than scikit-learn.
SMALL_BATCH = 128


class AnomalyModel(Protocol):
    def fit(self, x: np.ndarray) -> None: ...
    def score(self, x: np.ndarray) -> np.ndarray: ...


@dataclass
class IsolationForestModel:
    n_estimators: int
    contamination: float
    random_state: int

    def __post_init__(self) -> None:
        # Decision: IsolationForest is common in prod for unsupervised anomaly scoring.
        # It is *not* truly online, so we treat it as a stable scoring model and avoid blind retraining.
        self._m = IsolationForest(
            n_estimators=self.n_estimators,
            contamination=self.contamination,
            random_state=self.random_state,
            # One thread: scoring a few events is far cheaper than starting a thread pool.
            n_jobs=1,
        )
        self._small: SmallBatchForest | None = None

    def fit(self, x: np.ndarray) -> None:
        self._small = None
        self._m.fit(x)
        small = SmallBatchForest(self._m)
        sample = x[:200]
        # It relies on how scikit-learn builds its trees. If a new version changes that, do without.
        if np.array_equal(small.score_samples(sample), self._m.score_samples(sample)):
            self._small = small

    def score(self, x: np.ndarray) -> np.ndarray:
        # IsolationForest: higher = more normal; we invert to anomaly-like positive score later.
        if self._small is not None and len(x) <= SMALL_BATCH:
            return self._small.score_samples(x)
        return self._m.score_samples(x)


@dataclass
class ZScoreModel:
    """Fallback fully-online baseline: z-score of a single aggregate feature vector norm.
    Not as strong, but stable and incremental.

    We keep it to show how you'd swap models via config, and for deterministic testing.
    """

    mean_: float = 0.0
    var_: float = 1.0
    n_: int = 0

    def fit(self, x: np.ndarray) -> None:
        # Fit incremental mean/var over vector norms
        norms = np.linalg.norm(x, axis=1)
        for v in norms:
            self.update(float(v))

    def update(self, v: float) -> None:
        self.n_ += 1
        delta = v - self.mean_
        self.mean_ += delta / self.n_
        delta2 = v - self.mean_
        self.var_ += delta * delta2

    def score(self, x: np.ndarray) -> np.ndarray:
        norms = np.linalg.norm(x, axis=1)
        denom = np.sqrt(max(1e-9, self.var_ / max(1, self.n_ - 1)))
        z = (norms - self.mean_) / denom
        # Higher z => more anomalous
        return z
