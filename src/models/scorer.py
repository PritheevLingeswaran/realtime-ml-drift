from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from src.feature_engineering.featurizer import Row
from src.models.anomaly_model import IsolationForestModel, ZScoreModel
from src.models.normalization import ScoreNormalizer


@dataclass
class ModelScorer:
    model_type: str
    enabled_features: list[str]
    warmup_events: int
    iforest_params: dict[str, float | int]

    kind = "anomaly"

    def __post_init__(self) -> None:
        if self.model_type == "isolation_forest":
            self.model = IsolationForestModel(
                n_estimators=int(self.iforest_params["n_estimators"]),
                contamination=float(self.iforest_params["contamination"]),
                random_state=int(self.iforest_params["random_state"]),
            )
        elif self.model_type == "zscore":
            self.model = ZScoreModel()
        else:
            raise ValueError(f"Unknown model type: {self.model_type}")

        self.normalizer = ScoreNormalizer()
        self._warm_X: list[np.ndarray] = []
        # Kept so that a snapshot can rebuild the exact same model without unpickling anything.
        self._train_X: np.ndarray | None = None
        self._ready = False
        self._typical: Row | None = None
        self.details: dict[str, object] = {}

    @property
    def typical(self) -> Row | None:
        """The usual value of each feature, to explain scores."""
        if self._typical is None and self._train_X is not None:
            medians = np.median(self._train_X, axis=0).tolist()
            self._typical = dict(zip(self.enabled_features, medians, strict=True))
        return self._typical

    @property
    def ready(self) -> bool:
        return self._ready

    def _vec(self, feats: Row) -> np.ndarray:
        arr = np.array([float(feats[k]) for k in self.enabled_features], dtype=float)

        # Guardrail: sklearn can't handle inf/nan and can choke on huge magnitudes
        arr = np.nan_to_num(arr, nan=0.0, posinf=1e6, neginf=-1e6)
        arr = np.clip(arr, -1e6, 1e6)
        return arr

    def warmup_update(self, feats: Row) -> None:
        if self._ready:
            return
        self._warm_X.append(self._vec(feats))
        if len(self._warm_X) >= self.warmup_events:
            self.fit(np.vstack(self._warm_X))
            self._warm_X.clear()

    def fit(self, x: np.ndarray) -> None:
        """Fit the model and the score scale on one row per event."""
        x = np.clip(np.nan_to_num(x, nan=0.0, posinf=1e6, neginf=-1e6), -1e6, 1e6)
        self.model.fit(x)
        raw = self.model.score(x)

        # If IsolationForest: raw higher => normal; invert to anomaly-like
        if self.model_type == "isolation_forest":
            raw = -raw

        self.normalizer.fit(raw)
        self._train_X = x
        self._typical = None
        self._ready = True

    def score(self, feats: Row) -> tuple[float, float]:
        """Return (normalized_score, raw_score_anomaly_like)."""
        x = self._vec(feats).reshape(1, -1)
        raw = self.model.score(x).reshape(-1)
        if self.model_type == "isolation_forest":
            raw = -raw  # anomaly-like
        norm = float(self.normalizer.transform(raw)[0])
        return norm, float(raw[0])

    def score_batch(self, feats_batch: list[Row]) -> list[tuple[float, float]]:
        """Vectorized scoring for a batch of already-featurized events.

        Why: model inference is one of the highest-frequency steps; batching
        reduces Python overhead while preserving per-event outputs.
        """
        if not feats_batch:
            return []
        x = np.vstack([self._vec(feats) for feats in feats_batch])
        raw = self.model.score(x).reshape(-1)
        if self.model_type == "isolation_forest":
            raw = -raw  # anomaly-like
        norm = self.normalizer.transform(raw)
        return [(float(norm[i]), float(raw[i])) for i in range(len(feats_batch))]

    def snapshot_state(self) -> dict[str, object]:
        mean, std = self.normalizer.state()
        state: dict[str, object] = {
            "kind": self.kind,
            "ready": bool(self._ready),
            "normalizer_mean": float(mean),
            "normalizer_std": float(std),
            "warm_x": [row.tolist() for row in self._warm_X],
            "train_x": self._train_X.tolist() if self._train_X is not None else None,
        }
        if isinstance(self.model, ZScoreModel):
            state["zscore"] = [self.model.mean_, self.model.var_, self.model.n_]
        return state

    def load_snapshot_state(self, state: dict[str, object]) -> None:
        self.normalizer.load_state(
            float(state.get("normalizer_mean", 0.0)),  # type: ignore[arg-type]
            float(state.get("normalizer_std", 1.0)),  # type: ignore[arg-type]
        )
        self._warm_X = [np.asarray(row, dtype=float) for row in state.get("warm_x") or []]  # type: ignore[attr-defined]
        train_x = state.get("train_x")
        self._train_X = np.asarray(train_x, dtype=float) if train_x is not None else None
        self._typical = None

        # The model must be the one the drift reference was built with. A model trained on other
        # data gives different scores, which would look like drift after every restart.
        ready = bool(state.get("ready", False))
        if isinstance(self.model, ZScoreModel):
            if "zscore" in state:
                mean, var, n = state["zscore"]  # type: ignore[misc]
                self.model.mean_, self.model.var_, self.model.n_ = float(mean), float(var), int(n)
        elif ready and self._train_X is not None:
            # Same data and random_state give the same forest.
            self.model.fit(self._train_X)
        else:
            ready = False
        self._ready = ready
