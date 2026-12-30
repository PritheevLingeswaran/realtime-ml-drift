"""Replace the model safely: train a second one, let it score along, and let a person decide.

A new model is not automatically a better one, and recent traffic may contain the very attack we
want to catch. So nothing here happens by itself:

1. `train` fits a shadow model on recent events. Its scores are recorded but never used.
2. `report` shows how the alerts of both models differ.
3. `promote` swaps the two. The old model keeps scoring as the shadow, so promoting again is the
   way back.
"""

from __future__ import annotations

import itertools
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import numpy as np

from src.models.scorer import ModelScorer


class ModelActionError(Exception):
    """The requested step is not possible yet. The message says why."""


@dataclass(frozen=True)
class ShadowConfig:
    train_events: int = 5000
    min_shadow_events: int = 2000
    comparison_events: int = 5000


class ShadowModel:
    def __init__(
        self, live: ModelScorer, new_scorer: Callable[[], ModelScorer], cfg: ShadowConfig
    ) -> None:
        self.cfg = cfg
        self.live = live
        self.live_version = 1
        self.shadow: ModelScorer | None = None
        self.shadow_version: int | None = None
        self.training = False
        self._new_scorer = new_scorer
        self._last_version = 1
        self._recent: deque[tuple[float, ...]] = deque(maxlen=cfg.train_events)
        # (event id, live score, shadow score) for events that both models have scored.
        self._pairs: deque[tuple[str, float, float]] = deque(maxlen=cfg.comparison_events)

    def observe(
        self, event_ids: list[str], feats: list[dict[str, float]], live_scores: list[float]
    ) -> None:
        """Call for every scored event."""
        names = self.live.enabled_features
        self._recent.extend(tuple(f[n] for n in names) for f in feats)
        if self.shadow is not None:
            shadow_scores = [s for s, _ in self.shadow.score_batch(feats)]
            self._pairs.extend(zip(event_ids, live_scores, shadow_scores, strict=True))

    def training_data(self) -> np.ndarray:
        if self.training:
            raise ModelActionError("training is already running")
        if len(self._recent) < self.cfg.train_events:
            raise ModelActionError(
                f"only {len(self._recent)} of {self.cfg.train_events} training events collected"
            )
        return np.array(self._recent, dtype=float)

    def fit(self, x: np.ndarray) -> ModelScorer:
        """Slow, and touches no shared state, so it can run in another thread."""
        scorer = self._new_scorer()
        scorer.fit(x)
        return scorer

    def start_shadow(self, scorer: ModelScorer) -> None:
        self._last_version += 1
        self.shadow, self.shadow_version = scorer, self._last_version
        self._pairs.clear()

    def discard(self) -> None:
        if self.shadow is None:
            raise ModelActionError("there is no shadow model")
        self.shadow = self.shadow_version = None
        self._pairs.clear()

    def shadow_scores(self) -> list[float]:
        return [shadow for _, _, shadow in self._pairs]

    def promote(self) -> None:
        if self.shadow is None or self.shadow_version is None:
            raise ModelActionError("there is no shadow model")
        if len(self._pairs) < self.cfg.min_shadow_events:
            raise ModelActionError(
                f"the shadow model has scored only {len(self._pairs)} of "
                f"{self.cfg.min_shadow_events} events needed for a comparison"
            )
        self.live, self.shadow = self.shadow, self.live
        self.live_version, self.shadow_version = self.shadow_version, self.live_version
        swapped = [(event_id, shadow, live) for event_id, live, shadow in self._pairs]
        self._pairs.clear()
        self._pairs.extend(swapped)

    def report(self, live_threshold: float, shadow_threshold: Callable[[list[float]], float]) -> dict:
        out: dict[str, Any] = {
            "live_version": self.live_version,
            "shadow_version": self.shadow_version,
            "training": self.training,
            "training_events_collected": len(self._recent),
            "events_compared": len(self._pairs),
            "can_promote": len(self._pairs) >= self.cfg.min_shadow_events,
        }
        if self._pairs:
            threshold = shadow_threshold(self.shadow_scores())
            live = {event_id for event_id, s, _ in self._pairs if s >= live_threshold}
            shadow = {event_id for event_id, _, s in self._pairs if s >= threshold}
            out["comparison"] = {
                "live_threshold": live_threshold,
                "shadow_threshold": threshold,
                "live_alert_rate": len(live) / len(self._pairs),
                "shadow_alert_rate": len(shadow) / len(self._pairs),
                "alerts_from_both": len(live & shadow),
                # Look some of these up before deciding: they are what would change.
                "latest_only_live": self._latest(live - shadow),
                "latest_only_shadow": self._latest(shadow - live),
            }
        return out

    def _latest(self, event_ids: set[str], limit: int = 10) -> list[str]:
        newest_first = (event_id for event_id, _, _ in reversed(self._pairs) if event_id in event_ids)
        return list(itertools.islice(newest_first, limit))

    def snapshot_state(self) -> dict[str, Any]:
        """Everything except the live model, which is saved as `scorer`."""
        return {
            "live_version": self.live_version,
            "shadow_version": self.shadow_version,
            "last_version": self._last_version,
            "recent": list(self._recent),
            "pairs": list(self._pairs),
            "shadow": self.shadow.snapshot_state() if self.shadow is not None else None,
        }

    def load_snapshot_state(self, payload: dict[str, Any]) -> None:
        self.live_version = int(payload["live_version"])
        self._last_version = int(payload["last_version"])
        self._recent.clear()
        self._recent.extend(tuple(float(v) for v in row) for row in payload["recent"])
        self._pairs.clear()
        self._pairs.extend((str(i), float(a), float(b)) for i, a, b in payload["pairs"])
        self.shadow = self.shadow_version = None
        if payload["shadow"] is not None:
            self.shadow = self._new_scorer()
            self.shadow.load_snapshot_state(payload["shadow"])
            self.shadow_version = int(payload["shadow_version"])
