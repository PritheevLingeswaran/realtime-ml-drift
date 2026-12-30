from __future__ import annotations

from dataclasses import dataclass, field

from src.feature_engineering.window_store import EntityWindowStore
from src.schemas.event_schema import BaseEvent

# Everything known about one event when it is scored: numbers by feature name, and its categories.
Row = dict[str, float | str]


@dataclass
class Featurizer:
    store: EntityWindowStore
    enabled_features: list[str]
    categories: list[str] = field(default_factory=list)

    def ingest_and_featurize(self, e: BaseEvent) -> dict[str, float]:
        # Streaming-safe: update state first, then compute using *prior* (see store implementation)
        self.store.add(e)
        feats = self.store.compute_features(e)
        # Config-driven output: only emit requested features
        return {k: float(feats[k]) for k in self.enabled_features}

    def with_context(self, feats: dict[str, float], e: BaseEvent) -> Row:
        """Add what only the fraud model uses. The anomaly model and drift checks ignore it."""
        row: Row = {**feats, "hour": float(e.ts % 86400 // 3600)}
        for name in self.categories:
            row[name] = getattr(e, name)
        return row
