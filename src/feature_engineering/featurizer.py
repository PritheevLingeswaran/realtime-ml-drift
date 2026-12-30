from __future__ import annotations

from dataclasses import dataclass

from src.feature_engineering.window_store import EntityWindowStore
from src.schemas.event_schema import Event

# Everything known about one event when it is scored: numbers by feature name, and its categories.
Row = dict[str, float | str]

CATEGORY_FIELDS = ("merchant_category", "country", "channel", "device_type")


@dataclass
class Featurizer:
    store: EntityWindowStore
    enabled_features: list[str]

    def ingest_and_featurize(self, e: Event) -> dict[str, float]:
        # Streaming-safe: update state first, then compute using *prior* (see store implementation)
        self.store.add(e)
        feats = self.store.compute_features(e)
        # Config-driven output: only emit requested features
        return {k: float(feats[k]) for k in self.enabled_features}


def with_context(feats: dict[str, float], e: Event) -> Row:
    """Add what only the fraud model uses. The anomaly model and drift checks ignore it."""
    return {
        **feats,
        "hour": float(e.ts % 86400 // 3600),
        "merchant_category": e.merchant_category,
        "country": e.country,
        "channel": e.channel,
        "device_type": e.device_type,
    }
