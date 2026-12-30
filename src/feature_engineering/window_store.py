from __future__ import annotations

import math
from collections import OrderedDict, deque
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any, NamedTuple

from src.schemas.event_schema import Event

# Amounts are summed as whole millionths. Adding and removing floats leaves tiny errors behind,
# so equal amounts would give a standard deviation of 3e-7 instead of 0. The model then learns
# from that noise, and a restart changes scores.
_SCALE = 1_000_000


@dataclass
class WindowConfig:
    window_seconds: int
    max_events_per_entity: int
    max_entities: int = 200_000


class WindowEvent(NamedTuple):
    """The parts of an event that window features need. Keeps memory and snapshots small."""

    event_id: str
    ts: float
    amount: float
    merchant_id: str
    country: str

    @property
    def units(self) -> int:
        return round(self.amount * _SCALE)


@dataclass
class _EntityStats:
    """Incremental bounded stats for one entity window.

    Why this structure:
    - Avoid per-event list copies and full-window scans for common aggregates.
    - Preserve bounded memory via deque maxlen + time eviction.
    - Keep exact uniq-counts with reference maps and safe decrements on eviction.
    """

    max_events: int
    events: deque[WindowEvent] = field(init=False)
    sum_units: int = 0
    sumsq_units: int = 0
    merchant_counts: dict[str, int] = field(default_factory=dict)
    country_counts: dict[str, int] = field(default_factory=dict)
    last_event_ts: float = 0.0

    def __post_init__(self) -> None:
        self.events = deque(maxlen=self.max_events)

    def append(self, e: WindowEvent) -> None:
        # Drop the oldest event by hand, so that the aggregates stay exact at capacity.
        if len(self.events) == self.max_events:
            self.pop_oldest()
        self.events.append(e)
        units = e.units
        self.sum_units += units
        self.sumsq_units += units * units
        self.merchant_counts[e.merchant_id] = self.merchant_counts.get(e.merchant_id, 0) + 1
        self.country_counts[e.country] = self.country_counts.get(e.country, 0) + 1
        self.last_event_ts = max(self.last_event_ts, e.ts)

    def pop_oldest(self) -> None:
        e = self.events.popleft()
        units = e.units
        self.sum_units -= units
        self.sumsq_units -= units * units
        _decrement(self.merchant_counts, e.merchant_id)
        _decrement(self.country_counts, e.country)


def _decrement(counts: dict[str, int], key: str) -> None:
    if counts.get(key, 0) <= 1:
        counts.pop(key, None)
    else:
        counts[key] -= 1


class EntityWindowStore:
    """Bounded per-entity event windows for streaming-safe features.

    Why this design:
    - Bounded memory: max_events_per_entity, idle entities are dropped, and max_entities caps
      the total if a flood of new entity ids arrives.
    - Time-based eviction (window_seconds)
    - No future leakage: only past events are present when computing features
    """

    def __init__(self, cfg: WindowConfig) -> None:
        self.cfg = cfg
        # Ordered from least to most recently active, so idle entities are always at the front.
        self._entities: OrderedDict[str, _EntityStats] = OrderedDict()

    def __len__(self) -> int:
        return len(self._entities)

    def add(self, e: Event) -> None:
        st = self._entities.get(e.entity_id)
        if st is None:
            st = self._entities[e.entity_id] = _EntityStats(self.cfg.max_events_per_entity)
        else:
            self._entities.move_to_end(e.entity_id)

        st.append(WindowEvent(e.event_id, e.ts, e.amount, e.merchant_id, e.country))
        cutoff = e.ts - float(self.cfg.window_seconds)
        while st.events and st.events[0].ts < cutoff:
            st.pop_oldest()
        self._evict_idle(cutoff)

    def _evict_idle(self, cutoff: float) -> None:
        """Forget entities whose whole window has expired. They cannot affect any feature."""
        while self._entities:
            entity_id, st = next(iter(self._entities.items()))
            if st.last_event_ts >= cutoff and len(self._entities) <= self.cfg.max_entities:
                return
            del self._entities[entity_id]

    def get_window(self, entity_id: str) -> Iterable[WindowEvent]:
        st = self._entities.get(entity_id)
        return st.events if st is not None else deque()

    def compute_features(self, e: Event) -> dict[str, float]:
        """Compute features for event e using window that includes e.

        Safety behavior is preserved: if the most recent event is the current event,
        window features are computed on strictly prior events only. "amount" is the event's own.
        """
        window = float(self.cfg.window_seconds)
        empty = {
            # Without this, an unusual amount could only raise the score of the next event.
            "amount": float(e.amount),
            "cnt_5m": 0.0,
            "amt_sum_5m": 0.0,
            "amt_mean_5m": 0.0,
            "amt_std_5m": 0.0,
            "uniq_merchant_5m": 0.0,
            "uniq_country_5m": 0.0,
            # Capped at the window: anything older has been forgotten anyway.
            "time_since_last": window,
            "rate_per_min": 0.0,
        }
        st = self._entities.get(e.entity_id)
        if st is None or not st.events:
            return empty

        cnt = len(st.events)
        sum_units = st.sum_units
        sumsq_units = st.sumsq_units
        uniq_merchant = len(st.merchant_counts)
        uniq_country = len(st.country_counts)
        previous = st.events[-1]

        # Drop current event when present at tail to avoid leakage.
        if previous.event_id == e.event_id:
            cnt -= 1
            if cnt == 0:
                return empty
            tail, previous = previous, st.events[-2]
            units = tail.units
            sum_units -= units
            sumsq_units -= units * units
            uniq_merchant -= int(st.merchant_counts[tail.merchant_id] == 1)
            uniq_country -= int(st.country_counts[tail.country] == 1)

        # Exact integer arithmetic until the final division, so this is never negative.
        variance_times_cnt_squared = cnt * sumsq_units - sum_units * sum_units
        dur = max(1.0, e.ts - st.events[0].ts)
        return {
            "amount": float(e.amount),
            "cnt_5m": float(cnt),
            "amt_sum_5m": sum_units / _SCALE,
            "amt_mean_5m": sum_units / (cnt * _SCALE),
            "amt_std_5m": math.sqrt(variance_times_cnt_squared) / (cnt * _SCALE),
            "uniq_merchant_5m": float(uniq_merchant),
            "uniq_country_5m": float(uniq_country),
            "time_since_last": float(min(window, max(0.0, e.ts - previous.ts))),
            "rate_per_min": float((cnt / dur) * 60.0),
        }

    def snapshot_state(self) -> dict[str, Any]:
        # Why: bounded per-entity state must survive restart to avoid feature cold-start regressions.
        # Aggregates are left out, because loading recomputes them from the events. Events are
        # immutable, so they are shared instead of copied: this runs between two events.
        return {"entities": [[k, list(st.events)] for k, st in self._entities.items()]}

    def load_snapshot_state(self, state: dict[str, Any]) -> None:
        self._entities.clear()
        for entity_id, rows in state.get("entities", []):
            st = _EntityStats(max_events=self.cfg.max_events_per_entity)
            for row in rows:
                st.append(WindowEvent(*row))
            self._entities[str(entity_id)] = st
