from __future__ import annotations

import math
from collections import OrderedDict, deque
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import Any, NamedTuple

from src.schemas.event_schema import BaseEvent

# Numbers are summed as whole millionths. Adding and removing floats leaves tiny errors behind,
# so equal values would give a standard deviation of 3e-7 instead of 0. The model then learns
# from that noise, and a restart changes scores.
_SCALE = 1_000_000


@dataclass
class WindowConfig:
    window_seconds: int
    max_events_per_entity: int
    max_entities: int = 200_000
    # Fields of the event that are summed, and fields whose different values are counted.
    numbers: tuple[str, ...] = ("amount",)
    counted: tuple[str, ...] = ("merchant_id", "country")


class WindowEvent(NamedTuple):
    """The parts of an event that window features need. Keeps memory and snapshots small."""

    event_id: str
    ts: float
    numbers: tuple[float, ...]
    counted: tuple[str, ...]

    @property
    def units(self) -> list[int]:
        return [round(x * _SCALE) for x in self.numbers]


@dataclass
class _EntityStats:
    """Incremental bounded stats for one entity window.

    Why this structure:
    - Avoid per-event list copies and full-window scans for common aggregates.
    - Preserve bounded memory via deque maxlen + time eviction.
    - Keep exact uniq-counts with reference maps and safe decrements on eviction.
    """

    max_events: int
    n_numbers: int
    n_counted: int
    events: deque[WindowEvent] = field(init=False)
    sum_units: list[int] = field(init=False)
    sumsq_units: list[int] = field(init=False)
    counts: list[dict[str, int]] = field(init=False)
    last_event_ts: float = 0.0

    def __post_init__(self) -> None:
        self.events = deque(maxlen=self.max_events)
        self.sum_units = [0] * self.n_numbers
        self.sumsq_units = [0] * self.n_numbers
        self.counts = [{} for _ in range(self.n_counted)]

    def append(self, e: WindowEvent) -> None:
        # Drop the oldest event by hand, so that the aggregates stay exact at capacity.
        if len(self.events) == self.max_events:
            self.pop_oldest()
        self.events.append(e)
        for i, units in enumerate(e.units):
            self.sum_units[i] += units
            self.sumsq_units[i] += units * units
        for counts, key in zip(self.counts, e.counted, strict=True):
            counts[key] = counts.get(key, 0) + 1
        self.last_event_ts = max(self.last_event_ts, e.ts)

    def pop_oldest(self) -> None:
        e = self.events.popleft()
        for i, units in enumerate(e.units):
            self.sum_units[i] -= units
            self.sumsq_units[i] -= units * units
        for counts, key in zip(self.counts, e.counted, strict=True):
            _decrement(counts, key)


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
        self._number_names = [(n, f"{n}_sum", f"{n}_mean", f"{n}_std", f"{n}_change") for n in cfg.numbers]
        self._counted_names = [f"unique_{n}" for n in cfg.counted]
        # Ordered from least to most recently active, so idle entities are always at the front.
        self._entities: OrderedDict[str, _EntityStats] = OrderedDict()

    def __len__(self) -> int:
        return len(self._entities)

    def _new_stats(self) -> _EntityStats:
        cfg = self.cfg
        return _EntityStats(cfg.max_events_per_entity, len(cfg.numbers), len(cfg.counted))

    def add(self, e: BaseEvent) -> None:
        st = self._entities.get(e.entity_id)
        if st is None:
            st = self._entities[e.entity_id] = self._new_stats()
        else:
            self._entities.move_to_end(e.entity_id)

        numbers = tuple(getattr(e, n) for n in self.cfg.numbers)
        counted = tuple(getattr(e, n) for n in self.cfg.counted)
        st.append(WindowEvent(e.event_id, e.ts, numbers, counted))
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

    def compute_features(self, e: BaseEvent) -> dict[str, float]:
        """Compute features for event e using window that includes e.

        Safety behavior is preserved: if the most recent event is the current event,
        window features are computed on strictly prior events only. The numbers are the event's own:
        without them, an unusual value could only raise the score of the next event.
        """
        window = float(self.cfg.window_seconds)
        out = {n: float(getattr(e, n)) for n in self.cfg.numbers}
        st = self._entities.get(e.entity_id)
        cnt = len(st.events) if st is not None else 0
        # Leave out the current event when it is at the tail, to avoid leakage.
        tail = st.events[-1] if st is not None and cnt and st.events[-1].event_id == e.event_id else None
        if tail is not None:
            cnt -= 1
        if st is None or cnt == 0:
            out["count"] = 0.0
            for _, *parts in self._number_names:
                out.update(dict.fromkeys(parts, 0.0))
            out.update(dict.fromkeys(self._counted_names, 0.0))
            # Capped at the window: anything older has been forgotten anyway.
            out["time_since_last"] = window
            out["rate_per_min"] = 0.0
            return out

        out["count"] = float(cnt)
        tail_units = tail.units if tail is not None else [0] * len(self._number_names)
        for i, (n, sum_name, mean_name, std_name, change_name) in enumerate(self._number_names):
            units = tail_units[i]
            sum_units = st.sum_units[i] - units
            sumsq_units = st.sumsq_units[i] - units * units
            # Exact integer arithmetic until the final division, so this is never negative.
            variance_times_cnt_squared = cnt * sumsq_units - sum_units * sum_units
            out[sum_name] = sum_units / _SCALE
            mean = sum_units / (cnt * _SCALE)
            out[mean_name] = mean
            out[change_name] = out[n] - mean
            out[std_name] = math.sqrt(variance_times_cnt_squared) / (cnt * _SCALE)
        for i, name in enumerate(self._counted_names):
            only_tail = tail is not None and st.counts[i][tail.counted[i]] == 1
            out[name] = float(len(st.counts[i]) - int(only_tail))
        previous = st.events[-2] if tail is not None else st.events[-1]
        out["time_since_last"] = float(min(window, max(0.0, e.ts - previous.ts)))
        out["rate_per_min"] = float((cnt / max(1.0, e.ts - st.events[0].ts)) * 60.0)
        return out

    def snapshot_state(self) -> dict[str, Any]:
        # Why: bounded per-entity state must survive restart to avoid feature cold-start regressions.
        # Aggregates are left out, because loading recomputes them from the events. Events are
        # immutable, so they are shared instead of copied: this runs between two events.
        return {"entities": [[k, list(st.events)] for k, st in self._entities.items()]}

    def load_snapshot_state(self, state: dict[str, Any]) -> None:
        self._entities.clear()
        for entity_id, rows in state.get("entities", []):
            st = self._new_stats()
            for event_id, ts, numbers, counted in rows:
                st.append(WindowEvent(event_id, ts, tuple(numbers), tuple(counted)))
            self._entities[str(entity_id)] = st
