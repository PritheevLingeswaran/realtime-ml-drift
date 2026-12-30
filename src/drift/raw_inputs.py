"""Drift checks on raw event fields.

Why this exists next to the window-feature checks in monitor.py:
- Window features average each entity over minutes, so sudden shifts show up late and rare
  spikes are diluted.
- Fields that are not turned into features (such as merchant_category) are invisible there.

Each check needs both statistical significance and a minimum effect size. Significance alone
would flag tiny, harmless differences; effect size alone would flag sampling noise.

Real traffic also follows the clock: people buy other things at night than at noon. With `cycle`
set, the reference is learned per hour, and recent events are compared only with reference events
from the same hours. Otherwise every morning and evening would look like drift.

monitor.py runs this detector twice: with a short window that raises drift quickly, and with a
long window (`small_drift`) that notices smaller changes but only warns.
"""

from __future__ import annotations

import random
from collections import Counter, deque
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import numpy as np
from scipy.stats import betabinom, chi2

from src.drift.stats import DriftStat, ks_critical_value

DAY_S = 86400.0
CYCLE_LENGTH_S = {"none": 0.0, "day": DAY_S, "week": 7 * DAY_S}
# An hour with fewer reference events than this cannot be judged, so its events are left out.
MIN_EVENTS_PER_SLOT = 30


@dataclass
class RawInputConfig:
    enabled: bool = False
    # none: one reference for all hours. day: one per hour. week: also separates weekends.
    cycle: str = "none"
    # The reference needs this many events and, with a cycle, this much time as well.
    reference_events: int = 2000
    reference_cycles: int = 1
    # With a cycle, a random sample of this size is kept for each hour.
    reference_events_per_hour: int = 1000
    window_events: int = 1000
    min_samples: int = 200
    numeric_fields: list[str] = field(default_factory=lambda: ["amount"])
    categorical_fields: list[str] = field(default_factory=lambda: ["merchant_category"])
    # Chance of a false trigger per evaluation, split evenly across all checks.
    alpha: float = 1e-4
    min_ks: float = 0.10
    min_psi: float = 0.10
    # A value is "extreme" when only this share of reference values is as large.
    tail_fraction: float = 0.005
    min_tail_ratio: float = 3.0
    enter_consecutive: int = 2
    exit_consecutive: int = 2


@dataclass(frozen=True)
class _Matched:
    """The reference, weighted so that its hours match those of the current window."""

    rows: np.ndarray  # Which current events can be judged.
    slot_weights: np.ndarray  # Weight of one reference event, by slot.
    size: float  # Effective number of reference events.


class RawInputDetector:
    """Compares a sliding window of raw events with a fixed reference."""

    def __init__(self, cfg: RawInputConfig) -> None:
        if cfg.cycle not in CYCLE_LENGTH_S:
            raise ValueError(f"Unknown cycle: {cfg.cycle}")
        self.cfg = cfg
        self.fields = [*cfg.numeric_fields, *cfg.categorical_fields]
        self._slots = {"none": 1, "day": 24, "week": 48}[cfg.cycle]
        self._cur: dict[str, deque[Any]] = {
            f: deque(maxlen=cfg.window_events) for f in self.fields
        }
        self._cur_slots: deque[int] = deque(maxlen=cfg.window_events)
        self._trigger_streak = 0
        self._clean_streak = 0
        self.active = False
        self.stats: dict[str, list[DriftStat]] = {}
        self.triggered: list[str] = []
        # Checks behind the current verdict. Kept while a clean evaluation waits for confirmation.
        self.reasons: list[str] = []
        self._start_reference()

    def _start_reference(self) -> None:
        self.ready = False
        self._ref: dict[str, list[Any]] = {f: [] for f in self.fields}
        self._ref_slots: list[int] = []
        # For sampling: rows kept per slot, and events seen per slot.
        self._slot_rows: list[list[int]] = [[] for _ in range(self._slots)]
        self._slot_seen = [0] * self._slots
        self._ref_seen = 0
        self._ref_seen_late = 0
        self._ref_start_ts: float | None = None
        self._rng = random.Random(0)

    def _slot(self, ts: float) -> int:
        if self._slots == 1:
            return 0
        hour = int(ts % DAY_S // 3600)
        if self.cfg.cycle == "day":
            return hour
        # 1 January 1970 was a Thursday, so day 2 and day 3 of each such week are the weekend.
        return hour + 24 * (int(ts // DAY_S) % 7 in (2, 3))

    def observe(self, raw: Mapping[str, Any], ts: float = 0.0) -> None:
        slot = self._slot(ts)
        row = {f: float(raw[f]) for f in self.cfg.numeric_fields}
        row.update({f: str(raw[f]) for f in self.cfg.categorical_fields})
        if self.ready:
            self._cur_slots.append(slot)
            for f, value in row.items():
                self._cur[f].append(value)
            return
        self._add_to_reference(row, slot)
        self._ref_seen += 1
        if self._ref_start_ts is None:
            self._ref_start_ts = ts
        needed_s = CYCLE_LENGTH_S[self.cfg.cycle] * self.cfg.reference_cycles
        self._ref_seen_late += ts - self._ref_start_ts >= needed_s
        # Wait for several late events: a single one may just have a wrong clock.
        enough_time = self._slots == 1 or self._ref_seen_late >= MIN_EVENTS_PER_SLOT
        if self._ref_seen >= self.cfg.reference_events and enough_time:
            self._build_reference()

    def _add_to_reference(self, row: dict[str, Any], slot: int) -> None:
        self._slot_seen[slot] += 1
        rows = self._slot_rows[slot]
        limit = self.cfg.reference_events_per_hour
        if self._slots == 1 or len(rows) < limit:
            rows.append(len(self._ref_slots))
            self._ref_slots.append(slot)
            for f, value in row.items():
                self._ref[f].append(value)
            return
        # Reservoir sampling: every event of this hour has the same chance of being kept.
        pick = self._rng.randrange(self._slot_seen[slot])
        if pick < limit:
            for f, value in row.items():
                self._ref[f][rows[pick]] = value

    def _build_reference(self) -> None:
        slots = np.asarray(self._ref_slots, dtype=int)
        self._ref_slot_sizes = np.bincount(slots, minlength=self._slots)
        self._numeric_ref: dict[str, tuple[np.ndarray, np.ndarray]] = {}
        for f in self.cfg.numeric_fields:
            values = np.asarray(self._ref[f], dtype=float)
            order = np.argsort(values, kind="stable")
            self._numeric_ref[f] = (values[order], slots[order])
        self._category_ref: dict[str, dict[str, np.ndarray]] = {}
        for f in self.cfg.categorical_fields:
            counts: dict[str, np.ndarray] = {}
            for (category, slot), n in Counter(zip(self._ref[f], self._ref_slots, strict=True)).items():
                counts.setdefault(category, np.zeros(self._slots))[slot] = n
            self._category_ref[f] = counts
        self.ready = True

    def _match_hours(self) -> _Matched:
        slots = np.asarray(self._cur_slots, dtype=int)
        known = self._ref_slot_sizes >= min(MIN_EVENTS_PER_SLOT, self.cfg.min_samples)
        rows = known[slots]
        share = np.bincount(slots[rows], minlength=self._slots) / max(1, int(rows.sum()))
        used = share > 0
        weights = np.zeros(self._slots)
        weights[used] = share[used] / self._ref_slot_sizes[used]
        # Kish's formula: uneven weights carry less information than the same number of equal ones.
        squares = float(np.sum(share[used] ** 2 / self._ref_slot_sizes[used]))
        return _Matched(rows, weights, 1.0 / squares if squares > 0 else 0.0)

    def evaluate(self) -> bool:
        """Run all checks and return whether raw-input drift is active."""
        if not self.ready or len(self._cur_slots) < self.cfg.min_samples:
            return self.active
        ref = self._match_hours()
        if int(ref.rows.sum()) < self.cfg.min_samples:
            return self.active

        n_checks = 2 * len(self.cfg.numeric_fields) + len(self.cfg.categorical_fields)
        alpha = self.cfg.alpha / max(1, n_checks)
        self.stats = {}
        for f in self.cfg.numeric_fields:
            cur = np.sort(np.asarray(self._cur[f], dtype=float)[ref.rows])
            values, slots = self._numeric_ref[f]
            weights = ref.slot_weights[slots]
            self.stats[f] = [
                self._shape_check(values, weights, ref.size, cur, alpha),
                self._tail_check(values, weights, ref.size, cur, alpha),
            ]
        for f in self.cfg.categorical_fields:
            self.stats[f] = [self._category_check(f, ref, alpha)]
        self.triggered = [f"{f}:{s.kind}" for f, ss in self.stats.items() for s in ss if s.triggered]

        if self.triggered:
            self.reasons = list(self.triggered)
            self._trigger_streak += 1
            self._clean_streak = 0
        else:
            self._clean_streak += 1
            self._trigger_streak = 0
        if self._trigger_streak >= self.cfg.enter_consecutive:
            self.active = True
        elif self._clean_streak >= self.cfg.exit_consecutive:
            self.active = False
            self.reasons = []
        return self.active

    def _shape_check(
        self, values: np.ndarray, weights: np.ndarray, size: float, cur: np.ndarray, alpha: float
    ) -> DriftStat:
        """Has the whole distribution moved? Two-sample KS test."""
        # Look both CDFs up at every observed value, so that repeated values are handled correctly.
        points = np.concatenate([values, cur])
        cdf = np.concatenate([[0.0], np.cumsum(weights)])
        cdf_ref = cdf[np.searchsorted(values, points, side="right")]
        cdf_cur = np.searchsorted(cur, points, side="right") / len(cur)
        value = float(np.max(np.abs(cdf_ref - cdf_cur)))
        limit = max(ks_critical_value(size, len(cur), alpha), self.cfg.min_ks)
        return DriftStat(kind="ks", value=value, threshold=limit, triggered=value >= limit)

    def _tail_check(
        self, values: np.ndarray, weights: np.ndarray, size: float, cur: np.ndarray, alpha: float
    ) -> DriftStat:
        """Are extreme values more common? KS and PSI barely react when only 3% of events change.

        The cut-off is the k-th largest of n reference values, so with no drift the count of
        current values at or above it follows a beta-binomial(m, k, n + 1 - k) distribution.
        """
        wanted = max(1, round(self.cfg.tail_fraction * size))
        from_top = np.cumsum(weights[::-1]) * size
        # The small tolerance absorbs rounding in the sum.
        cut_off = values[::-1][min(len(values) - 1, int(np.searchsorted(from_top, wanted - 1e-6)))]
        # Count again, because repeated values can tie with the cut-off.
        k = min(size, float(weights[values >= cut_off].sum()) * size)
        m, count = len(cur), int(np.sum(cur >= cut_off))
        ratio = (count / m) / (k / size)
        p_value = float(betabinom.sf(count - 1, m, k, size + 1 - k))
        return DriftStat(
            kind="tail_ratio",
            value=ratio,
            threshold=self.cfg.min_tail_ratio,
            triggered=p_value < alpha and ratio >= self.cfg.min_tail_ratio,
        )

    def _category_check(self, f: str, matched: _Matched, alpha: float) -> DriftStat:
        """Has the category mix changed, including categories never seen before?"""
        ref = {
            c: float(per_slot @ matched.slot_weights) * matched.size
            for c, per_slot in self._category_ref[f].items()
        }
        cur = Counter(c for c, use in zip(self._cur[f], matched.rows, strict=True) if use)
        # Pool rare and unseen categories: the chi-square test is unreliable on tiny counts.
        common = [c for c, count in ref.items() if count >= 5 - 1e-6]
        table = np.array([[src.get(c, 0.0) for c in common] for src in (ref, cur)], dtype=float)
        totals = np.array([[matched.size], [cur.total()]], dtype=float)
        rest = np.maximum(0.0, totals - table.sum(axis=1, keepdims=True))
        rest[rest < 1e-6] = 0.0
        table = np.hstack([table, rest])
        table = table[:, table.sum(axis=0) > 0]

        expected = totals * table.sum(axis=0, keepdims=True) / totals.sum()
        statistic = float(np.sum((table - expected) ** 2 / expected))
        dof = table.shape[1] - 1
        p_value = float(chi2.sf(statistic, dof)) if dof > 0 else 1.0

        # Half a count of smoothing keeps PSI finite when the reference never saw a category.
        share = (table + 0.5) / (table + 0.5).sum(axis=1, keepdims=True)
        psi = float(np.sum((share[1] - share[0]) * np.log(share[1] / share[0])))
        return DriftStat(
            kind="psi",
            value=psi,
            threshold=self.cfg.min_psi,
            triggered=p_value < alpha and psi >= self.cfg.min_psi,
        )

    def refresh_reference(self) -> None:
        """Accept current traffic as normal.

        Without a cycle, the current window becomes the reference at once. With one, the window
        covers only some hours, so a new reference is learned over the next full cycle.
        """
        if not self.ready or len(self._cur_slots) < self.cfg.min_samples:
            return
        if self._slots > 1:
            self.relearn()
            return
        window = {f: list(self._cur[f]) for f in self.fields}
        self.relearn()
        self._ref = window
        self._ref_slots = [0] * len(window[self.fields[0]])
        self._slot_seen = [len(self._ref_slots)]
        self._ref_seen = len(self._ref_slots)
        self._build_reference()

    def relearn(self) -> None:
        """Forget everything and learn a new reference from the coming events."""
        self._start_reference()
        self._clear_window()
        self._trigger_streak = self._clean_streak = 0
        self.active = False
        self.stats = {}
        self.triggered = []
        self.reasons = []

    def _clear_window(self) -> None:
        self._cur_slots.clear()
        for f in self.fields:
            self._cur[f].clear()

    def snapshot_state(self) -> dict[str, Any]:
        return {
            "cycle": self.cfg.cycle,
            "ref": {f: list(v) for f, v in self._ref.items()},
            "ref_slots": list(self._ref_slots),
            "slot_seen": list(self._slot_seen),
            "ref_seen": self._ref_seen,
            "ref_seen_late": self._ref_seen_late,
            "ref_start_ts": self._ref_start_ts,
            "cur": {f: list(v) for f, v in self._cur.items()},
            "cur_slots": list(self._cur_slots),
            "ready": self.ready,
            "active": self.active,
            "trigger_streak": self._trigger_streak,
            "clean_streak": self._clean_streak,
            "reasons": list(self.reasons),
        }

    def load_snapshot_state(self, payload: Mapping[str, Any]) -> None:
        ref, cur = payload.get("ref", {}), payload.get("cur", {})
        # Older snapshots, or ones saved with other fields, are ignored: learn a new reference.
        if payload.get("cycle") != self.cfg.cycle or any(
            f not in ref or f not in cur for f in self.fields
        ):
            return
        self._start_reference()
        self._clear_window()
        for f in self.fields:
            self._ref[f] = list(ref[f])
            self._cur[f].extend(cur[f])
        self._ref_slots = [int(s) for s in payload["ref_slots"]]
        for row, slot in enumerate(self._ref_slots):
            self._slot_rows[slot].append(row)
        self._slot_seen = [int(n) for n in payload["slot_seen"]]
        self._ref_seen = int(payload["ref_seen"])
        self._ref_seen_late = int(payload["ref_seen_late"])
        self._ref_start_ts = payload["ref_start_ts"]
        self._cur_slots.extend(int(s) for s in payload["cur_slots"])
        self.active = bool(payload.get("active", False))
        self._trigger_streak = int(payload.get("trigger_streak", 0))
        self._clean_streak = int(payload.get("clean_streak", 0))
        self.reasons = [str(x) for x in payload.get("reasons", [])]
        if bool(payload.get("ready", False)):
            self._build_reference()
