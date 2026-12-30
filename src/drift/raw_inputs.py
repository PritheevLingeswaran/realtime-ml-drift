"""Drift checks on raw event fields.

Why this exists next to the window-feature checks in monitor.py:
- Window features average each entity over minutes, so sudden shifts show up late and rare
  spikes are diluted.
- Fields that are not turned into features (such as merchant_category) are invisible there.

Each check needs both statistical significance and a minimum effect size. Significance alone
would flag tiny, harmless differences; effect size alone would flag sampling noise.
"""

from __future__ import annotations

from collections import Counter, deque
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any

import numpy as np
from scipy.stats import betabinom, chi2

from src.drift.stats import DriftStat, ks_stat_threshold


@dataclass
class RawInputConfig:
    enabled: bool = False
    reference_events: int = 2000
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
class _NumericReference:
    sorted_values: np.ndarray
    tail_threshold: float
    tail_count: int


class RawInputDetector:
    """Compares a sliding window of raw events with a fixed reference."""

    def __init__(self, cfg: RawInputConfig) -> None:
        self.cfg = cfg
        self.fields = [*cfg.numeric_fields, *cfg.categorical_fields]
        self._ref: dict[str, list[Any]] = {f: [] for f in self.fields}
        self._cur: dict[str, deque[Any]] = {
            f: deque(maxlen=cfg.window_events) for f in self.fields
        }
        self._numeric_ref: dict[str, _NumericReference] = {}
        self._category_ref: dict[str, Counter[str]] = {}
        self.ready = False
        self._trigger_streak = 0
        self._clean_streak = 0
        self.active = False
        self.stats: dict[str, list[DriftStat]] = {}
        self.triggered: list[str] = []
        # Checks behind the current verdict. Kept while a clean evaluation waits for confirmation.
        self.reasons: list[str] = []

    def _n(self, store: Mapping[str, Any]) -> int:
        return len(store[self.fields[0]]) if self.fields else 0

    def observe(self, raw: Mapping[str, Any]) -> None:
        target: Mapping[str, Any] = self._cur if self.ready else self._ref
        for f in self.cfg.numeric_fields:
            target[f].append(float(raw[f]))
        for f in self.cfg.categorical_fields:
            target[f].append(str(raw[f]))
        if not self.ready and self._n(self._ref) >= self.cfg.reference_events:
            self._build_reference()

    def _build_reference(self) -> None:
        for f in self.cfg.numeric_fields:
            values = np.sort(np.asarray(self._ref[f], dtype=float))
            k = max(1, round(self.cfg.tail_fraction * len(values)))
            threshold = float(values[-k])
            # Count again, because repeated values can tie with the cut-off.
            self._numeric_ref[f] = _NumericReference(
                values, threshold, int(np.sum(values >= threshold))
            )
        for f in self.cfg.categorical_fields:
            self._category_ref[f] = Counter(self._ref[f])
        self.ready = True

    def evaluate(self) -> bool:
        """Run all checks and return whether raw-input drift is active."""
        if not self.ready or self._n(self._cur) < self.cfg.min_samples:
            return self.active

        n_checks = 2 * len(self.cfg.numeric_fields) + len(self.cfg.categorical_fields)
        alpha = self.cfg.alpha / max(1, n_checks)
        self.stats = {}
        for f in self.cfg.numeric_fields:
            cur = np.asarray(self._cur[f], dtype=float)
            self.stats[f] = [self._shape_check(f, cur, alpha), self._tail_check(f, cur, alpha)]
        for f in self.cfg.categorical_fields:
            self.stats[f] = [self._category_check(f, alpha)]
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

    def _shape_check(self, f: str, cur: np.ndarray, alpha: float) -> DriftStat:
        """Has the whole distribution moved? Two-sample KS test."""
        value, critical = ks_stat_threshold(self._numeric_ref[f].sorted_values, cur, alpha)
        limit = max(critical, self.cfg.min_ks)
        return DriftStat(kind="ks", value=value, threshold=limit, triggered=value >= limit)

    def _tail_check(self, f: str, cur: np.ndarray, alpha: float) -> DriftStat:
        """Are extreme values more common? KS and PSI barely react when only 3% of events change.

        The cut-off is the k-th largest of n reference values, so with no drift the count of
        current values at or above it follows a beta-binomial(m, k, n + 1 - k) distribution.
        """
        ref = self._numeric_ref[f]
        n, m, k = len(ref.sorted_values), len(cur), ref.tail_count
        count = int(np.sum(cur >= ref.tail_threshold))
        ratio = (count / m) / (k / n)
        p_value = float(betabinom.sf(count - 1, m, k, n + 1 - k))
        return DriftStat(
            kind="tail_ratio",
            value=ratio,
            threshold=self.cfg.min_tail_ratio,
            triggered=p_value < alpha and ratio >= self.cfg.min_tail_ratio,
        )

    def _category_check(self, f: str, alpha: float) -> DriftStat:
        """Has the category mix changed, including categories never seen before?"""
        ref = self._category_ref[f]
        cur = Counter(self._cur[f])
        # Pool rare and unseen categories: the chi-square test is unreliable on tiny counts.
        common = [c for c, count in ref.items() if count >= 5]
        table = np.array([[src[c] for c in common] for src in (ref, cur)], dtype=float)
        totals = np.array([[ref.total()], [cur.total()]], dtype=float)
        table = np.hstack([table, totals - table.sum(axis=1, keepdims=True)])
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
        """Use the current window as the new reference."""
        if not self.ready or self._n(self._cur) < self.cfg.min_samples:
            return
        for f in self.fields:
            self._ref[f] = list(self._cur[f])
            self._cur[f].clear()
        self._build_reference()
        self._trigger_streak = self._clean_streak = 0
        self.active = False
        self.triggered = []
        self.reasons = []

    def snapshot_state(self) -> dict[str, Any]:
        return {
            "ref": {f: list(v) for f, v in self._ref.items()},
            "cur": {f: list(v) for f, v in self._cur.items()},
            "ready": self.ready,
            "active": self.active,
            "trigger_streak": self._trigger_streak,
            "clean_streak": self._clean_streak,
            "reasons": list(self.reasons),
        }

    def load_snapshot_state(self, payload: Mapping[str, Any]) -> None:
        ref, cur = payload.get("ref", {}), payload.get("cur", {})
        # Older snapshots, or ones saved with other fields, are ignored: learn a new reference.
        if any(f not in ref or f not in cur for f in self.fields):
            return
        for f in self.fields:
            self._ref[f] = list(ref[f])
            self._cur[f].clear()
            self._cur[f].extend(cur[f])
        self.active = bool(payload.get("active", False))
        self._trigger_streak = int(payload.get("trigger_streak", 0))
        self._clean_streak = int(payload.get("clean_streak", 0))
        self.reasons = [str(x) for x in payload.get("reasons", [])]
        self.ready = False
        if bool(payload.get("ready", False)):
            self._build_reference()
