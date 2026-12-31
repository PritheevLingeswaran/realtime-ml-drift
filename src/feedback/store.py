"""Remembers scored events, so that people can say later which of them were fraud.

Such answers often come weeks after the event, long after it left the memory of the service. So
events are kept in an SQLite file next to the snapshot. All work on the file happens in one worker
thread: scoring never waits for the disk, and a broken disk never stops it.

Without snapshots the service writes no state to disk. The events are then kept in memory.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

import numpy as np
from pydantic_core import from_json, to_json

from src.feature_engineering.featurizer import Row
from src.models.fraud_model import TrainingData

DAY_S = 86400.0
FLUSH_EVENTS = 1000
FLUSH_SECONDS = 5.0
# If the disk is this many writes behind, new events are not remembered.
MAX_WAITING_WRITES = 50
MAX_EVENTS_IN_MEMORY = 50_000

_SCHEMA = """
CREATE TABLE IF NOT EXISTS scored (
    id INTEGER PRIMARY KEY,
    event_id TEXT NOT NULL UNIQUE,
    ts REAL NOT NULL,
    score REAL NOT NULL,
    flagged INTEGER NOT NULL,
    model_version INTEGER NOT NULL,
    is_fraud INTEGER,
    labelled_at REAL,
    labelled_by TEXT,
    row TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS scored_ts ON scored (ts);
CREATE INDEX IF NOT EXISTS scored_fraud ON scored (is_fraud) WHERE is_fraud = 1;
"""

_INSERT = """
INSERT OR IGNORE INTO scored (event_id, ts, score, flagged, model_version, row)
SELECT json_extract(value, '$[0]'), json_extract(value, '$[1]'), json_extract(value, '$[2]'),
       json_extract(value, '$[3]'), json_extract(value, '$[4]'), json_extract(value, '$[5]')
FROM json_each(?)
"""


@dataclass(frozen=True)
class FeedbackConfig:
    # None: keep the events in memory.
    path: str | None = None
    max_events: int = 2_000_000
    label_delay_seconds: float = 7 * DAY_S
    min_frauds: int = 50
    # Every problem is reported without anyone clicking. An alert without a report was then wrong.
    problems_report_themselves: bool = False


class FeedbackStoreError(Exception):
    """The file cannot be read or written."""


class FeedbackStore:
    def __init__(self, cfg: FeedbackConfig, on_error: Callable[[Exception], None]) -> None:
        self.cfg = cfg
        self._max_events = cfg.max_events
        if cfg.path is None:
            self._max_events = min(cfg.max_events, MAX_EVENTS_IN_MEMORY)
        self._on_error = on_error
        self._buffer: list[tuple[Any, ...]] = []
        self._buffered_since = 0.0
        self._free_writes = threading.Semaphore(MAX_WAITING_WRITES)
        self._worker = _new_worker()
        self._connection: sqlite3.Connection | None = None

    # Called by the scoring thread.

    def remember(
        self, event_id: str, ts: float, score: float, flagged: bool, model_version: int, row: Row
    ) -> None:
        if not self._buffer:
            self._buffered_since = time.monotonic()
        self._buffer.append((event_id, ts, score, flagged, model_version, row))
        full = len(self._buffer) >= FLUSH_EVENTS
        if full or time.monotonic() - self._buffered_since >= FLUSH_SECONDS:
            self.flush()

    def flush(self) -> None:
        """Start writing what has been collected. Does not wait."""
        batch, self._buffer = self._buffer, []
        if not batch:
            return
        if not self._free_writes.acquire(blocking=False):
            self._on_error(RuntimeError("the disk is too slow, events were not remembered"))
            return
        self._worker.submit(self._write, batch)

    def close(self) -> None:
        """Write everything and wait for it. The store opens the file again if it is used again."""
        self.flush()
        if self.cfg.path is not None:
            self._worker.submit(self._disconnect)
            self._worker.shutdown(wait=True)
            self._worker = _new_worker()

    # These wait for the disk. Call them from another thread than the one that scores, and
    # call flush() before them.

    def label(self, labels: dict[str, bool], actor: str) -> tuple[list[dict[str, Any]], list[str]]:
        """Save which events were fraud. Returns the events found, and the ids that are unknown."""
        return self._ask(self._label, labels, actor)

    def quality(self, days: float) -> dict[str, Any]:
        return self._ask(self._quality, days)

    def last_model_version(self) -> int:
        """The highest version among the saved events, or 0."""
        if self.cfg.path is None or not os.path.exists(self.cfg.path):
            return 0
        return self._ask(self._last_model_version)

    def training_data(self, required: list[str], max_normal: int = 50_000) -> TrainingData:
        return self._ask(self._training_data, required, max_normal)

    def _ask(self, function: Callable[..., Any], *args: Any) -> Any:
        try:
            return self._worker.submit(function, *args).result()
        except (sqlite3.Error, OSError) as ex:
            self._on_error(ex)
            raise FeedbackStoreError(str(ex)) from ex

    # Everything below runs in the worker thread only.

    def _db(self) -> sqlite3.Connection:
        if self._connection is None:
            if self.cfg.path is not None:
                os.makedirs(os.path.dirname(self.cfg.path) or ".", exist_ok=True)
            connection = sqlite3.connect(self.cfg.path or ":memory:")
            connection.execute("PRAGMA journal_mode = WAL")
            connection.execute("PRAGMA synchronous = NORMAL")
            connection.executescript(_SCHEMA)
            self._connection = connection
        return self._connection

    def _disconnect(self) -> None:
        if self._connection is not None:
            self._connection.close()
            self._connection = None

    def _write(self, batch: list[tuple[Any, ...]]) -> None:
        try:
            with self._db() as db:
                # After a crash, Kafka sends some events again. The first score is the one that
                # was acted on, so it stays.
                # One statement for the whole batch. executemany takes Python's global lock again
                # for every row, which makes scoring in the other thread half as fast.
                db.execute(_INSERT, (to_json(batch).decode(),))
                # Known frauds are rare and precious, so they are never forgotten.
                db.execute(
                    "DELETE FROM scored WHERE id <= (SELECT MAX(id) FROM scored) - ?"
                    " AND is_fraud IS NOT 1",
                    (self._max_events,),
                )
        except Exception as ex:  # noqa: BLE001 - nobody waits for this result.
            self._on_error(ex)
        finally:
            self._free_writes.release()

    def _label(self, labels: dict[str, bool], actor: str) -> tuple[list[dict[str, Any]], list[str]]:
        found, unknown = [], []
        with self._db() as db:
            for event_id, is_fraud in labels.items():
                old = db.execute(
                    "SELECT flagged, is_fraud FROM scored WHERE event_id = ?", (event_id,)
                ).fetchone()
                if old is None:
                    unknown.append(event_id)
                    continue
                db.execute(
                    "UPDATE scored SET is_fraud = ?, labelled_at = ?, labelled_by = ? WHERE event_id = ?",
                    (int(is_fraud), time.time(), actor, event_id),
                )
                found.append(
                    {
                        "event_id": event_id,
                        "is_fraud": is_fraud,
                        "was_flagged": bool(old[0]),
                        "is_new": old[1] is None or bool(old[1]) != is_fraud,
                    }
                )
        return found, unknown

    def _newest_ts(self) -> float:
        return float(self._db().execute("SELECT MAX(ts) FROM scored").fetchone()[0] or 0.0)

    def _last_model_version(self) -> int:
        return int(self._db().execute("SELECT MAX(model_version) FROM scored").fetchone()[0] or 0)

    def _quality(self, days: float) -> dict[str, Any]:
        newest = self._newest_ts()
        since = newest - days * DAY_S
        # Alerts from before this moment count as checked, even if nobody said anything about them.
        settled = newest - self.cfg.label_delay_seconds if self.cfg.problems_report_themselves else since
        rows = self._db().execute(
            "SELECT model_version, COUNT(*), SUM(flagged), SUM(flagged AND (is_fraud IS NOT NULL OR ts < ?)),"
            " SUM(is_fraud IS 1), SUM(flagged AND is_fraud IS 1)"
            " FROM scored WHERE ts >= ? GROUP BY model_version ORDER BY model_version",
            (settled, since),
        )
        return {
            "days": days,
            "models": [
                {
                    "model_version": version,
                    "events": events,
                    "alerts": alerts,
                    "alerts_checked": checked,
                    "known_frauds": frauds,
                    "known_frauds_flagged": caught,
                    # Of the alerts that were checked, how many were fraud.
                    "precision": caught / checked if checked else None,
                    # Of the frauds that someone reported, how many were flagged.
                    "recall": caught / frauds if frauds else None,
                }
                for version, events, alerts, checked, frauds, caught in rows
            ],
        }

    def _training_data(self, required: list[str], max_normal: int) -> TrainingData:
        """Known frauds, and a sample of the other events.

        Nobody confirms that an event was normal. So an event counts as normal when nobody has
        reported it within `label_delay_seconds`. Newer events are left out.
        """
        db = self._db()
        cutoff = self._newest_ts() - self.cfg.label_delay_seconds

        def ids_where(condition: str) -> np.ndarray:
            query = f"SELECT id FROM scored WHERE {condition} AND ts <= ?"
            return np.fromiter((i for (i,) in db.execute(query, (cutoff,))), dtype=np.int64)

        frauds, normal = ids_where("is_fraud = 1"), ids_where("is_fraud IS NOT 1")
        sample = normal
        if len(normal) > max_normal:
            sample = np.random.default_rng(0).choice(normal, max_normal, replace=False)
        weight_of_normal = len(normal) / max(1, len(sample))

        events: list[tuple[float, Row, bool, bool]] = []
        ids = np.sort(np.concatenate([frauds, sample])).tolist()
        for i in range(0, len(ids), 500):
            part = ids[i : i + 500]
            marks = ",".join("?" * len(part))
            query = f"SELECT ts, row, is_fraud IS 1, flagged FROM scored WHERE id IN ({marks})"
            for ts, text, is_fraud, flagged in db.execute(query, part):
                row = from_json(text)
                # Events from before a change of the configured features may lack some.
                if all(name in row for name in required):
                    events.append((ts, row, bool(is_fraud), bool(flagged)))
        events.sort(key=lambda e: e[0])
        is_fraud = np.array([e[2] for e in events], dtype=bool)
        return TrainingData(
            rows=[e[1] for e in events],
            is_fraud=is_fraud,
            weight=np.where(is_fraud, 1.0, weight_of_normal),
            ts=np.array([e[0] for e in events], dtype=float),
            was_flagged=np.array([e[3] for e in events], dtype=bool),
        )


def _new_worker() -> ThreadPoolExecutor:
    # One thread, so that everything happens in the order it was asked for.
    return ThreadPoolExecutor(max_workers=1, thread_name_prefix="feedback")
