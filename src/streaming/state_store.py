from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
import time
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any

from pydantic_core import from_json, to_json

SNAPSHOT_SCHEMA_VERSION = 3


@dataclass
class SnapshotStore:
    path: str
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)
    _pool: ThreadPoolExecutor | None = field(default=None, repr=False)
    _pending: Future[None] | None = field(default=None, repr=False)

    def save(self, payload: dict[str, Any]) -> None:
        # Why: fsync plus atomic rename prevents a partly written snapshot after a crash.
        directory = os.path.dirname(self.path) or "."
        with self._lock:
            os.makedirs(directory, exist_ok=True)
            tmp_fd, tmp_path = tempfile.mkstemp(prefix="snapshot_", suffix=".json", dir=directory)
            try:
                with os.fdopen(tmp_fd, "wb") as f:
                    f.write(to_json(payload))
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp_path, self.path)
            finally:
                if os.path.exists(tmp_path):
                    os.unlink(tmp_path)

    def save_in_background(
        self, payload: dict[str, Any], on_done: Callable[[BaseException | None], None]
    ) -> bool:
        """Write on a worker thread, so disk I/O does not stall scoring.

        Returns False if the previous write is still running. payload must not be shared with
        live state.
        """
        if self._pending is not None and not self._pending.done():
            return False
        if self._pool is None:
            self._pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="snapshot")
        self._pending = self._pool.submit(self.save, payload)
        self._pending.add_done_callback(lambda f: on_done(f.exception()))
        return True

    def close(self) -> None:
        """Wait for a running write to finish."""
        if self._pool is not None:
            self._pool.shutdown(wait=True)
            self._pool = None

    def load(self) -> dict[str, Any] | None:
        if not os.path.exists(self.path):
            return None
        with open(self.path, "rb") as f:
            return from_json(f.read())

    def set_aside(self) -> None:
        """Keep a snapshot that could not be used, so that it can be inspected."""
        if os.path.exists(self.path):
            os.replace(self.path, f"{self.path}.rejected")


def config_fingerprint(cfg: dict[str, Any]) -> str:
    """Identifies the settings that saved state depends on."""
    fcfg = cfg["feature_engineering"]
    relevant = {
        "features": fcfg["features"],
        "window_seconds": fcfg["window_seconds"],
        "model": cfg["model"],
    }
    return hashlib.sha256(json.dumps(relevant, sort_keys=True).encode()).hexdigest()[:16]


def build_snapshot_payload(state: Any) -> dict[str, Any]:
    now = time.time()
    return {
        "version": SNAPSHOT_SCHEMA_VERSION,
        "config_fingerprint": config_fingerprint(state.config),
        "saved_at_unix": now,
        "threshold": state.threshold.snapshot_state(),
        "drift": state.drift.snapshot_state(),
        "features": state.featurizer.store.snapshot_state(),
        "scorer": state.scorer.snapshot_state(),
        "shadow_model": state.models.snapshot_state(),
        "alerts": state.alerts.state_dict(),
        "runtime": {
            # Why: restart recovery should preserve dedupe state so a replay immediately after
            # restart does not double-count windows or re-emit alerts.
            "seen_event_ids": list(state.runtime.seen_event_ids),
            "dropped_events_total": int(state.runtime.dropped_events_total),
            "offered_events_total": int(state.runtime.offered_events_total),
            "last_event_ts": state.runtime.last_event_ts,
            "burn_in_start_ts": state.runtime.burn_in_start_ts,
            "burn_in_done": bool(state.runtime.burn_in_done),
        },
    }


def restore_snapshot_payload(state: Any, payload: dict[str, Any]) -> None:
    """Load payload into state. If this raises, state may be half loaded: discard it."""
    version = int(payload.get("version", 0))
    if version != SNAPSHOT_SCHEMA_VERSION:
        raise ValueError(
            f"unsupported_snapshot_version: expected={SNAPSHOT_SCHEMA_VERSION} got={version}"
        )
    if payload.get("config_fingerprint") != config_fingerprint(state.config):
        raise ValueError("snapshot_config_mismatch: feature or model settings changed")
    state.threshold.load_snapshot_state(payload["threshold"])
    state.drift.load_snapshot_state(payload["drift"])
    state.featurizer.store.load_snapshot_state(payload["features"])
    state.scorer.load_snapshot_state(payload["scorer"])
    state.models.load_snapshot_state(payload["shadow_model"])
    state.alerts.load_state_dict(payload["alerts"])
    runtime = payload["runtime"]
    state.runtime.seen_event_ids.clear()
    state.runtime.seen_event_ids.extend(str(x) for x in runtime.get("seen_event_ids", []))
    state.runtime.seen_event_set = set(state.runtime.seen_event_ids)
    state.runtime.dropped_events_total = int(runtime.get("dropped_events_total", 0))
    state.runtime.offered_events_total = int(runtime.get("offered_events_total", 0))
    state.runtime.last_event_ts = runtime.get("last_event_ts")
    state.runtime.burn_in_start_ts = runtime.get("burn_in_start_ts")
    state.runtime.burn_in_done = bool(runtime.get("burn_in_done", False))
    state.runtime.last_snapshot_unix = float(payload["saved_at_unix"])
