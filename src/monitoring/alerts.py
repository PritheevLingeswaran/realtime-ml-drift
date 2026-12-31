from __future__ import annotations

import os
from collections import deque
from dataclasses import dataclass

import structlog

from src.monitoring import metrics as m
from src.schemas.alert_schema import Alert


@dataclass
class AlertStore:
    """In-memory ring buffer + optional append-only JSONL sink."""

    max_size: int
    sink_path: str | None = None
    dedupe_size: int = 50000
    # The file is rotated to <sink_path>.1 at this size, so it cannot fill the disk.
    max_sink_bytes: int = 50_000_000

    def __post_init__(self) -> None:
        self._buf: deque[Alert] = deque(maxlen=self.max_size)
        self._seen_ids: deque[str] = deque(maxlen=self.dedupe_size)
        self._seen_set: set[str] = set()

    def add(self, alert: Alert) -> None:
        # Why: at-least-once processing may replay events; alert_id dedupe keeps emission idempotent.
        if alert.alert_id in self._seen_set:
            return
        if len(self._seen_ids) == self._seen_ids.maxlen and self._seen_ids:
            old = self._seen_ids.popleft()
            self._seen_set.discard(old)
        self._seen_ids.append(alert.alert_id)
        self._seen_set.add(alert.alert_id)
        self._buf.appendleft(alert)  # newest first
        if self.sink_path:
            try:
                self._append_to_sink(self.sink_path, alert.model_dump_json() + "\n")
            except OSError as ex:
                # Why: a full disk must not stop scoring. The alert is still in memory and metrics.
                m.ERRORS_TOTAL.labels(component="alert_sink").inc()
                structlog.get_logger().error("alert_sink_write_failed", error=str(ex))

    def _append_to_sink(self, path: str, line: str) -> None:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        if os.path.exists(path) and os.path.getsize(path) >= self.max_sink_bytes:
            os.replace(path, f"{path}.1")
        with open(path, "a", encoding="utf-8") as f:
            f.write(line)

    def confirm(self, answers: dict[str, bool]) -> None:
        """Note what people said about recent alerts."""
        for alert in self._buf:
            if alert.event_id in answers:
                alert.confirmed = answers[alert.event_id]

    def list(self, limit: int = 200) -> list[Alert]:
        out = []
        for i, a in enumerate(self._buf):
            if i >= limit:
                break
            out.append(a)
        return out

    def state_dict(self) -> dict[str, object]:
        return {
            "alerts": [a.model_dump() for a in self._buf],
            "seen_ids": list(self._seen_ids),
            "dedupe_size": int(self.dedupe_size),
        }

    def load_state_dict(self, state: dict[str, object]) -> None:
        self._buf.clear()
        self._seen_ids.clear()
        self._seen_set.clear()
        # The sizes may have been changed since. The newest alerts come first, and the newest ids last.
        for row in state.get("alerts", [])[: self.max_size]:  # type: ignore[index]
            self._buf.append(Alert(**row))  # type: ignore[arg-type]
        for alert_id in state.get("seen_ids", [])[-self.dedupe_size :]:  # type: ignore[index]
            aid = str(alert_id)
            self._seen_ids.append(aid)
            self._seen_set.add(aid)
