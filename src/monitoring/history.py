from __future__ import annotations

from collections import deque
from typing import Any

SAMPLE_SECONDS = 2.0
MAX_SAMPLES = 900  # half an hour


class History:
    """The last half hour of a few key figures, so that a dashboard is not empty when it is opened."""

    def __init__(self) -> None:
        self._samples: deque[dict[str, Any]] = deque(maxlen=MAX_SAMPLES)

    def is_due(self, now: float) -> bool:
        return not self._samples or not 0.0 <= now - self._samples[-1]["t"] < SAMPLE_SECONDS

    def add(self, now: float, **figures: Any) -> None:
        self._samples.append({"t": now, **figures})

    def samples(self) -> list[dict[str, Any]]:
        return list(self._samples)
