from __future__ import annotations

import asyncio
import math
import random
from collections.abc import AsyncIterator
from dataclasses import dataclass

from src.schemas.event_schema import BaseEvent, Event
from src.schemas.use_case import NumberField, UseCase
from src.utils.ids import stable_id
from src.utils.time import now_ts

MERCHANT_CATEGORIES = ["grocery", "fuel", "electronics", "fashion", "pharmacy", "travel", "food"]
COUNTRIES = ["US", "IN", "CA", "GB", "AU"]
CHANNELS = ["web", "mobile", "pos"]
DEVICE_TYPES = ["ios", "android", "desktop", "unknown"]


@dataclass
class DriftScenario:
    enabled: bool
    drift_start_event: int
    drift_type: str


class EventSource:
    async def stream(self) -> AsyncIterator[BaseEvent]:
        raise NotImplementedError


@dataclass
class SyntheticTransactionSource(EventSource):
    seed: int
    event_rate_per_sec: float
    entity_cardinality: int
    max_events: int
    drift: DriftScenario

    def __post_init__(self) -> None:
        self.rng = random.Random(self.seed)
        self._i = 0

    def _amount(self, drifted: bool) -> float:
        # Pre-drift: lognormal-ish; drift shifts mean or increases tails.
        base = self.rng.lognormvariate(mu=3.2, sigma=0.55)  # ~25 mean
        if not drifted:
            return float(base)

        if self.drift.drift_type == "mean_shift_amount":
            return float(base * 2.0)  # mean shift
        if self.drift.drift_type == "bursty_entities":
            # occasionally large spikes
            if self.rng.random() < 0.03:
                return float(base * 12.0)
            return float(base)
        return float(base)

    def _merchant_category(self, drifted: bool) -> str:
        if drifted and self.drift.drift_type == "new_category":
            # Introduce a new category distribution shift
            cats = MERCHANT_CATEGORIES + ["crypto_exchange", "gaming"]
            weights = [1, 1, 1, 1, 1, 1, 1, 0.8, 0.8]
            return self.rng.choices(cats, weights=weights, k=1)[0]
        return self.rng.choice(MERCHANT_CATEGORIES)

    async def stream(self) -> AsyncIterator[Event]:
        # If event_rate is high, sleeping each event is inefficient; but ok for local demo.
        # Production uses broker backpressure and batch poll loops.
        delay = 1.0 / max(1e-9, float(self.event_rate_per_sec))
        while True:
            self._i += 1
            if self.max_events and self._i > self.max_events:
                return

            drifted = bool(self.drift.enabled and self._i >= self.drift.drift_start_event)

            ts = now_ts()
            entity_id = f"acct_{self.rng.randrange(self.entity_cardinality):06d}"
            merchant_id = f"m_{self.rng.randrange(2000):04d}"
            country = self.rng.choice(COUNTRIES)
            channel = self.rng.choice(CHANNELS)
            device = self.rng.choice(DEVICE_TYPES)

            amount = self._amount(drifted=drifted)
            mcat = self._merchant_category(drifted=drifted)

            event_id = stable_id(self.seed, self._i, entity_id, ts, amount, merchant_id)
            e = Event(
                event_id=event_id,
                ts=ts,
                entity_id=entity_id,
                amount=float(amount),
                merchant_id=merchant_id,
                merchant_category=mcat,
                country=country,
                channel=channel,  # type: ignore[arg-type]
                device_type=device,  # type: ignore[arg-type]
                drift_tag=self.drift.drift_type if drifted else None,
            )
            yield e
            await asyncio.sleep(delay)


@dataclass
class SyntheticEventSource(EventSource):
    """Invented events for any use case that gives examples of its fields. Good for trying it out."""

    seed: int
    event_rate_per_sec: float
    entity_cardinality: int
    max_events: int
    drift: DriftScenario
    use_case: UseCase

    def __post_init__(self) -> None:
        self.rng = random.Random(self.seed)
        self._event_model = self.use_case.event_model()
        # Each entity has a level of its own: one machine always runs a little hotter than another.
        self._levels: dict[str, float] = {}

    def _number(self, field: NumberField, level: float, drift: str | None) -> float:
        example = field.example
        assert example is not None  # Checked by UseCase.has_examples.
        if example.shape == "skewed":
            value = self.rng.lognormvariate(math.log(example.typical), example.spread) * (1 + level / 10)
            value *= 2.0 if drift == "mean_shift_amount" else 1.0
            value *= 12.0 if drift == "bursty_entities" and self.rng.random() < 0.03 else 1.0
        else:
            value = self.rng.gauss(example.typical + level * example.spread, example.spread)
            value += 2.0 * example.spread if drift == "mean_shift_amount" else 0.0
            if drift == "bursty_entities" and self.rng.random() < 0.03:
                value += 10.0 * example.spread
        return min(field.max, max(field.min, round(value, field.decimals)))

    def event(self, i: int, ts: float) -> BaseEvent:
        rng, case = self.rng, self.use_case
        drift = None
        if self.drift.enabled and i >= self.drift.drift_start_event:
            drift = self.drift.drift_type
        entity = f"{case.words.entity} {rng.randrange(self.entity_cardinality) + 1:03d}"
        level = self._levels.setdefault(entity, rng.gauss(0.0, 0.5))
        fields: dict[str, float | str] = {}
        for n, (name, number) in enumerate(case.numbers.items()):
            fields[name] = self._number(number, level, drift if n == 0 else None)
        for n, (name, category) in enumerate(case.categories.items()):
            fields[name] = rng.choice(category.examples or category.values or [])
            if n == 0 and drift == "new_category" and not category.values and rng.random() < 0.19:
                fields[name] = "never seen before"
        for name, ident in case.ids.items():
            fields[name] = f"{name}_{rng.randrange(ident.example_count or 1)}"
        return self._event_model(
            event_id=stable_id(self.seed, i, entity, ts), ts=ts, entity_id=entity, drift_tag=drift, **fields
        )

    async def stream(self) -> AsyncIterator[BaseEvent]:
        i = 0
        while not self.max_events or i < self.max_events:
            i += 1
            yield self.event(i, now_ts())
            await asyncio.sleep(1.0 / self.event_rate_per_sec)


@dataclass
class JSONLReplaySource(EventSource):
    path: str
    speedup: float = 1.0  # 1.0 => real-time; >1 => faster
    event_model: type[BaseEvent] = Event

    async def stream(self) -> AsyncIterator[BaseEvent]:
        # Deterministic replay: preserve original timestamps but optionally speed up sleep.
        prev_ts: float | None = None
        with open(self.path, "rb") as f:
            for line in f:
                e = self.event_model.model_validate_json(line)
                if prev_ts is not None:
                    dt = max(0.0, float(e.ts - prev_ts))
                    await asyncio.sleep(dt / max(1e-9, self.speedup))
                prev_ts = float(e.ts)
                yield e
