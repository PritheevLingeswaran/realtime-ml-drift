"""Train on the weather of the last 24 hours, and pack what a browser needs to go on from there.

    python scripts/publish_live.py --out live-data/weather.json      # about two minutes

The public dashboard has no server. .github/workflows/live.yml runs this, every hour at best. The page loads the file,
fetches the readings since then by itself, and scores them with frontend/js/live_weather.js. That is why everything in
the file is plain numbers: the trees of the learned model, and for each station its averages of the last day.
"""

from __future__ import annotations

import argparse
import asyncio
import http.client
import json
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from src.api.app import create_app
from src.models.errors import ModelActionError
from src.schemas.event_schema import BaseEvent
from src.schemas.use_case import UseCase
from src.streaming.runner import (
    ServiceState,
    process_events_batch,
    promote_shadow_model,
    save_feedback,
    train_shadow_model,
)
from src.streaming.weather_source import (
    NUMBERS,
    WARNINGS,
    WeatherConfig,
    WeatherSource,
    load_stations,
)
from src.utils.config import deep_merge, load_yaml

CONFIG = "configs/live_weather.yaml"
ADMIN = {"x-api-key": "change-me"}  # Of a service that only this script can reach.
# The learned model is trained on everything until this long ago, then runs silently, then takes over.
TRAIN_BEFORE_S = 4 * 3600.0
PROMOTE_BEFORE_S = 3 * 3600.0
# The charts show the last hour before the page goes on.
HISTORY_S = 3600.0
SAMPLE_S = 10.0
ALERTS = 100
# The archive is run by a university, and sometimes does not answer for some minutes.
TRY_AGAIN_S = (20.0, 60.0, 180.0)
# No connection, no answer in time, an error of the server, or a download that was cut off.
NO_ANSWER = (OSError, http.client.HTTPException)
ALERT_FIELDS = (
    "event_id", "ts", "entity_id", "score", "threshold", "severity", "reason", "reasons", "metadata", "learn", "confirmed",
)  # fmt: skip

Labelled = list[tuple[BaseEvent, bool]]


async def run(state: ServiceState, events: Labelled) -> list[dict[str, Any]]:
    """Score all events as the service would, and return the samples of the last hour for the charts."""
    end = events[-1][0].ts
    steps = [(end - TRAIN_BEFORE_S, "train"), (end - PROMOTE_BEFORE_S, "promote")]
    next_sample = end - HISTORY_S
    samples: list[dict[str, Any]] = []
    batch: list[BaseEvent] = []
    warned: dict[str, bool] = {}

    async def flush() -> None:
        now = time.time()
        await process_events_batch(state, batch, ingest_wall_ts=[now] * len(batch))
        batch.clear()

    for event, is_warned in events:
        if steps and event.ts >= steps[0][0]:
            await flush()
            await save_feedback(state, warned, actor="stream")
            warned.clear()
            if steps.pop(0)[1] == "train":
                await train_shadow_model(state, "fraud")
            else:
                promote_shadow_model(state)
        while event.ts >= next_sample:
            await flush()
            samples.append(
                {
                    "t": next_sample,
                    "processed_events_total": state.runtime.processed_events_total,
                    "anomaly_rate": round(state.threshold.anomaly_rate(), 4),
                    "threshold": round(state.threshold.threshold, 5),
                    "drift_score": round(state.drift.state.drift_score, 3),
                    "drift_active": state.drift.state.drift_active,
                }
            )
            next_sample += SAMPLE_S
        batch.append(event)
        if is_warned:
            warned[event.event_id] = True
        if len(batch) >= 500:
            await flush()
    await flush()
    await save_feedback(state, warned, actor="stream")
    return samples


def stations_now(state: ServiceState, used: list[str]) -> dict[str, list[Any]]:
    """code: [name, zones, time of the last reading, number of readings, average of each number, spread of each number]

    The spread is the sum of the squared distances from the average, which is easy to continue.
    """
    known = load_stations()
    code_of = {f"{station.name} ({code})": code for code, station in known.items()}
    out = {}
    for entity_id, stats in state.featurizer.store._entities.items():
        code = code_of.get(entity_id)
        n = len(stats.events)
        if code is None or n == 0:
            continue
        sums = [s / 1e6 for s in stats.sum_units]
        # Exact whole numbers until the division, so that a constant value has no spread at all.
        spreads = [(n * q - s * s) / n / 1e12 for s, q in zip(stats.sum_units, stats.sumsq_units, strict=True)]
        out[code] = [
            known[code].name, list(known[code].zones), stats.last_event_ts, n,
            [round(s / n, 6) for s in sums], [round(v, 6) for v in spreads],
        ]  # fmt: skip
    assert used == list(state.use_case.numbers)
    return out


def small(state: ServiceState, client: TestClient) -> dict[str, Any]:
    """The learned model and its figures, which every live page needs."""

    def get(path: str) -> Any:
        answer = client.get(path, headers=ADMIN)
        answer.raise_for_status()
        return answer.json()

    report = get("/admin/model")
    for unused in ("latest_only_live", "latest_only_shadow"):
        report.get("comparison", {}).pop(unused, None)
    model = state.models.live.snapshot_state()
    if model["kind"] != "fraud":
        raise ModelActionError("the learned model is not in use")
    return {
        "made_at": time.time(),
        "window_seconds": state.config["feature_engineering"]["window_seconds"],
        "max_events_per_entity": state.config["feature_engineering"]["max_events_per_entity"],
        "numbers": list(state.use_case.numbers),
        "model": {k: v for k, v in model.items() if k not in ("kind", "details")},
        "recent_scores": [round(s, 4) for s in state.threshold._scores],
        "state": get("/state"),
        "report": report,
        "quality": get("/feedback/quality?days=3650"),
    }


def pack(state: ServiceState, client: TestClient, events: Labelled, samples: list[dict[str, Any]]) -> dict[str, Any]:
    assert set(state.use_case.numbers) == NUMBERS
    alerts = client.get("/alerts", headers=ADMIN).json()[:ALERTS]
    return {
        **small(state, client),
        "until": events[-1][0].ts,
        "use_case": {**client.get("/use_case", headers=ADMIN).json(), "name": "weather", "link": None},
        "warnings": sorted(WARNINGS),
        "stations": stations_now(state, list(state.use_case.numbers)),
        "samples": samples,
        "alerts": [{k: a[k] for k in ALERT_FIELDS} for a in alerts],
    }


def config_in(folder: str, config: str = CONFIG, use_case: str | None = None) -> str:
    """The settings of the live service, but its state is kept in this folder."""
    # The state of a service on the same computer must stay as it is.
    own = {
        "api": {"start_background_stream": False},
        "state": {"snapshot": {"path": str(Path(folder) / "state.json"), "interval_seconds": 1e9}},
    }
    if use_case is not None:
        # Events are given to the service directly. The source of the original settings has other fields.
        own |= {"use_case": use_case, "streaming": {"source": "synthetic"}}
    path = Path(folder) / "config.yaml"
    path.write_text(json.dumps(deep_merge(load_yaml(config), own)), encoding="utf-8")
    return str(path)


def publish(events: Labelled) -> dict[str, Any]:
    with tempfile.TemporaryDirectory() as folder:
        app = create_app(config_in(folder))
        state: ServiceState = app.state.service  # type: ignore[attr-defined]
        with TestClient(app) as client:
            samples = asyncio.run(run(state, events))
            return pack(state, client, events, samples)


def patiently(fetch: Callable[[str], bytes]) -> Callable[[str], bytes]:
    """Tries each download again if there is no answer, and not the whole day from the start."""

    def download(url: str) -> bytes:
        for wait in TRY_AGAIN_S:
            try:
                return fetch(url)
            except NO_ANSWER as ex:
                print(f"{ex!r}, trying again in {wait:.0f} seconds", file=sys.stderr, flush=True)
                time.sleep(wait)
        return fetch(url)

    return download


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()

    case = UseCase.model_validate(load_yaml("configs/use_cases/weather.yaml")["events"])
    source = WeatherSource(WeatherConfig(), case.event_model(), None)  # type: ignore[arg-type]
    source._fetch = patiently(source._download)
    try:
        events = source.events(source._history())
    except NO_ANSWER as ex:
        # The page goes on with the model it has, and the next run is at most some hours away.
        print(f"::warning::nothing is published, a source does not answer: {ex!r}")
        return
    if not events or time.time() - events[-1][0].ts > 3600:
        sys.exit("no recent readings, so nothing is published")
    try:
        packed = publish(events)
    except ModelActionError as ex:
        # On a day without warnings there is nothing to learn from. The page then keeps the file it has.
        print(f"nothing is published: {ex}")
        return
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(packed, separators=(",", ":"), ensure_ascii=False), encoding="utf-8")
    print(f"Wrote {args.out}, {args.out.stat().st_size / 1e6:.1f} MB, {len(packed['stations'])} stations")


if __name__ == "__main__":
    main()
