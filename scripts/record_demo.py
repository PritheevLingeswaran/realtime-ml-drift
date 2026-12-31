"""Record the service for the public copy of the dashboard, which has no service behind it.

    PYTHONPATH=. python scripts/record_demo.py            # or only one of them

The real service scores real events, and all figures in a recording are its own answers. Problems are
reported right away, and a model that learned from the reports takes over. Where the events come from:
- weather: readings and official warnings of the last 24 hours, downloaded when this script runs
- wikipedia: edits collected by evaluate_wikipedia.py. Names are left out and figures about editors are
  rounded, so that the recording points at nobody
"""

from __future__ import annotations

import argparse
import asyncio
import json
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from scripts.evaluate_wikipedia import DATA as WIKIPEDIA_DATA
from scripts.evaluate_wikipedia import load as load_wikipedia
from src.api.app import create_app
from src.schemas.event_schema import BaseEvent
from src.schemas.use_case import UseCase
from src.streaming.runner import process_events_batch
from src.streaming.weather_source import WeatherConfig, WeatherSource
from src.utils.config import load_yaml

ADMIN = {"x-api-key": "recording", "x-admin-actor": "recording"}
SETTINGS: dict[str, Any] = {
    "app": {"env": "recording"},
    "feedback": {"label_delay_seconds": 0},
    "api": {"start_background_stream": False, "max_requests_per_minute_per_ip": 1_000_000},
    "state": {"snapshot": {"enabled": False}},
    "security": {"admin_api_key": "recording"},
}
SECONDS_PER_FRAME = 2
FRAMES = 80
TRAIN_AT, PROMOTE_AT = 6, 28
INTRO = "You are watching a recording of the real service, sped up and repeated. "
ALERT_FIELDS = ("event_id", "ts", "entity_id", "score", "threshold", "severity", "reason", "reasons", "metadata", "learn")

Labelled = tuple[BaseEvent, bool]


@dataclass
class Story:
    about: str
    use_case: str
    events: Callable[[UseCase], tuple[list[Labelled], list[Labelled]]]  # before and during the recording


def weather(case: UseCase) -> tuple[list[Labelled], list[Labelled]]:
    source = WeatherSource(WeatherConfig(history_hours=24), case.event_model(), None)  # type: ignore[arg-type]
    labelled = source.events(source._history())
    shown = len(labelled) // 6  # The last four hours.
    return labelled[:-shown], labelled[-shown:]


def wikipedia(case: UseCase) -> tuple[list[Labelled], list[Labelled]]:
    editors: dict[str, str] = {}
    events = []
    for n, (e, undone) in enumerate(load_wikipedia(WIKIPEDIA_DATA, case)):
        renamed = {
            "event_id": f"edit-{n}",
            "entity_id": editors.setdefault(e.entity_id, f"editor {len(editors) + 1}"),
            # Someone with 7,006,402 edits would be easy to find.
            "edits_before": min(100_000.0, float(f"{e.edits_before:.1g}")),
            "account_age": float(f"{e.account_age:.1g}"),
        }
        events.append((e.model_copy(update=renamed), undone))
    shown = 150 * FRAMES
    return events[:-shown], events[-shown:]


STORIES = {
    "weather": Story(
        about=INTRO + f"The readings are real, from stations all over the world on {datetime.now(UTC):%d %B %Y}. "
        "Partway through, a model takes over that learned from official warnings in the USA. For your safety, "
        "follow official warnings and not this page.",
        use_case="weather",
        events=weather,
    ),
    "wikipedia": Story(
        about=INTRO + "The edits are real, from English Wikipedia on 30 and 31 December 2026, without names. Partway "
        "through, a model takes over that learned from edits which other editors undid.",
        use_case="wikipedia",
        events=wikipedia,
    ),
}


class Recorder:
    def __init__(self, client: TestClient) -> None:
        self.client = client

    def send(self, events: list[Labelled]) -> None:
        """Score events and answer every alert, and every missed problem, with the truth."""
        labels = []
        for i in range(0, len(events), 40):
            part = events[i : i + 40]
            now = [time.time()] * len(part)
            service = self.client.app.state.service  # type: ignore[attr-defined]
            batch = [e for e, _ in part]
            out = asyncio.run(process_events_batch(service, batch, source="api", ingest_wall_ts=now))
            for (e, problem), o in zip(part, out, strict=True):
                if e.learn and o["status"] == "scored" and (problem or o["is_anomaly"]):
                    labels.append({"event_id": e.event_id, "is_problem": problem})
        for i in range(0, len(labels), 1000):
            answer = self.client.post("/feedback", json={"labels": labels[i : i + 1000]}, headers=ADMIN)
            answer.raise_for_status()

    def admin(self, action: str) -> None:
        self.client.post(f"/admin/{action}", headers=ADMIN).raise_for_status()

    def get(self, path: str) -> Any:
        answer = self.client.get(path, headers=ADMIN)
        answer.raise_for_status()
        return answer.json()


def record(name: str) -> dict[str, Any]:
    story = STORIES[name]
    case = UseCase.model_validate(load_yaml(f"configs/use_cases/{story.use_case}.yaml")["events"])
    before, shown = story.events(case)
    with tempfile.NamedTemporaryFile("w", suffix=".yaml") as f:
        json.dump({**SETTINGS, "use_case": story.use_case}, f)
        f.flush()
        app = create_app(f.name)
    frames = []
    with TestClient(app) as client:
        recorder = Recorder(client)
        # In parts, because the service only remembers so many events, and reports come after them.
        for i in range(0, len(before), 10_000):
            recorder.send(before[i : i + 10_000])
        seen = {a["event_id"] for a in recorder.get("/alerts")}
        for n in range(FRAMES):
            if n == TRAIN_AT:
                recorder.admin("model/train?kind=fraud")
            if n == PROMOTE_AT:
                recorder.admin("model/promote")
            recorder.send(shown[len(shown) * n // FRAMES : len(shown) * (n + 1) // FRAMES])
            new = [a for a in recorder.get("/alerts") if a["event_id"] not in seen]
            seen.update(a["event_id"] for a in new)
            model = recorder.get("/admin/model")
            for unused in ("latest_only_live", "latest_only_shadow"):
                model.get("comparison", {}).pop(unused, None)
            frames.append(
                {
                    "state": recorder.get("/state"),
                    # Newest first in the answer, so the last ones are the oldest.
                    "new_alerts": [{k: a[k] for k in ALERT_FIELDS} for a in reversed(new[:25])],
                    "model": model,
                    "quality": recorder.get("/feedback/quality?days=3650"),
                }
            )
        described = {**recorder.get("/use_case"), "name": name, "link": None}
    return {"about": story.about, "use_case": described, "seconds_per_frame": SECONDS_PER_FRAME, "frames": frames}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("names", nargs="*", metavar="use case", help=", ".join(STORIES))
    p.add_argument("--out", type=Path, default=Path("frontend/demo"))
    args = p.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    everything = [n for n in STORIES if n != "wikipedia" or WIKIPEDIA_DATA.exists()]
    for name in args.names or everything:
        path = args.out / f"{name}.json"
        text = json.dumps(record(name), separators=(",", ":"), ensure_ascii=False)
        path.write_text(text + "\n", encoding="utf-8")
        print(f"Wrote {path}, {path.stat().st_size / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
