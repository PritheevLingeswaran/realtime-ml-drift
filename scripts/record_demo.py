"""Record the service for the public copy of the dashboard, which has no service behind it.

    PYTHONPATH=. python scripts/record_demo.py            # or only some of them

The real service scores the events of each use case, and all figures in a recording are its own
answers. In each one, problems are reported right away and a model that learned from the reports takes
over. In all but the last, something changes later. Where the events come from:
- payments: simulated by others, see docs/evaluation_public_data.md
- logins: invented here, see invent_logins
- machines: real sensor data of a metro compressor with a real air leak, see evaluate_machine.py
- wikipedia: real edits, collected by evaluate_wikipedia.py. Names are left out and figures about
  editors are rounded, so that the recording points at nobody. Without that file, this one is left out
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from scripts import evaluate_machine
from scripts.evaluate_public_data import fetch, load_cards
from scripts.evaluate_wikipedia import DATA as WIKIPEDIA_DATA
from scripts.evaluate_wikipedia import load as load_wikipedia
from src.api.app import create_app
from src.schemas.event_schema import BaseEvent
from src.schemas.use_case import UseCase
from src.streaming.runner import process_events_batch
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
ALERT_FIELDS = ("event_id", "ts", "entity_id", "score", "threshold", "severity", "reason", "reasons", "metadata")

Labelled = tuple[BaseEvent, bool]


@dataclass
class Story:
    about: str
    use_case: str
    events: Callable[[UseCase], tuple[list[Labelled], list[Labelled]]]  # before and during the recording
    settings: dict[str, Any] = field(default_factory=dict)
    accept_current: bool = False  # Compare with the days just before the recording.


def payments(_case: UseCase) -> tuple[list[Labelled], list[Labelled]]:
    warm_up, shown, double_at = 60_000, 240 * FRAMES, 240 * 52
    cards: dict[str, str] = {}
    events = []
    for n, (e, fraud) in enumerate(load_cards(fetch("cards"), "dev")[: warm_up + shown]):
        # The names in the data are invented, but look real.
        card = cards.setdefault(e.entity_id, f"card {len(cards) + 1:04d}")
        factor = 2.0 if n >= warm_up + double_at else 1.0
        events.append((e.model_copy(update={"entity_id": card, "amount": round(e.amount * factor, 2)}), bool(fraud)))
    return events[:warm_up], events[warm_up:]


def invent_logins(case: UseCase) -> tuple[list[Labelled], list[Labelled]]:
    """People with habits, and one login in 200 by someone who stole a password."""
    rng = random.Random(1)
    event_model = case.event_model()
    countries, methods = ["US", "IN", "GB", "DE"], ["password", "code", "passkey"]
    users = [
        {"country": rng.choice(countries), "method": rng.choice(methods), "device": rng.choice(["ios", "android", "desktop"])}
        for _ in range(2000)
    ]
    warm_up, shown, wave_at = 40_000, 240 * FRAMES, 240 * 52
    ts = 1_793_577_600.0  # 2 November 2026
    events = []
    for n in range(warm_up + shown):
        ts += rng.expovariate(6000 / 86400)
        u = rng.randrange(len(users))
        user = users[u]
        stolen = rng.random() < 0.005
        travels, new_device = rng.random() < 0.02, rng.random() < 0.03
        failed = min(6, int(rng.expovariate(2.2)))
        if stolen:
            failed = rng.choice([0, 1, 2, 3, 4, 5])
        elif n >= warm_up + wave_at and rng.random() < 0.35:
            failed += rng.choice([2, 3, 4])  # After a change of the login page, many people mistype.
        unknown = stolen or new_device
        event = event_model(
            event_id=f"login-{n}",
            ts=ts,
            entity_id=f"user {u + 1:04d}",
            failed_attempts=failed,
            country=rng.choice(countries) if stolen or travels else user["country"],
            method="password" if stolen else user["method"],
            device_type="desktop" if stolen and rng.random() < 0.8 else user["device"],
            device_id=f"device-{rng.randrange(10**6)}" if unknown else f"device-{u}",
            ip_address=f"ip-{rng.randrange(10**6)}" if unknown or travels or rng.random() < 0.2 else f"ip-{u}",
        )
        events.append((event, stolen))
    return events[:warm_up], events[warm_up:]


def machines(case: UseCase) -> tuple[list[Labelled], list[Labelled]]:
    start, end = evaluate_machine.unix("2020-05-31 00:00"), evaluate_machine.unix("2020-06-07 14:00")
    periods = [(evaluate_machine.unix(a), evaluate_machine.unix(b)) for a, b in evaluate_machine.FAILURES]
    events = [
        (e, any(a <= e.ts <= b for a, b in periods))
        for e in evaluate_machine.load(fetch("metro"), case)
        if e.ts <= end
    ]
    return [x for x in events if x[0].ts < start], [x for x in events if x[0].ts >= start]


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
    "payments": Story(
        about=INTRO + "The card payments are simulated, and frauds are reported from the labels in that data. "
        "Partway through, a model that learned from those reports takes over. Later all amounts double.",
        use_case="payments",
        events=payments,
        settings={"feature_engineering": {"window_seconds": 86400}, "drift": {"raw_inputs": {"cycle": "day"}}},
    ),
    "logins": Story(
        about=INTRO + "The logins are invented, with some stolen accounts among them. Partway through, a model "
        "that learned from reported cases takes over. Later many people mistype their password.",
        use_case="logins",
        events=invent_logins,
    ),
    "machines": Story(
        about=INTRO + "The readings are real: a compressor on a metro train in Porto (MetroPT-3, CC BY 4.0). A "
        "model that learned from two earlier air leaks takes over, and then a new leak starts.",
        use_case="air_compressor",
        events=machines,
        settings={"feature_engineering": {"window_seconds": 3600}},
        accept_current=True,
    ),
    "wikipedia": Story(
        about=INTRO + "The edits are real, from English Wikipedia on 30 December 2026, without names. Partway "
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
                if o["status"] == "scored" and (problem or o["is_anomaly"]):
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
        json.dump({**SETTINGS, **story.settings, "use_case": story.use_case}, f)
        f.flush()
        app = create_app(f.name)
    frames = []
    with TestClient(app) as client:
        recorder = Recorder(client)
        # In parts, because the service only remembers so many events, and reports come after them.
        for i in range(0, len(before), 10_000):
            recorder.send(before[i : i + 10_000])
        if story.accept_current:
            recorder.admin("refresh_reference")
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
