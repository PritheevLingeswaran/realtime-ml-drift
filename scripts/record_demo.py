"""Record the service for the public copy of the dashboard, which has no service behind it.

    PYTHONPATH=. python scripts/record_demo.py

The real service scores simulated card payments (see docs/evaluation_public_data.md). All figures in
the recording are its own answers. Three things are arranged so that there is something to see:
- frauds are reported right away, using the labels in the data
- a fraud model trained on those reports takes over
- later, all amounts double
"""

from __future__ import annotations

import argparse
import asyncio
import json
import tempfile
import time
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from scripts.evaluate_public_data import LabelledEvent, fetch, load_cards
from src.api.app import create_app
from src.streaming.runner import process_events_batch

ADMIN = {"x-api-key": "recording", "x-admin-actor": "recording"}
CONFIG = """
app: {env: recording}
feature_engineering: {window_seconds: 86400}
drift: {raw_inputs: {cycle: day}}
feedback: {label_delay_seconds: 0}
api: {start_background_stream: false, max_requests_per_minute_per_ip: 1000000}
state: {snapshot: {enabled: false}}
security: {admin_api_key: recording}
"""
SECONDS_PER_FRAME = 2
EVENTS_PER_FRAME = 240
FRAMES = 80
TRAIN_AT, PROMOTE_AT, DOUBLE_AT = 6, 28, 52
WARM_UP_EVENTS = 60_000
ABOUT = (
    "You are watching a recording of the real service, sped up and repeated. The card payments are "
    "simulated, and frauds are reported from the labels in that data. Partway through, a model that "
    "learned from those reports takes over. Later all amounts double."
)
ALERT_FIELDS = ("event_id", "ts", "entity_id", "score", "threshold", "severity", "reason", "reasons", "metadata")


class Recorder:
    def __init__(self, client: TestClient) -> None:
        self.client = client
        self.cards: dict[str, str] = {}

    def send(self, events: list[LabelledEvent], factor: float = 1.0) -> None:
        """Score events and answer every alert, and every missed fraud, with its true label."""
        labels = []
        for i in range(0, len(events), 40):
            batch = [
                e.model_copy(update={"entity_id": self._card(e.entity_id), "amount": round(e.amount * factor, 2)})
                for e, _ in events[i : i + 40]
            ]
            now = [time.time()] * len(batch)
            service = self.client.app.state.service  # type: ignore[attr-defined]
            out = asyncio.run(process_events_batch(service, batch, source="api", ingest_wall_ts=now))
            for (e, fraud), o in zip(events[i : i + 40], out, strict=True):
                if o["status"] == "scored" and (fraud or o["is_anomaly"]):
                    labels.append({"event_id": e.event_id, "is_fraud": fraud})
        for i in range(0, len(labels), 1000):
            answer = self.client.post("/feedback", json={"labels": labels[i : i + 1000]}, headers=ADMIN)
            answer.raise_for_status()

    def _card(self, entity_id: str) -> str:
        # The names in the data are invented, but look real.
        return self.cards.setdefault(entity_id, f"card {len(self.cards) + 1:04d}")

    def admin(self, action: str) -> None:
        self.client.post(f"/admin/model/{action}", headers=ADMIN).raise_for_status()

    def get(self, path: str) -> Any:
        answer = self.client.get(path, headers=ADMIN)
        answer.raise_for_status()
        return answer.json()


def record(events: list[LabelledEvent]) -> dict[str, Any]:
    with tempfile.NamedTemporaryFile("w", suffix=".yaml") as f:
        f.write(CONFIG)
        f.flush()
        app = create_app(f.name)
    frames = []
    with TestClient(app) as client:
        recorder = Recorder(client)
        recorder.send(events[:WARM_UP_EVENTS])
        seen = {a["event_id"] for a in recorder.get("/alerts")}
        for n in range(FRAMES):
            if n == TRAIN_AT:
                recorder.admin("train?kind=fraud")
            if n == PROMOTE_AT:
                recorder.admin("promote")
            start = WARM_UP_EVENTS + n * EVENTS_PER_FRAME
            recorder.send(events[start : start + EVENTS_PER_FRAME], 2.0 if n >= DOUBLE_AT else 1.0)
            new = [a for a in recorder.get("/alerts") if a["event_id"] not in seen]
            seen.update(a["event_id"] for a in new)
            model = recorder.get("/admin/model")
            for name in ("latest_only_live", "latest_only_shadow"):
                model.get("comparison", {}).pop(name, None)
            frames.append(
                {
                    "state": recorder.get("/state"),
                    "new_alerts": [{k: a[k] for k in ALERT_FIELDS} for a in reversed(new)],
                    "model": model,
                    "quality": recorder.get("/feedback/quality?days=3650"),
                }
            )
    return {"about": ABOUT, "seconds_per_frame": SECONDS_PER_FRAME, "frames": frames}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", type=Path, default=Path("frontend/demo/recording.json"))
    args = p.parse_args()
    needed = WARM_UP_EVENTS + FRAMES * EVENTS_PER_FRAME
    recording = record(load_cards(fetch("cards"), "dev")[:needed])
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(recording, separators=(",", ":")) + "\n", encoding="utf-8")
    print(f"Wrote {args.out}, {args.out.stat().st_size / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
