"""Train on the last day of Wikipedia edits, and pack what a browser needs to go on from there.

    python scripts/publish_live_wikipedia.py --out live-data/wikipedia.json --keep data/external/page_edits.jsonl

.github/workflows/live_wikipedia.yml runs this every few hours, see docs/demo.md. The streams of a whole day are
almost 8 GB, so the edits are kept between two runs, as few numbers and without names, and only the hours since
the last run are read. The file for the website has no single edit in it, only the model.

The website sees edits in the list of recent changes. `for_page` makes the same fields from the streams.
"""

from __future__ import annotations

import argparse
import asyncio
import http.client
import json
import sys
import tempfile
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from scripts.publish_live import ADMIN, config_in, run, small
from src.api.app import create_app
from src.models.errors import ModelActionError
from src.schemas.event_schema import BaseEvent
from src.schemas.use_case import UseCase
from src.streaming.runner import ServiceState
from src.streaming.wikipedia_source import (
    EDITS,
    TAGS,
    WARNINGS,
    Tags,
    UndoneEdits,
    WikipediaConfig,
    WikipediaSource,
    _is_article,
    to_fields,
)
from src.utils.config import load_yaml

CONFIG = "configs/live_wikipedia.yaml"
USE_CASE = "configs/use_cases/wikipedia_page.yaml"
KEEP_HOURS = 25.0
# Edits can arrive half an hour late, so this much is read again.
AGAIN_S = 2400.0
UNDOING = {"mw-undo", "mw-rollback", "mw-manual-revert"}


def for_page(fields: dict[str, Any], tags: set[str], case: UseCase) -> dict[str, Any]:
    """The fields that a browser can also find out."""
    known = {"event_id", "ts", "entity_id", *case.numbers, *case.categories, *case.ids}
    if tags & UNDOING:
        kind = "undoes an edit"
    else:
        # The streams know of a few more, but those have no tag.
        kind = "change" if fields["kind"].startswith("undoes") else fields["kind"]
    return {k: v for k, v in fields.items() if k in known} | {"kind": kind}


def read(stream: str, since: float, until: float) -> Iterator[dict[str, Any]]:
    source = WikipediaSource(WikipediaConfig(), None, None)  # type: ignore[arg-type]
    source._last[stream] = datetime.fromtimestamp(since, UTC)
    failed = 0
    while source._last[stream].timestamp() < until:
        try:
            with source._connect(stream, source._last[stream].strftime("%Y-%m-%dT%H:%M:%SZ")) as response:
                rest = b""
                while (chunk := response.read1(1 << 18)) and source._last[stream].timestamp() < until:
                    *lines, rest = (rest + chunk).split(b"\n")
                    yield from source._changes(stream, lines)
        except (OSError, http.client.HTTPException) as ex:
            failed += 1
            print(f"{stream.rsplit('/', 1)[1]}: {ex!r}, trying again", file=sys.stderr)
            if failed > 10:
                raise
            time.sleep(10)
        time.sleep(1)


def new_edits(since: float, until: float, case: UseCase) -> tuple[dict[str, dict[str, Any]], dict[str, float]]:
    """event id: fields, and event id: when it was undone"""
    tags = Tags()
    for change in read(TAGS, since, until):
        tags.add(change)
    found = UndoneEdits()
    edits: dict[str, dict[str, Any]] = {}
    undone: dict[str, float] = {}
    for change in read(EDITS, since, until):
        if not _is_article(change) or str(change["revision"]["rev_id"]) in edits:
            continue
        moment = datetime.fromisoformat(change["dt"]).timestamp()
        for event_id in found.undone_by(change):
            undone.setdefault(event_id, moment)
        names = tags.take(int(change["revision"]["rev_id"]))
        fields = to_fields(change, names)
        if fields is not None:
            edits[fields["event_id"]] = for_page(fields, names, case)
            if found.remember(change):
                undone.setdefault(fields["event_id"], moment)
    return edits, undone


def collect(kept: Path, case: UseCase) -> list[dict[str, Any]]:
    """The edits of the last day, oldest first. Each has "undone": when it was undone, or None."""
    now = time.time()
    start = now - KEEP_HOURS * 3600
    edits: dict[str, dict[str, Any]] = {}
    if kept.exists():
        with kept.open(encoding="utf-8") as f:
            edits = {e["event_id"]: e for e in map(json.loads, f) if e["ts"] >= start}
    since = max(start, max((e["ts"] for e in edits.values()), default=0.0) - AGAIN_S)
    print(f"{len(edits)} edits kept, reading {timedelta(seconds=round(now - since))} of the streams", flush=True)
    more, undone = new_edits(since, now - 60, case)
    for event_id, fields in more.items():
        edits.setdefault(event_id, {**fields, "undone": None})
    for event_id, moment in undone.items():
        if event_id in edits and edits[event_id]["undone"] is None:
            edits[event_id]["undone"] = moment
    result = sorted(edits.values(), key=lambda e: e["ts"])
    kept.parent.mkdir(parents=True, exist_ok=True)
    with kept.open("w", encoding="utf-8") as f:
        f.writelines(json.dumps(e) + "\n" for e in result)
    return result


def pack(state: ServiceState, client: TestClient, last: BaseEvent) -> dict[str, Any]:
    return {
        **small(state, client),
        "until": last.ts,
        "use_case": {**client.get("/use_case", headers=ADMIN).json(), "name": "wikipedia"},
        # The most serious comes first, and JSON keeps the order.
        "warnings": list(WARNINGS.items()),
        "undoing": sorted(UNDOING),
    }


def publish(edits: list[dict[str, Any]]) -> dict[str, Any]:
    case = UseCase.model_validate(load_yaml(USE_CASE)["events"])
    event_model = case.event_model()
    events = [(event_model(**{k: v for k, v in e.items() if k != "undone"}), e["undone"] is not None) for e in edits]
    with tempfile.TemporaryDirectory() as folder:
        app = create_app(config_in(folder, CONFIG, use_case=USE_CASE))
        state: ServiceState = app.state.service  # type: ignore[attr-defined]
        with TestClient(app) as client:
            asyncio.run(run(state, events))
            return pack(state, client, events[-1][0])


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--keep", type=Path, required=True, help="where the edits are kept until the next run")
    args = p.parse_args()
    edits = collect(args.keep, UseCase.model_validate(load_yaml(USE_CASE)["events"]))
    try:
        packed = publish(edits)
    except ModelActionError as ex:
        print(f"nothing is published: {ex}")
        return
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(packed, separators=(",", ":"), ensure_ascii=False), encoding="utf-8")
    print(f"Wrote {args.out}, {args.out.stat().st_size / 1e6:.1f} MB, from {len(edits)} edits")


if __name__ == "__main__":
    main()
