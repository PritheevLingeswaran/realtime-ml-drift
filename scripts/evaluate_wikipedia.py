"""Can the service tell which edits of Wikipedia will be undone? Learn from one day, test on the next hours.

    python scripts/evaluate_wikipedia.py --hours 36     # collects the last 36 hours first (15 minutes)
    python scripts/evaluate_wikipedia.py --data data/external/wikipedia.jsonl

The models learn from the first 24 hours, and only from what was known at that moment: an edit that was
undone later still counts as fine. The last two hours are left out of the test, because bad edits need
some time to be undone. The stream reaches back a few days only, so nobody can repeat a test on the same
hours without the file.
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np

from scripts.evaluate_public_data import average_precision
from src.feature_engineering.featurizer import Row
from src.models.fraud_model import TrainingData, train_and_test
from src.schemas.event_schema import BaseEvent
from src.schemas.use_case import UseCase
from src.streaming.runner import _in_burn_in, build_state
from src.streaming.wikipedia_source import (
    UndoneEdits,
    WikipediaConfig,
    WikipediaSource,
    _is_article,
    to_fields,
)

CONFIG = "configs/live_wikipedia.yaml"
DATA = Path("data/external/wikipedia.jsonl")
LEARN_HOURS = 24.0
LEFT_OUT_HOURS = 2.0
ALERT_RATES = (0.01, 0.05)


def collect(path: Path, hours: float) -> None:
    """Save the edits of articles, as the stream sends them."""
    end = datetime.now(UTC)
    source = WikipediaSource(WikipediaConfig(history_hours=hours), None, None)  # type: ignore[arg-type]
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as f:
        while source._last < end - timedelta(minutes=1):
            response = source._connect(source._last.strftime("%Y-%m-%dT%H:%M:%SZ"))
            rest = b""
            while (chunk := response.read1(1 << 18)) and source._last < end - timedelta(minutes=1):
                *lines, rest = (rest + chunk).split(b"\n")
                f.writelines(json.dumps(c) + "\n" for c in source._changes(lines) if _is_article(c))
            response.close()
            time.sleep(1)


def quality(scores: np.ndarray, undone: np.ndarray) -> dict[str, Any]:
    result: dict[str, Any] = {"average_precision": average_precision(undone, scores)}
    order = np.argsort(-scores, kind="stable")
    for rate in ALERT_RATES:
        hits = undone[order[: int(rate * len(scores))]]
        result[f"flagging {rate:.0%}"] = {
            "alerts": len(hits),
            "precision": float(hits.mean()),
            "recall": float(hits.sum() / undone.sum()),
        }
    return result


def read(path: Path, case: UseCase) -> tuple[list[BaseEvent], dict[str, float]]:
    """Edits in the order in which they arrived, and when each undone one was undone."""
    event_model = case.event_model()
    undone_edits = UndoneEdits()
    undone_at: dict[str, float] = {}
    events: dict[str, BaseEvent] = {}  # After an interruption, the stream repeats some.
    with path.open(encoding="utf-8") as f:
        for line in f:
            change = json.loads(line)
            for event_id in undone_edits.undone_by(change):
                undone_at.setdefault(event_id, datetime.fromisoformat(change["dt"]).timestamp())
            fields = to_fields(change)
            if fields is not None and fields["event_id"] not in events:
                undone_edits.remember(change)
                events[fields["event_id"]] = event_model(**fields)
    return list(events.values()), undone_at


def load(path: Path, case: UseCase) -> list[tuple[BaseEvent, bool]]:
    """Edits, and whether they were undone, without the last hours."""
    events, undone_at = read(path, case)
    end = max(e.ts for e in events) - LEFT_OUT_HOURS * 3600
    return [(e, e.event_id in undone_at) for e in events if e.ts <= end]


def evaluate(path: Path) -> dict[str, Any]:
    state = build_state(CONFIG, allow_restore=False)
    events, undone_at = read(path, state.use_case)
    rows: list[Row] = []
    ids: list[str] = []
    times: list[float] = []
    for e in events:
        feats = state.featurizer.ingest_and_featurize(e)
        if not _in_burn_in(state, e):
            rows.append(state.featurizer.with_context(feats, e))
            ids.append(e.event_id)
            times.append(e.ts)
    ts = np.array(times)
    known_at = np.array([undone_at.get(i, np.inf) for i in ids])
    now = ts.min() + LEARN_HOURS * 3600
    old = ts <= now - state.feedback.cfg.label_delay_seconds
    test = (ts > now) & (ts <= ts.max() - LEFT_OUT_HOURS * 3600)

    def pick(mask: np.ndarray) -> list[Row]:
        return [r for r, use in zip(rows, mask, strict=True) if use]

    numeric = [*state.featurizer.enabled_features, "hour"]
    n_old = int(old.sum())
    data = TrainingData(pick(old), known_at[old] <= now, np.ones(n_old), ts[old], np.zeros(n_old, dtype=bool))
    order = np.argsort(data.ts, kind="stable")  # The stream is only nearly in order.
    data = TrainingData([data.rows[i] for i in order], data.is_fraud[order], data.weight, data.ts[order], data.was_flagged)
    learned = train_and_test(data, numeric, state.featurizer.categories, state.feedback.cfg.min_frauds)
    names = state.featurizer.enabled_features
    recent = pick(ts <= now)[-state.models.cfg.train_events :]
    anomaly = state.models.fit_anomaly_model(np.array([[float(r[n]) for n in names] for r in recent]))

    tested, undone = pick(test), np.isfinite(known_at[test])
    unusual = [raw for i in range(0, len(tested), 2000) for _, raw in anomaly.score_batch(tested[i : i + 2000])]

    def day(t: float) -> str:
        return datetime.fromtimestamp(t, UTC).strftime("%Y-%m-%d %H:%M")

    return {
        "learned_from": {"edits": n_old, "undone": int(data.is_fraud.sum()), "from": day(ts.min()), "until": day(now)},
        "tested_on": {"edits": len(tested), "undone": int(undone.sum()), "until": day(ts[test].max())},
        "newest_editors_first": quality(-np.array([float(r["edits_before"]) for r in tested]), undone),
        "anomaly_model": quality(np.array(unusual), undone),
        "learned_model": quality(learned.raw_scores(tested), undone),
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--hours", type=float, default=36.0)
    p.add_argument("--data", type=Path, help="use this file instead of collecting")
    p.add_argument("--out", type=Path)
    args = p.parse_args()
    path = args.data or DATA
    if args.data is None:
        collect(path, args.hours)
    text = json.dumps(evaluate(path), indent=2)
    print(text)
    if args.out:
        args.out.write_text(text + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
