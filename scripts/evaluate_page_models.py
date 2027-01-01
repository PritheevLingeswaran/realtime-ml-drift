"""How much worse are the live pages of the public website if nobody has made a new model for days?

    python scripts/evaluate_page_models.py weather --age 48        # after evaluate_weather.py --days 9
    python scripts/evaluate_page_models.py wikipedia --learn FOLDER --test FOLDER

GitHub makes the models whenever it wants to. The weather page then loads the last hours of readings only, and the
averages from before the gap count like a few readings (frontend/js/live_weather.js). This does the same with the
readings of evaluate_weather.py. For Wikipedia, both folders are those of evaluate_wikipedia.py --hours 36.
"""

from __future__ import annotations

import argparse
import tempfile
from bisect import bisect_left, bisect_right
from pathlib import Path
from typing import Any

import numpy as np

import scripts.publish_live_wikipedia as page
from scripts.evaluate_weather import DATA, Table, learn, period, quality
from scripts.evaluate_wikipedia import FILES, LEARN_HOURS, LEFT_OUT_HOURS, changes_in
from scripts.publish_live import config_in
from src.models.fraud_model import TrainingData, train_and_test
from src.schemas.use_case import UseCase
from src.streaming.runner import ServiceState, _in_burn_in, build_state
from src.streaming.wikipedia_source import TAGS_WITHIN_S
from src.utils.config import load_yaml

LOAD_HOURS = 12.0
OLD_COUNTS_AS = 6
# Somebody opens the page at the start of each of these parts, and looks at it until the end.
OPEN_HOURS = 3.0


def as_on_the_page(t: Table, tested: np.ndarray, numbers: list[str], age: float, load: float, counts_as: int) -> list[Any]:
    """The same readings, with the averages that a page has which was opened with a model of this age."""
    values = np.array([[float(r[n]) for n in numbers] for r in t.rows])
    of_station = {s: np.flatnonzero(t.station == s) for s in np.unique(t.station[tested])}
    start, rows = t.ts[tested[0]], []
    for i in tested:
        here = of_station[t.station[i]]
        ts = t.ts[here]
        opened = start + (t.ts[i] - start) // (OPEN_HOURS * 3600) * OPEN_HOURS * 3600
        made = opened - age * 3600
        old = values[here[bisect_left(ts, made - 86400) : bisect_right(ts, made)]]
        new = values[here[bisect_right(ts, max(made, opened - load * 3600)) : bisect_left(ts, t.ts[i])]]
        # A reading from before the gap counts less, as if there were only a few of them.
        weight = min(1.0, counts_as / len(old)) if len(old) and age > load else 1.0
        known = np.concatenate([old, new]) if len(old) + len(new) else values[[i]]
        weights = np.concatenate([np.full(len(old), weight), np.ones(len(new))]) if len(old) + len(new) else np.ones(1)
        mean = np.average(known, axis=0, weights=weights)
        std = np.sqrt(np.average((known - mean) ** 2, axis=0, weights=weights))
        row = dict(t.rows[i])
        for k, name in enumerate(numbers):
            new_values = {f"{name}_mean": mean[k], f"{name}_std": std[k], f"{name}_change": values[i, k] - mean[k]}
            row |= {key: float(v) for key, v in new_values.items() if key in row}
        rows.append(row)
    return rows


def weather(folder: Path, age: float) -> dict[str, Any]:
    state, t, is_learning, is_old = period(folder)
    model = learn(state, t, is_learning & is_old).learned
    tested = np.flatnonzero(~is_old)
    numbers, truth = list(state.use_case.numbers), t.warned[tested]
    return {
        "service": quality(model.raw_scores([t.rows[i] for i in tested]), truth),
        f"page, {age:.0f} hours": quality(
            model.raw_scores(as_on_the_page(t, tested, numbers, age, LOAD_HOURS, OLD_COUNTS_AS)), truth
        ),
    }


def edits(folder: Path) -> tuple[ServiceState, list[Any], np.ndarray, np.ndarray]:
    """Edits as the page sees them, their times, and when they were undone."""
    case = UseCase.model_validate(load_yaml(page.USE_CASE)["events"])
    event_model = case.event_model()
    page.read = lambda stream, *_: changes_in(folder / FILES[stream])  # type: ignore[assignment]
    found, undone = page.new_edits(0, 0, case)
    state = build_state(config_in(tempfile.mkdtemp(), page.CONFIG, use_case=page.USE_CASE), allow_restore=False)
    rows, known = [], []
    for fields in sorted(found.values(), key=lambda e: e["ts"]):
        event = event_model(**fields)
        feats = state.featurizer.ingest_and_featurize(event)
        if not _in_burn_in(state, event):
            rows.append(state.featurizer.with_context(feats, event))
            known.append((event.ts, undone.get(event.event_id, np.inf)))
    ts, undone_at = np.array(known).T
    return state, rows, ts, undone_at


def wikipedia(learn_from: Path, test_on: Path) -> dict[str, Any]:
    state, rows, ts, undone_at = edits(learn_from)
    now = ts.min() + LEARN_HOURS * 3600
    old = np.flatnonzero(ts <= now - state.feedback.cfg.label_delay_seconds)
    n = len(old)
    data = TrainingData([rows[i] for i in old], undone_at[old] <= now, np.ones(n), ts[old], np.zeros(n, dtype=bool))
    names, categories = state.featurizer.enabled_features, state.featurizer.categories
    model = train_and_test(data, names, categories, state.feedback.cfg.min_frauds)
    if test_on != learn_from:
        _, rows, ts, undone_at = edits(test_on)
    new = (ts > ts.min() + LEARN_HOURS * 3600) & (ts <= ts.max() - LEFT_OUT_HOURS * 3600) & (undone_at > ts + TAGS_WITHIN_S)
    tested = np.flatnonzero(new)
    return {"edits": len(tested), "page": quality(model.raw_scores([rows[i] for i in tested]), np.isfinite(undone_at[tested]))}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("page", choices=["weather", "wikipedia"])
    p.add_argument("--age", type=float, default=48.0, help="of the weather model, in hours")
    p.add_argument("--learn", type=Path, default=Path("data/external/wikipedia"))
    p.add_argument("--test", type=Path, default=Path("data/external/wikipedia"))
    args = p.parse_args()
    result = weather(DATA, args.age) if args.page == "weather" else wikipedia(args.learn, args.test)
    for name, value in result.items():
        print(f"{name}: {value}")


if __name__ == "__main__":
    main()
