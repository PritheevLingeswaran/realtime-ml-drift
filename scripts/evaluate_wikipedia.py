"""Can the service tell which edits of Wikipedia will be undone? Learn from one day, test on the next hours.

    python scripts/evaluate_wikipedia.py --hours 36     # collects the last 36 hours first (about 40 minutes)
    python scripts/evaluate_wikipedia.py --data data/external/wikipedia

The models learn from the first 24 hours, and only from what was known at that moment: an edit that was
undone later still counts as fine. The last two hours are left out of the test, because bad edits need
some time to be undone. The stream reaches back a week only, so nobody can repeat a test on the same
hours without the files.

"wikipedias_own_model" is the public risk score of the Wikimedia Foundation, made for the same question. It is
only compared here. The service does not use it.
"""

from __future__ import annotations

import argparse
import http.client
import json
import sys
import time
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np

from scripts.evaluate_public_data import average_precision
from src.feature_engineering.featurizer import Row
from src.models.fraud_model import FraudScorer, TrainingData, train_and_test
from src.schemas.event_schema import BaseEvent
from src.schemas.use_case import UseCase
from src.streaming.runner import _in_burn_in, build_state
from src.streaming.wikipedia_source import (
    EDITS,
    STREAMS,
    TAGS,
    TAGS_WITHIN_S,
    Tags,
    UndoneEdits,
    WikipediaConfig,
    WikipediaSource,
    _is_article,
    to_fields,
)

CONFIG = "configs/live_wikipedia.yaml"
DATA = Path("data/external/wikipedia")
RISK = STREAMS + "mediawiki.page_revert_risk_prediction_change.v1"
FILES = {EDITS: "edits.jsonl", TAGS: "tags.jsonl", RISK: "risk.jsonl"}
TEXT_FIELDS = {"words_added", "words_removed", "sources_added", "sources_removed", "text", "warning"}
LEARN_HOURS = 24.0
LEFT_OUT_HOURS = 2.0
ALERT_RATES = (0.01, 0.05)


def collect(folder: Path, hours: float) -> None:
    """Save what the streams send about articles."""
    end = datetime.now(UTC)
    source = WikipediaSource(WikipediaConfig(history_hours=hours), None, None)  # type: ignore[arg-type]
    folder.mkdir(parents=True, exist_ok=True)
    for stream, name in FILES.items():
        source._last.setdefault(stream, end - timedelta(hours=hours))
        with (folder / name).open("w", encoding="utf-8") as f:
            while source._last[stream] < end - timedelta(minutes=1):
                try:
                    with source._connect(stream, source._last[stream].strftime("%Y-%m-%dT%H:%M:%SZ")) as response:
                        rest = b""
                        while (chunk := response.read1(1 << 18)) and source._last[stream] < end - timedelta(minutes=1):
                            *lines, rest = (rest + chunk).split(b"\n")
                            changes = source._changes(stream, lines)
                            f.writelines(json.dumps(c) + "\n" for c in changes if c["page"]["namespace_id"] == 0)
                except (OSError, http.client.HTTPException) as ex:
                    print(f"{name}: {ex!r}, trying again", file=sys.stderr)
                    time.sleep(10)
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


def once_per_editor(scores: np.ndarray, undone: np.ndarray, editors: np.ndarray) -> float:
    """Precision when flagging 1%, but only the highest score of each editor counts.

    Some people have dozens of edits undone at once. Without this, a few of them decide the result.
    """
    order = np.argsort(-scores, kind="stable")
    _, first = np.unique(editors[order], return_index=True)
    best = order[np.sort(first)][: int(0.01 * len(scores))]
    return float(undone[best].mean())


def gain(scores: list[np.ndarray], undone: np.ndarray, editors: np.ndarray, rounds: int = 300) -> list[float]:
    """How much better the second scores are than the first, in precision at 1%: a 95% range.

    Draws other sets of editors from the same ones, to see how much depends on who happened to be there.
    """
    rng = np.random.default_rng(0)
    order = np.argsort(editors, kind="stable")
    edits_of = np.split(order, np.flatnonzero(np.diff(np.unique(editors, return_inverse=True)[1][order])) + 1)
    gains = []
    for _ in range(rounds):
        drawn = np.concatenate([edits_of[i] for i in rng.integers(0, len(edits_of), len(edits_of))])
        top = int(0.01 * len(drawn))
        before, after = (undone[drawn[np.argsort(-s[drawn], kind="stable")[:top]]].mean() for s in scores)
        gains.append(after - before)
    return [float(x) for x in np.percentile(gains, [2.5, 97.5])]


def changes_in(path: Path) -> Iterator[dict[str, Any]]:
    with path.open(encoding="utf-8") as f:
        for line in f:
            yield json.loads(line)


def read(folder: Path, case: UseCase) -> tuple[list[BaseEvent], dict[str, float]]:
    """Edits, oldest first, and when each undone one was undone."""
    event_model = case.event_model()
    tags = Tags()
    for change in changes_in(folder / FILES[TAGS]):
        tags.add(change)
    changes = {}  # After an interruption, the stream repeats some.
    for change in changes_in(folder / FILES[EDITS]):
        if _is_article(change):
            changes.setdefault(change["revision"]["rev_id"], change)
    undone_edits = UndoneEdits()
    undone_at: dict[str, float] = {}
    events: list[BaseEvent] = []
    for change in sorted(changes.values(), key=lambda c: c["revision"]["rev_dt"]):
        for event_id in undone_edits.undone_by(change):
            undone_at.setdefault(event_id, datetime.fromisoformat(change["dt"]).timestamp())
        fields = to_fields(change, tags.take(change["revision"]["rev_id"]))
        if fields is not None:
            undone_edits.remember(change)
            events.append(event_model(**fields))
    return events, undone_at


def load(folder: Path, case: UseCase) -> list[tuple[BaseEvent, bool]]:
    """Edits, and whether they were undone, without the last hours."""
    events, undone_at = read(folder, case)
    end = max(e.ts for e in events) - LEFT_OUT_HOURS * 3600
    return [(e, e.event_id in undone_at) for e in events if e.ts <= end]


def evaluate(folder: Path) -> dict[str, Any]:
    state = build_state(CONFIG, allow_restore=False)
    events, undone_at = read(folder, state.use_case)
    rows: list[Row] = []
    ids: list[str] = []
    editor_of: list[str] = []
    times: list[float] = []
    for e in events:
        feats = state.featurizer.ingest_and_featurize(e)
        if not _in_burn_in(state, e):
            rows.append(state.featurizer.with_context(feats, e))
            ids.append(e.event_id)
            editor_of.append(e.entity_id)
            times.append(e.ts)
    ts = np.array(times)
    known_at = np.array([undone_at.get(i, np.inf) for i in ids])
    now = ts.min() + LEARN_HOURS * 3600
    old = ts <= now - state.feedback.cfg.label_delay_seconds
    test = (ts > now) & (ts <= ts.max() - LEFT_OUT_HOURS * 3600)
    # Some edits are undone within seconds, before the service has scored them. Flagging those helps nobody.
    too_late = known_at <= ts + TAGS_WITHIN_S
    already_undone = int((test & too_late).sum())
    test &= ~too_late

    def pick(mask: np.ndarray) -> list[Row]:
        return [r for r, use in zip(rows, mask, strict=True) if use]

    numeric = [*state.featurizer.enabled_features]  # Without the hour, see use_hour in the use case.
    n_old = int(old.sum())
    data = TrainingData(pick(old), known_at[old] <= now, np.ones(n_old), ts[old], np.zeros(n_old, dtype=bool))
    order = np.argsort(data.ts, kind="stable")  # The stream is only nearly in order.
    data = TrainingData([data.rows[i] for i in order], data.is_fraud[order], data.weight, data.ts[order], data.was_flagged)
    categories = state.featurizer.categories
    learned = train_and_test(data, numeric, categories, state.feedback.cfg.min_frauds)
    # The same without knowing anything about the text.
    without = [[f for f in fields if f not in TEXT_FIELDS] for fields in (numeric, categories)]
    blind = FraudScorer.train(data, *without)
    names = state.featurizer.enabled_features
    recent = pick(ts <= now)[-state.models.cfg.train_events :]
    anomaly = state.models.fit_anomaly_model(np.array([[float(r[n]) for n in names] for r in recent]))

    tested, undone = pick(test), np.isfinite(known_at[test])
    warned = np.array([r["warning"] != "none" for r in tested])
    risk = {
        str(c["revision"]["rev_id"]): float(c["predicted_classification"]["probabilities"]["true"])
        for c in changes_in(folder / FILES[RISK])
        if "predicted_classification" in c
    }
    tested_ids = [i for i, use in zip(ids, test, strict=True) if use]
    rated = np.array([i in risk for i in tested_ids])
    unusual = [raw for i in range(0, len(tested), 2000) for _, raw in anomaly.score_batch(tested[i : i + 2000])]

    editors = np.array(editor_of)[test]
    newest = -np.array([float(r["edits_before"]) for r in tested])
    without_text, with_text = blind.raw_scores(tested), learned.raw_scores(tested)

    def day(t: float) -> str:
        return datetime.fromtimestamp(t, UTC).strftime("%Y-%m-%d %H:%M")

    return {
        "learned_from": {"edits": n_old, "undone": int(data.is_fraud.sum()), "from": day(ts.min()), "until": day(now)},
        "tested_on": {"edits": len(tested), "undone": int(undone.sum()), "left_out_because_already_undone": already_undone, "until": day(ts[test].max())},
        "newest_editors_first": quality(newest, undone),
        "anomaly_model": quality(np.array(unusual), undone),
        "learned_without_text": quality(without_text, undone),
        "learned_model": quality(with_text, undone),
        "precision_at_1%_with_each_editor_once": {
            "newest_editors_first": once_per_editor(newest, undone, editors),
            "learned_without_text": once_per_editor(without_text, undone, editors),
            "learned_model": once_per_editor(with_text, undone, editors),
        },
        "gain_from_the_text_95%_range": gain([without_text, with_text], undone, editors),
        "any_warning_sign": {
            "share_of_edits": float(warned.mean()),
            "precision": float(undone[warned].mean()),
            "recall": float(undone[warned].sum() / undone.sum()),
        },
        # It does not rate every edit, so both are compared on those that it does rate.
        "rated_by_both": {
            "edits": int(rated.sum()),
            "wikipedias_own_model": quality(np.array([risk[i] for i in tested_ids if i in risk]), undone[rated]),
            "learned_model": quality(with_text[rated], undone[rated]),
        },
    }


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--hours", type=float, default=36.0)
    p.add_argument("--data", type=Path, help="use the files in this folder instead of collecting")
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
