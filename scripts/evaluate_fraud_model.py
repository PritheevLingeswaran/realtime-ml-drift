"""Measure the fraud model and the reasons for alerts on labelled card payments.

    python scripts/evaluate_fraud_model.py --part dev    # learn January to June, test July to September
    python scripts/evaluate_fraud_model.py --part test   # learn January to September, test October on

The events go through the same steps as in the service, in their real order: the anomaly model is
live first, the feedback store remembers what it scored, frauds are reported to that store, and the
fraud model learns from it. Then both models score later events. Choices were made with --part dev.
See docs/evaluation_public_data.md for the data and the results.
"""

from __future__ import annotations

import argparse
import json
import tempfile
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

import numpy as np

from scripts.evaluate_public_data import (
    CONFIGS,
    DAY,
    LabelledEvent,
    fetch,
    label_metrics,
    load_cards,
)
from src.drift.adaptation import ThresholdController
from src.feature_engineering.featurizer import Row
from src.feedback.store import FeedbackConfig, FeedbackStore
from src.models.explain import explain
from src.models.fraud_model import FraudScorer, TrainingData, train_and_test
from src.models.shadow import Scorer
from src.streaming.runner import ServiceState, _in_burn_in, build_state

CHUNK = 2000
# The service switches the threshold with the scores of this many recent events.
SWITCH_EVENTS = 5000
JULY = 181


def scores_of(scorer: Scorer, rows: list[Row]) -> list[float]:
    chunks = (rows[i : i + CHUNK] for i in range(0, len(rows), CHUNK))
    return [score for chunk in chunks for score, _ in scorer.score_batch(chunk)]


def score_events(
    state: ServiceState, events: list[LabelledEvent]
) -> tuple[list[LabelledEvent], list[Row], np.ndarray, np.ndarray]:
    """Returns the scored events, their rows and scores, and the threshold for each of them."""
    scored: list[LabelledEvent] = []
    rows: list[Row] = []
    for e, label in events:
        feats = state.featurizer.ingest_and_featurize(e)
        if _in_burn_in(state, e) or not state.scorer.ready:
            if state.runtime.burn_in_done:
                state.scorer.warmup_update(feats)  # type: ignore[union-attr]
            continue
        scored.append((e, label))
        rows.append(state.featurizer.with_context(feats, e))
    scores = scores_of(state.scorer, rows)
    return scored, rows, np.array(scores), thresholds(state.threshold, scored, scores)


def thresholds(
    controller: ThresholdController, events: list[LabelledEvent], scores: list[float]
) -> np.ndarray:
    # Drift alarms, which pause the threshold, are left out here.
    pairs = zip(events, scores, strict=True)
    return np.array([controller.update(score=s, ts=e.ts, drift_active=False) for (e, _), s in pairs])


def alert_reasons(
    state: ServiceState, scorer: Scorer, rows: list[Row], flagged: np.ndarray, threshold: np.ndarray
) -> dict[str, Any]:
    """How often the stated values are the whole reason: with usual ones there is no alert."""
    window = float(state.config["feature_engineering"]["window_seconds"])
    chosen = np.flatnonzero(flagged)
    if len(chosen) > 3000:
        chosen = np.random.default_rng(0).choice(chosen, 3000, replace=False)
    complete, count, first = 0, 0, Counter[str]()
    examples = []
    for i in chosen.tolist():
        reasons = explain(scorer, rows[i], float(threshold[i]), window, state.use_case)
        if not reasons:
            continue
        complete += min(r["score_without"] for r in reasons) < threshold[i]
        count += len(reasons)
        first[reasons[0]["feature"]] += 1
        if len(examples) < 5:
            examples.append([r["text"] for r in reasons])
    return {
        "alerts_explained": len(chosen),
        "share_where_reasons_are_enough": complete / len(chosen),
        "reasons_per_alert": count / len(chosen),
        "most_important": dict(first.most_common()),
        "examples": examples,
    }


def recall_at(scores: np.ndarray, alerts: int, of: np.ndarray) -> float:
    flagged = np.zeros(len(scores), dtype=bool)
    flagged[np.argsort(-scores, kind="stable")[:alerts]] = True
    return float(flagged[of].mean())


def unknown_kinds(
    data: TrainingData,
    numeric: list[str],
    categorical: list[str],
    events: list[LabelledEvent],
    rows: list[Row],
    scores: dict[str, np.ndarray],
    alerts: int,
) -> dict[str, dict[str, float]]:
    """Train without any fraud in one category. Is such fraud still found when it first appears?"""
    category = np.array([e.merchant_category for e, _ in events])
    fraud = np.array([bool(y) for _, y in events])
    known = np.array([str(r["merchant_category"]) for r in data.rows])
    out = {}
    for name, frauds in Counter(category[fraud].tolist()).most_common(4):
        blind = FraudScorer.train(data.select(~(data.is_fraud & (known == name))), numeric, categorical)
        of = fraud & (category == name)
        out[name] = {
            "frauds": frauds,
            "recall_anomaly_model": recall_at(scores["anomaly"], alerts, of),
            "recall_fraud_model": recall_at(scores["fraud"], alerts, of),
            "recall_fraud_model_that_never_saw_it": recall_at(blind.raw_scores(rows), alerts, of),
        }
    return out


def evaluate(
    learn: list[LabelledEvent],
    test: list[LabelledEvent],
    config: str,
    reported: float = 1.0,
    with_unknown_kinds: bool = False,
    log: Callable[[str], None] = print,
) -> dict[str, Any]:
    state = build_state(config, allow_restore=False)
    numeric = [*state.featurizer.enabled_features, "hour"]
    categorical = state.featurizer.categories
    errors: list[Exception] = []
    with tempfile.TemporaryDirectory() as directory:
        store = FeedbackStore(
            FeedbackConfig(path=f"{directory}/feedback.db", **state.config["feedback"]), errors.append
        )
        learn, rows, scores, limits = score_events(state, learn)
        for (e, _), row, score, limit in zip(learn, rows, scores.tolist(), limits.tolist(), strict=True):
            store.remember(e.event_id, e.ts, score, score >= limit, 1, row)
            if len(store._buffer) == 0:
                store.quality(1e-9)  # Wait, because this is much faster than real events.
        store.flush()
        rng = np.random.default_rng(0)
        frauds = [e.event_id for e, y in learn if y and rng.random() < reported]
        store.label(dict.fromkeys(frauds, True), "evaluation")
        data = store.training_data([*numeric, *categorical])
        store.close()
    if errors:
        raise errors[0]
    log("training")
    fraud_model = train_and_test(data, numeric, categorical, state.feedback.cfg.min_frauds)
    recent_scores = scores_of(fraud_model, rows[-SWITCH_EVENTS:])
    del rows

    test, rows, anomaly_scores, anomaly_limits = score_events(state, test)
    fraud_scores = np.array(scores_of(fraud_model, rows))
    # As if the fraud model had been promoted right before the test. This needs a threshold of its
    # own: the other one has already seen the test period.
    controller = ThresholdController(state.threshold.cfg)
    controller.switch_scores(recent_scores)
    fraud_limits = thresholds(controller, test, fraud_scores.tolist())
    log("scored")

    labels = np.array([bool(y) for _, y in test])
    cards = [e.entity_id for e, _ in test]
    result: dict[str, Any] = {
        "reported_share_of_frauds": reported,
        "frauds_learned_from": fraud_model.details["frauds_learned_from"],
        "report_before_promotion": fraud_model.details["test_on_newest_events"],
        "test_events": len(test),
        "test_frauds": int(labels.sum()),
    }
    models: list[tuple[str, Scorer, np.ndarray, np.ndarray]] = [
        ("anomaly_model", state.scorer, anomaly_scores, anomaly_limits),
        ("fraud_model", fraud_model, fraud_scores, fraud_limits),
    ]
    for name, model, model_scores, model_limits in models:
        flagged = model_scores >= model_limits
        result[name] = {
            "alert_rate": float(flagged.mean()),
            **label_metrics(labels, model_scores, flagged, cards),
            "reasons": alert_reasons(state, model, rows, flagged, model_limits),
        }
    if with_unknown_kinds:
        result["frauds_of_a_kind_never_reported_before"] = unknown_kinds(
            data,
            numeric,
            categorical,
            test,
            rows,
            {"anomaly": anomaly_scores, "fraud": fraud_scores},
            int(0.01 * len(test)),
        )
    return result


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--part", choices=["dev", "test"], default="test")
    p.add_argument("--reported", type=float, default=1.0, help="share of frauds that someone reports")
    p.add_argument("--unknown-kinds", action="store_true", help="also test on fraud not seen before")
    p.add_argument("--out", type=Path)
    args = p.parse_args()
    path = fetch("cards")
    learn = load_cards(path, "dev")
    if args.part == "test":
        test = load_cards(path, "test")
    else:
        split = learn[0][0].ts + JULY * DAY
        learn, test = [x for x in learn if x[0].ts < split], [x for x in learn if x[0].ts >= split]
    result = {"part": args.part, **evaluate(learn, test, CONFIGS["cards"], args.reported, args.unknown_kinds)}
    text = json.dumps(result, indent=2)
    print(text)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
