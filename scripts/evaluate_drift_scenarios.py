"""Measure drift detection on each synthetic drift type, over several seeds.

Timestamps are simulated, so results are deterministic and independent of machine speed.
Each stream is: stable -> drift -> recovered. Alerts are judged at evaluation points only.
Points just after drift ends are left out, because rolling features still contain drifted events.

    python scripts/evaluate_drift_scenarios.py --config configs/demo.yaml --seeds 5

Choose settings on seeds 1 to 5 only. Report on other seeds, such as --first-seed 101 --seeds 20.
"""

from __future__ import annotations

import argparse
import json
import os
import random
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from typing import Any

from src.schemas.event_schema import Event
from src.streaming.runner import ServiceState, _in_burn_in, build_state
from src.streaming.sources import (
    CHANNELS,
    COUNTRIES,
    DEVICE_TYPES,
    DriftScenario,
    SyntheticTransactionSource,
)

SCENARIOS = ["none", "mean_shift_amount", "bursty_entities", "new_category"]


def make_events(
    cfg: dict[str, Any], scenario: str, seed: int, stable: int, drift: int, recovery: int
) -> list[Event]:
    scfg = cfg["streaming"]
    rate = float(scfg["event_rate_per_sec"])
    cardinality = int(scfg["entity_cardinality"])
    src = SyntheticTransactionSource(
        seed=seed,
        event_rate_per_sec=rate,
        entity_cardinality=cardinality,
        max_events=0,
        drift=DriftScenario(enabled=scenario != "none", drift_start_event=0, drift_type=scenario),
    )
    rng: random.Random = src.rng
    out = []
    for i in range(stable + drift + recovery):
        drifted = scenario != "none" and stable <= i < stable + drift
        out.append(
            Event(
                event_id=f"{scenario}-{seed}-{i}",
                ts=1_700_000_000.0 + i / rate,
                entity_id=f"acct_{rng.randrange(cardinality):06d}",
                amount=src._amount(drifted),
                merchant_id=f"m_{rng.randrange(2000):04d}",
                merchant_category=src._merchant_category(drifted),
                country=rng.choice(COUNTRIES),
                channel=rng.choice(CHANNELS),  # type: ignore[arg-type]
                device_type=rng.choice(DEVICE_TYPES),  # type: ignore[arg-type]
                drift_tag=scenario if drifted else None,
            )
        )
    return out


def run_stream(
    state: ServiceState, events: list[Event], stable: int, drift: int, has_drift: bool
) -> dict[str, Any]:
    """Drive the real featurizer, scorer, drift monitor and threshold controller."""
    r: dict[str, Any] = {
        "tp": 0, "fn": 0, "fp": 0, "tn": 0,
        "delay_events": None, "threshold_updates_during_drift": 0, "active_events_in_drift": 0,
        "reasons": Counter(), "anomalies_before_drift": 0, "events_before_drift": 0,
    }
    cfg = state.config
    rate = float(cfg["streaming"]["event_rate_per_sec"])
    washout = int(rate * float(cfg["feature_engineering"]["window_seconds"])) + int(cfg["drift"]["window_size"])
    feats_ready, rows = [], []
    for i, e in enumerate(events):
        feats = state.featurizer.ingest_and_featurize(e)
        burn_in = _in_burn_in(state, e)
        if burn_in or not state.scorer.ready:
            if not burn_in:
                state.scorer.warmup_update(feats)
            continue
        feats_ready.append(feats)
        rows.append((i, e))
    scores = []
    for j in range(0, len(feats_ready), 2000):
        scores.extend(s for s, _ in state.scorer.score_batch(feats_ready[j : j + 2000]))

    for (i, e), feats, score in zip(rows, feats_ready, scores, strict=True):
        st = state.drift.update(feats=feats, score=score, ts=e.ts, raw=e.model_dump())
        before = state.threshold.threshold
        after = state.threshold.update(score=score, ts=e.ts, drift_active=st.drift_active)
        in_drift = has_drift and stable <= i < stable + drift
        in_washout = has_drift and stable + drift <= i < stable + drift + washout
        if i < stable:
            r["events_before_drift"] += 1
            r["anomalies_before_drift"] += int(score >= after)
        if in_drift:
            r["active_events_in_drift"] += int(st.drift_active)
            if st.drift_active and r["delay_events"] is None:
                r["delay_events"] = i - stable + 1
            if r["delay_events"] is not None and before != after:
                r["threshold_updates_during_drift"] += 1
        if st.drift_evaluated and not in_washout:
            key = ("tp" if st.drift_active else "fn") if in_drift else ("fp" if st.drift_active else "tn")
            r[key] += 1
            if in_drift:
                r["reasons"].update(st.drift_reasons)
    return r


def summarise(runs: list[dict[str, Any]], drift: int, has_drift: bool) -> dict[str, Any]:
    tp, fn, fp, tn = (sum(r[k] for r in runs) for k in ("tp", "fn", "fp", "tn"))
    delays = sorted(r["delay_events"] for r in runs if r["delay_events"] is not None)
    precision = tp / (tp + fp) if tp + fp else None
    recall = tp / (tp + fn) if tp + fn else None
    f1 = 2 * precision * recall / (precision + recall) if precision and recall else (0.0 if has_drift else None)
    return {
        "streams": len(runs),
        "evaluation_points": tp + fn + fp + tn,
        "tp": tp, "fn": fn, "fp": fp, "tn": tn,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "false_positive_rate": fp / (fp + tn) if fp + tn else None,
        "streams_detected": len(delays) if has_drift else None,
        "median_delay_events": delays[len(delays) // 2] if delays else None,
        "drift_time_flagged": sum(r["active_events_in_drift"] for r in runs) / (drift * len(runs)) if has_drift else None,
        "drift_reasons": dict(sum((r["reasons"] for r in runs), Counter()).most_common()),
        "anomaly_rate_before_drift": sum(r["anomalies_before_drift"] for r in runs)
        / max(1, sum(r["events_before_drift"] for r in runs)),
        "threshold_updates_after_detection": sum(r["threshold_updates_during_drift"] for r in runs),
    }


def run_one(job: tuple[str, str, int, int, int, int]) -> dict[str, Any]:
    config, scenario, seed, stable, drift, recovery = job
    state = build_state(config, allow_restore=False)
    events = make_events(state.config, scenario, seed, stable, drift, recovery)
    return run_stream(state, events, stable, drift, scenario != "none")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", default="configs/demo.yaml")
    p.add_argument("--seeds", type=int, default=5)
    p.add_argument("--first-seed", type=int, default=1)
    p.add_argument("--jobs", type=int, default=min(4, os.cpu_count() or 1))
    p.add_argument("--stable", type=int, default=20000)
    p.add_argument("--drift", type=int, default=6000)
    p.add_argument("--recovery", type=int, default=10000)
    p.add_argument("--out", type=Path, default=Path("artifacts/drift_scenarios.json"))
    args = p.parse_args()

    results: dict[str, Any] = {}
    seeds = range(args.first_seed, args.first_seed + args.seeds)
    with ProcessPoolExecutor(max_workers=max(1, args.jobs)) as pool:
        for scenario in SCENARIOS:
            jobs = [
                (args.config, scenario, seed, args.stable, args.drift, args.recovery)
                for seed in seeds
            ]
            runs = list(pool.map(run_one, jobs))
            results[scenario] = summarise(runs, args.drift, scenario != "none")
            print(scenario, json.dumps(results[scenario]), flush=True)

    args.out.parent.mkdir(parents=True, exist_ok=True)
    payload = {"config": args.config, "seeds": [seeds.start, seeds.stop - 1], "stable": args.stable, "drift": args.drift, "recovery": args.recovery, "results": results}
    args.out.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print(f"Saved {args.out}")


if __name__ == "__main__":
    main()
