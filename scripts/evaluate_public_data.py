"""Measure anomaly alerts and drift alarms on data that this project did not generate.

    python scripts/evaluate_public_data.py cards     # labelled fraud, simulated by Sparkov
    python scripts/evaluate_public_data.py ulb       # real card payments, no card ids
    python scripts/evaluate_public_data.py retail    # real orders of a shop, no fraud labels

Files are downloaded to data/external and checked against a known hash. They are not part of this
repository. See docs/evaluation_public_data.md for sources, licences and results.

"cards" uses October 2019 onwards. Choices were made on January to September only (--part dev).
With --inject, known changes are also added to the data, to see how many of them are noticed.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import random
import urllib.request
import zipfile
from collections import Counter
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np

from src.drift.raw_inputs import RawInputConfig, RawInputDetector
from src.schemas.event_schema import Event
from src.streaming.runner import _in_burn_in, build_state

DATA_DIR = Path("data/external")
SOURCES = {
    "cards": (
        "https://huggingface.co/datasets/santosh3110/credit_card_fraud_transactions/resolve/"
        "63e73d05a06e1b87ef7dd9c6092eabc46245fcac/credit_card_fraud_transactions.zip",
        "0be20e0480cd79790f92e2c103acbd8b2c0500c7dd85fc4d12d67ac6b134548e",
    ),
    "ulb": (
        "https://storage.googleapis.com/download.tensorflow.org/data/creditcard.csv",
        "76274b691b16a6c49d3f159c883398e03ccd6d1ee12d9d8ee38f4b4b98551a89",
    ),
    "retail": (
        "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip",
        "572e36277c2390fbfde10664750731e0a86f55e33470d91919085f0408e67bfb",
    ),
    # Used by scripts/evaluate_machine.py.
    "metro": (
        "https://archive.ics.uci.edu/static/public/791/metropt+3+dataset.zip",
        "aab991a970e58210de853bb8078ce0e63abb4d9412fdc5c79792dae3d8e1721a",
    ),
}
CONFIGS = {
    "cards": "configs/public_cards.yaml",
    "ulb": "configs/public_ulb.yaml",
    "retail": "configs/public_retail.yaml",
}
DAY = 86400.0
# The file starts on 1 January, so 273 days later is 1 October.
CARDS_TEST_START_DAY = 273

LabelledEvent = tuple[Event, bool | None]

# Known changes for --inject: (factor on every amount, share of 12x amounts, share of a new category)
INJECTED = {
    "all amounts +30%": (1.3, 0.0, 0.0),
    "all amounts +10%": (1.1, 0.0, 0.0),
    "3% of amounts 12x": (1.0, 0.03, 0.0),
    "new category, 15% of events": (1.0, 0.0, 0.15),
    "new category, 1% of events": (1.0, 0.0, 0.01),
}
INJECTION_STARTS = 12


def fetch(name: str) -> Path:
    url, expected = SOURCES[name]
    path = DATA_DIR / f"{name}{Path(url).suffix}"
    if not path.exists():
        print(f"Downloading {url}")
        path.parent.mkdir(parents=True, exist_ok=True)
        partial = path.with_suffix(".part")
        urllib.request.urlretrieve(url, partial)
        partial.rename(path)
    with path.open("rb") as f:
        actual = hashlib.file_digest(f, "sha256").hexdigest()
    if actual != expected:
        raise ValueError(f"{path} has an unexpected hash. Delete it to download it again.")
    return path


def load_cards(path: Path, part: str) -> list[LabelledEvent]:
    with zipfile.ZipFile(path) as z, z.open("credit_card_fraud_transactions.csv") as f:
        rows = list(csv.DictReader(io.TextIOWrapper(f, encoding="utf-8")))
    rows.sort(key=lambda r: int(r["unix_time"]))
    split = int(rows[0]["unix_time"]) + CARDS_TEST_START_DAY * DAY
    events = []
    for r in rows:
        if (int(r["unix_time"]) >= split) != (part == "test"):
            continue
        online = r["category"].endswith("_net")
        event = Event(
            event_id=r["trans_num"],
            ts=int(r["unix_time"]),
            # Card numbers in this file are rounded, so the holder is needed to tell cards apart.
            entity_id="|".join((r["cc_num"], r["first"], r["last"], r["dob"])),
            amount=float(r["amt"]),
            merchant_id=r["merchant"],
            merchant_category=r["category"],
            country="US",
            channel="web" if online else "pos",
        )
        events.append((event, r["is_fraud"] == "1"))
    return events


def load_ulb(path: Path) -> list[LabelledEvent]:
    # There is no card id, so each payment is its own entity and only amounts can be judged.
    with path.open(newline="", encoding="utf-8") as f:
        return [
            (
                Event(
                    event_id=str(i),
                    ts=1_377_986_400 + float(r["Time"]),
                    entity_id=str(i),
                    amount=float(r["Amount"]),
                    merchant_id="unknown",
                    merchant_category="unknown",
                    country="unknown",
                    channel="web",
                ),
                None,
            )
            for i, r in enumerate(csv.DictReader(f))
        ]


def load_retail(path: Path) -> list[LabelledEvent]:
    from python_calamine import CalamineWorkbook

    with zipfile.ZipFile(path) as z:
        book = CalamineWorkbook.from_filelike(io.BytesIO(z.read("online_retail_II.xlsx")))
    lines: dict[tuple[str, str], list[Any]] = {}
    seen_sheet: dict[tuple[str, str], str] = {}
    for sheet in book.sheet_names:
        for row in book.get_sheet_by_name(sheet, load_merged_cells=False).to_python(skip_empty_area=True)[1:]:
            invoice, _, _, quantity, at, price, customer, country = row
            # Cancelled invoices are text such as C489449. Guests have no customer id.
            if isinstance(invoice, str) or customer in ("", None) or quantity <= 0:
                continue
            key = (str(int(invoice)), str(int(customer)))
            # The two sheets overlap by nine days, so take each invoice from one sheet only.
            if seen_sheet.setdefault(key, sheet) != sheet:
                continue
            order = lines.setdefault(key, [at, 0.0, country])
            order[0] = min(order[0], at)
            order[1] += quantity * price
    events = [
        (
            Event(
                event_id=invoice,
                ts=at.replace(tzinfo=UTC).timestamp(),
                entity_id=customer,
                amount=amount,
                merchant_id="shop",
                merchant_category="retail",
                country=country,
                channel="web",
            ),
            None,
        )
        for (invoice, customer), (at, amount, country) in lines.items()
    ]
    return sorted(events, key=lambda x: x[0].ts)


def load(name: str, part: str) -> list[LabelledEvent]:
    path = fetch(name)
    if name == "cards":
        return load_cards(path, part)
    return load_ulb(path) if name == "ulb" else load_retail(path)


def average_precision(labels: np.ndarray, scores: np.ndarray) -> float:
    hits = labels[np.argsort(-scores, kind="stable")]
    return float((np.cumsum(hits) / np.arange(1, len(hits) + 1))[hits].mean())


def label_metrics(labels: np.ndarray, scores: np.ndarray, flagged: np.ndarray, cards: list[str]) -> dict[str, Any]:
    fraud_cards = {c for c, y in zip(cards, labels, strict=True) if y}
    caught = {c for c, y, a in zip(cards, labels, flagged, strict=True) if y and a}
    hits = int((labels & flagged).sum())
    return {
        "alerts": int(flagged.sum()),
        "alert_rate": float(flagged.mean()),
        "precision": hits / max(1, int(flagged.sum())),
        "recall": hits / int(labels.sum()),
        "cards_with_fraud": len(fraud_cards),
        "cards_caught": len(caught),
        "average_precision": average_precision(labels, scores),
    }


def evaluate(events: Iterable[LabelledEvent], config: str, model_seed: int | None = None) -> dict[str, Any]:
    """Run the same steps as the service, but without its queue, metrics and files."""
    state = build_state(config, allow_restore=False)
    if model_seed is not None:
        state.scorer.model._m.set_params(random_state=model_seed)
    ready: list[tuple[Event, bool | None, dict[str, float]]] = []
    total = 0
    for e, label in events:
        total += 1
        feats = state.featurizer.ingest_and_featurize(e)
        burn_in = _in_burn_in(state, e)
        if burn_in or not state.scorer.ready:
            if not burn_in:
                state.scorer.warmup_update(feats)
            continue
        ready.append((e, label, feats))
    if not ready:
        raise ValueError("Every event was used for warm-up.")
    scores = [
        s
        for i in range(0, len(ready), 2000)
        for s, _ in state.scorer.score_batch([f for _, _, f in ready[i : i + 2000]])
    ]

    evaluations = active_evaluations = small_active_evaluations = alarms = small_alarms = 0
    was_active = was_small = False
    reasons: Counter[str] = Counter()
    first_alarms: list[str] = []
    flagged = np.zeros(len(ready), dtype=bool)
    for i, ((e, _, feats), score) in enumerate(zip(ready, scores, strict=True)):
        drift = state.drift.update(feats=feats, score=score, ts=e.ts, raw=e.model_dump())
        flagged[i] = score >= state.threshold.update(
            score=score, ts=e.ts, drift_active=drift.drift_active
        )
        if drift.drift_evaluated:
            evaluations += 1
            active_evaluations += int(drift.drift_active)
            small_active_evaluations += int(drift.small_drift_active)
            if drift.drift_active:
                reasons.update(drift.drift_reasons)
        if drift.drift_active and not was_active:
            alarms += 1
            if len(first_alarms) < 5:
                at = datetime.fromtimestamp(e.ts, tz=UTC).strftime("%Y-%m-%d %H:%M")
                first_alarms.append(f"{at}: {', '.join(drift.drift_reasons)}")
        was_active = drift.drift_active
        small_alarms += int(drift.small_drift_active and not was_small)
        was_small = drift.small_drift_active

    days = (ready[-1][0].ts - ready[0][0].ts) / DAY
    result: dict[str, Any] = {
        "events": total,
        "events_scored": len(ready),
        "days_scored": round(days, 1),
        "drift": {
            "alarms": alarms,
            "alarms_per_day": alarms / days,
            "share_of_checks_active": active_evaluations / max(1, evaluations),
            "reasons": dict(reasons.most_common()),
            "first_alarms": first_alarms,
        },
        "small_drift_warnings": {
            "count": small_alarms,
            "share_of_checks_active": small_active_evaluations / max(1, evaluations),
        },
        "anomaly_alert_rate": float(flagged.mean()),
    }
    if ready[0][1] is not None:
        labels = np.array([bool(y) for _, y, _ in ready])
        cards = [e.entity_id for e, _, _ in ready]
        amounts = np.array([e.amount for e, _, _ in ready])
        largest = np.zeros(len(ready), dtype=bool)
        largest[np.argsort(-amounts, kind="stable")[: int(flagged.sum())]] = True
        result["fraud_rate"] = float(labels.mean())
        result["service"] = label_metrics(labels, np.array(scores), flagged, cards)
        # A fair opponent: the same number of alerts, spent on the largest amounts.
        result["largest_amounts_rule"] = label_metrics(labels, amounts, largest, cards)
    return result


def _notices(
    cfg: RawInputConfig, snapshot: dict[str, Any], events: list[Event], change: str, seed: int
) -> int | None:
    """Return after how many changed events the detector fires, or None."""
    factor, spikes, new_category = INJECTED[change]
    rng = random.Random(seed)
    detector = RawInputDetector(cfg)
    detector.load_snapshot_state(snapshot)
    for i, e in enumerate(events, 1):
        raw = e.model_dump()
        raw["amount"] *= factor * (12.0 if rng.random() < spikes else 1.0)
        if rng.random() < new_category:
            raw["merchant_category"] = "never_seen_before"
        detector.observe(raw, e.ts)
        if i % 200 == 0 and detector.evaluate():
            return i
    return None


def inject(events: list[Event], config: str) -> dict[str, Any]:
    """Start each known change at several moments and count how often the raw checks notice it."""
    monitor = build_state(config, allow_restore=False).drift
    result = {}
    for name, cfg in (("drift", monitor.cfg.raw_inputs), ("small_drift", monitor.cfg.small_drift)):
        horizon = cfg.window_events + 3000
        detector = RawInputDetector(cfg)
        starts: set[int] = set()
        trials = 0
        delays: dict[str, list[int]] = {change: [] for change in INJECTED}
        for i, e in enumerate(events):
            if detector.ready and not starts:
                first, last = i + cfg.window_events, len(events) - horizon
                starts = {int(x) for x in np.linspace(first, last, INJECTION_STARTS)}
            # A change cannot be noticed while the detector is already firing.
            if i in starts and not detector.active:
                trials += 1
                snapshot = detector.snapshot_state()
                for change, found in delays.items():
                    delay = _notices(cfg, snapshot, events[i : i + horizon], change, seed=i)
                    if delay is not None:
                        found.append(delay)
            detector.observe(e.model_dump(), e.ts)
            if i % 200 == 0:
                detector.evaluate()
        result[name] = {
            change: {
                "noticed": len(found),
                "trials": trials,
                "median_delay_events": float(np.median(found)) if found else None,
            }
            for change, found in delays.items()
        }
    return result


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("dataset", choices=sorted(CONFIGS))
    p.add_argument("--part", choices=["dev", "test"], default="test", help="only used by cards")
    p.add_argument("--config")
    p.add_argument("--model-seed", type=int)
    p.add_argument("--inject", action="store_true", help="also measure how many changes are noticed")
    p.add_argument("--out", type=Path)
    args = p.parse_args()
    config = args.config or CONFIGS[args.dataset]
    events = load(args.dataset, args.part)
    result = {
        "dataset": args.dataset,
        "part": args.part if args.dataset == "cards" else "all",
        "config": config,
        **evaluate(events, config, args.model_seed),
    }
    if args.inject:
        result["injected_changes"] = inject([e for e, _ in events], config)
    text = json.dumps(result, indent=2)
    print(text)
    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
