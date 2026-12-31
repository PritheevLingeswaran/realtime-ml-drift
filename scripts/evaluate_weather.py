"""Does the service recognise dangerous weather? Compare it with the official warnings of the USA.

    python scripts/evaluate_weather.py --days 9      # collects past days first (20 minutes)
    python scripts/evaluate_weather.py               # uses the files collected before

The models learn from the readings and warnings of the first days at 800 random stations. They are tested on
the last three days, at the same stations and at 400 others that they have never seen. The second test says
more about the rest of the world, where no official warnings are available to learn from.
"""

from __future__ import annotations

import argparse
import json
import random
import time
import urllib.parse
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import numpy as np

from scripts.evaluate_public_data import average_precision
from src.feature_engineering.featurizer import Row
from src.models.fraud_model import TrainingData, train_and_test
from src.streaming.runner import build_state
from src.streaming.weather_source import (
    ARCHIVE,
    ARCHIVE_STEP,
    Warnings,
    WeatherConfig,
    WeatherSource,
    load_stations,
    readings_before,
    to_fields,
)

CONFIG = "configs/live_weather.yaml"
DATA = Path("data/external/weather")
STATES = (
    "AL AK AZ AR CA CO CT DE FL GA HI ID IL IN IA KS KY LA ME MD MA MI MN MS MO MT NE NV NH NJ NM NY NC ND OH "
    "OK OR PA RI SC SD TN TX UT VT VA WA WV WI WY"
).split()
TEST_DAYS = 3
LEARN_STATIONS, OTHER_STATIONS = 800, 400
ALERT_RATES = (0.01, 0.05)


def collect(days: int) -> None:
    """Save readings per state and warnings every two hours, up to last midnight."""
    fetch = WeatherSource(WeatherConfig(), None, None, stations={})._download  # type: ignore[arg-type]
    end = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    start = end - timedelta(days=days)
    columns = ("tmpf", "dwpf", "sknt", "gust", "vsby", "alti", "wxcodes")
    query = [("data", c) for c in columns]
    for n, t in ((1, start), (2, end)):
        query += [(f"year{n}", t.year), (f"month{n}", t.month), (f"day{n}", t.day)]
    query += [("tz", "Etc/UTC"), ("format", "onlycomma"), ("missing", "empty"), ("trace", "empty")]
    query += [("report_type", 3), ("report_type", 4)]
    files = {
        f"obs/{s}.csv": f"{ARCHIVE}/cgi-bin/request/asos.py?" + urllib.parse.urlencode([*query, ("network", f"{s}_ASOS")])
        for s in STATES
    }
    t = start
    while t < end:
        files[f"war/{t:%Y%m%d_%H}.json"] = f"{ARCHIVE}/api/1/vtec/county_zone.json?valid={t:%Y-%m-%dT%H:%M:%SZ}"
        t += ARCHIVE_STEP
    form = "%Y-%m-%dT%H:%M:%SZ"
    files["storms.json"] = (
        f"{ARCHIVE}/api/1/vtec/sbw_interval.json?begints={start.strftime(form)}&endts={end.strftime(form)}"
    )
    for name, url in files.items():
        path = DATA / name
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            path.write_bytes(fetch(url))
            time.sleep(1)  # The archive is run by a university for everyone.


def quality(scores: np.ndarray, warned: np.ndarray) -> dict[str, Any]:
    result: dict[str, Any] = {"average_precision": average_precision(warned, scores)}
    order = np.argsort(-scores, kind="stable")
    for rate in ALERT_RATES:
        hits = warned[order[: int(rate * len(scores))]]
        result[f"flagging {rate:.0%}"] = {
            "alerts": len(hits),
            "precision": float(hits.mean()),
            "recall": float(hits.sum() / warned.sum()),
        }
    return result


def evaluate() -> dict[str, Any]:
    stations = {k: s for k, s in load_stations().items() if s.zones}
    warnings = Warnings()
    for path in sorted((DATA / "war").glob("*.json")):
        warnings.add_archive(path.read_bytes())
    # Most warnings of thunderstorms and tornadoes are too short for one look every two hours.
    warnings.add_storms((DATA / "storms.json").read_bytes())
    readings = []
    for path in sorted((DATA / "obs").glob("*.csv")):
        readings += readings_before(path.read_text(encoding="utf-8"), stations)
    seen = sorted({r.station for r in readings} & set(stations))
    random.Random(0).shuffle(seen)
    learning, others = set(seen[:LEARN_STATIONS]), set(seen[LEARN_STATIONS : LEARN_STATIONS + OTHER_STATIONS])
    readings = sorted((r for r in readings if r.station in learning | others), key=lambda r: r.ts)

    state = build_state(CONFIG, allow_restore=False)
    event_model = state.use_case.event_model()
    first, last = readings[0].ts, readings[-1].ts
    # The first day only fills the windows, which look back 24 hours.
    begin, now = first + 86400, last - TEST_DAYS * 86400
    rows: list[Row] = []
    known: list[tuple[float, bool, bool]] = []  # time, during a warning, at a station that was learned from
    newest: dict[str, float] = {}
    for r in readings:
        if r.ts <= newest.get(r.station, 0.0):
            continue
        fields = to_fields(r, stations[r.station], learn=True)
        if fields is None:
            continue
        newest[r.station] = r.ts
        e = event_model(**fields)
        feats = state.featurizer.ingest_and_featurize(e)
        if r.ts >= begin:
            rows.append(state.featurizer.with_context(feats, e))
            known.append((r.ts, warnings.in_effect(stations[r.station].zones, r.ts), r.station in learning))
    ts, warned, is_learning = (np.array(x) for x in zip(*known, strict=True))

    def pick(mask: np.ndarray) -> list[Row]:
        return [r for r, use in zip(rows, mask, strict=True) if use]

    old = is_learning & (ts <= now)
    rng = np.random.default_rng(0)
    # As the service does: all problems, and at most 50,000 others.
    harmless = np.flatnonzero(old & ~warned)
    sample = rng.choice(harmless, min(50_000, len(harmless)), replace=False)
    used = np.sort(np.concatenate([np.flatnonzero(old & warned), sample]))
    data = TrainingData(
        rows=[rows[i] for i in used],
        is_fraud=warned[used],
        weight=np.where(warned[used], 1.0, len(harmless) / len(sample)),
        ts=ts[used],
        was_flagged=np.zeros(len(used), dtype=bool),
    )
    # Without the hour, see use_hour in configs/use_cases/weather.yaml.
    names = state.featurizer.enabled_features
    learned = train_and_test(data, names, state.featurizer.categories, state.feedback.cfg.min_frauds)
    recent = pick(old)[-state.models.cfg.train_events :]
    anomaly = state.models.fit_anomaly_model(np.array([[float(r[n]) for n in names] for r in recent]))

    def day(t: float) -> str:
        return datetime.fromtimestamp(t, UTC).strftime("%Y-%m-%d %H:%M")

    result: dict[str, Any] = {
        "learned_from": {
            "readings": int(old.sum()), "during_a_warning": int((old & warned).sum()),
            "from": day(begin), "until": day(now),
        },
    }  # fmt: skip
    for name, there in (("same_stations", is_learning), ("other_stations", ~is_learning)):
        mask = there & (ts > now)
        tested, truth = pick(mask), warned[mask]
        unusual = [raw for i in range(0, len(tested), 2000) for _, raw in anomaly.score_batch(tested[i : i + 2000])]
        result[name] = {
            "readings": len(tested),
            "during_a_warning": int(truth.sum()),
            "strongest_gusts_first": quality(np.array([float(r["gusts"]) for r in tested]), truth),
            "anomaly_model": quality(np.array(unusual), truth),
            "learned_model": quality(learned.raw_scores(tested), truth),
        }
    return result


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--days", type=int, help="collect this many past days first")
    p.add_argument("--out", type=Path)
    args = p.parse_args()
    if args.days:
        collect(args.days)
    text = json.dumps(evaluate(), indent=2)
    print(text)
    if args.out:
        args.out.write_text(text + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
