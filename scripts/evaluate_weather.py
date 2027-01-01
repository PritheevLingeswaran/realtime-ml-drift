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
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NamedTuple

import numpy as np

from scripts.evaluate_public_data import average_precision
from src.feature_engineering.featurizer import Row
from src.models.fraud_model import FraudScorer, TrainingData, train_and_test
from src.streaming.runner import ServiceState, build_state
from src.streaming.weather_source import (
    ARCHIVE,
    ARCHIVE_STEP,
    Reading,
    Station,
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
PAUSE_S = 4.0


def collect(days: int, end: datetime, folder: Path) -> None:
    """Save readings per state and warnings every two hours, up to this midnight."""
    fetch = WeatherSource(WeatherConfig(), None, None, stations={})._download  # type: ignore[arg-type]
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
        path = folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            path.write_bytes(fetch(url))
            time.sleep(PAUSE_S)  # The archive is run by a university for everyone.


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


@dataclass
class Table:
    """Readings with everything the models see, and whether each was during an official warning."""

    rows: list[Row]
    ts: np.ndarray
    warned: np.ndarray
    station: np.ndarray

    def pick(self, mask: np.ndarray) -> list[Row]:
        return [self.rows[i] for i in np.flatnonzero(mask)]


def saved_warnings(folder: Path) -> Warnings:
    warnings = Warnings()
    for path in sorted((folder / "war").glob("*.json")):
        warnings.add_archive(path.read_bytes())
    # Most warnings of thunderstorms and tornadoes are too short for one look every two hours.
    for path in sorted(folder.glob("storms*.json")):
        warnings.add_storms(path.read_bytes())
    return warnings


def table(state: ServiceState, readings: list[Reading], stations: dict[str, Station], warnings: Warnings) -> Table:
    """The features of each reading, from the readings before it."""
    event_model = state.use_case.event_model()
    # The first day only fills the windows, which look back 24 hours.
    begin = readings[0].ts + 86400
    rows: list[Row] = []
    known: list[tuple[float, bool, str]] = []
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
            known.append((r.ts, warnings.in_effect(stations[r.station].zones, r.ts), r.station))
    return Table(rows, *(np.array(x) for x in zip(*known, strict=True)))


class Models(NamedTuple):
    learned: FraudScorer
    anomaly: Any

    def compare(self, tested: list[Row], truth: np.ndarray) -> dict[str, Any]:
        unusual = [raw for i in range(0, len(tested), 2000) for _, raw in self.anomaly.score_batch(tested[i : i + 2000])]
        return {
            "readings": len(tested),
            "during_a_warning": int(truth.sum()),
            "strongest_gusts_first": quality(np.array([float(r["gusts"]) for r in tested]), truth),
            "anomaly_model": quality(np.array(unusual), truth),
            "learned_model": quality(self.learned.raw_scores(tested), truth),
        }


def learn(state: ServiceState, t: Table, old: np.ndarray) -> Models:
    rng = np.random.default_rng(0)
    # As the service does: all problems, and at most 50,000 others.
    harmless = np.flatnonzero(old & ~t.warned)
    sample = rng.choice(harmless, min(50_000, len(harmless)), replace=False)
    used = np.sort(np.concatenate([np.flatnonzero(old & t.warned), sample]))
    data = TrainingData(
        rows=[t.rows[i] for i in used],
        is_fraud=t.warned[used],
        weight=np.where(t.warned[used], 1.0, len(harmless) / len(sample)),
        ts=t.ts[used],
        was_flagged=np.zeros(len(used), dtype=bool),
    )
    # Without the hour, see use_hour in configs/use_cases/weather.yaml.
    names = state.featurizer.enabled_features
    learned = train_and_test(data, names, state.featurizer.categories, state.feedback.cfg.min_frauds)
    recent = t.pick(old)[-state.models.cfg.train_events :]
    return Models(learned, state.models.fit_anomaly_model(np.array([[float(r[n]) for n in names] for r in recent])))


def learned_from(t: Table, old: np.ndarray) -> dict[str, Any]:
    def day(ts: float) -> str:
        return datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%d %H:%M")

    return {
        "readings": int(old.sum()), "during_a_warning": int((old & t.warned).sum()),
        "from": day(t.ts[0]), "until": day(t.ts[old].max()),
    }  # fmt: skip


def period(folder: Path, split: int = 0) -> tuple[ServiceState, Table, np.ndarray, np.ndarray]:
    """One period in the USA, which stations are learned from, and which readings are old enough to learn from."""
    stations = {k: s for k, s in load_stations().items() if s.zones}
    readings = []
    for path in sorted((folder / "obs").glob("*.csv")):
        readings += readings_before(path.read_text(encoding="utf-8"), stations)
    seen = sorted({r.station for r in readings} & set(stations))
    random.Random(split).shuffle(seen)
    learning, others = set(seen[:LEARN_STATIONS]), set(seen[LEARN_STATIONS : LEARN_STATIONS + OTHER_STATIONS])
    readings = sorted((r for r in readings if r.station in learning | others), key=lambda r: r.ts)
    state = build_state(CONFIG, allow_restore=False)
    t = table(state, readings, stations, saved_warnings(folder))
    return state, t, np.isin(t.station, sorted(learning)), t.ts <= readings[-1].ts - TEST_DAYS * 86400


def evaluate(folder: Path, earlier: Path | None = None, split: int = 0) -> dict[str, Any]:
    """With `earlier`, also test the models that learned from that other period."""
    state, t, is_learning, is_old = period(folder, split)
    models = learn(state, t, is_learning & is_old)
    result: dict[str, Any] = {"learned_from": learned_from(t, is_learning & is_old)}
    for name, there in (("same_stations", is_learning), ("other_stations", ~is_learning)):
        mask = there & ~is_old
        result[name] = models.compare(t.pick(mask), t.warned[mask])
    if earlier is not None:
        mask = ~is_learning & ~is_old
        other_state, other, was_learning, was_old = period(earlier, split)
        old_models = learn(other_state, other, was_learning & was_old)
        result["other_stations_model_of_another_season"] = {
            "learned_from": learned_from(other, was_learning & was_old),
            "learned_model": old_models.compare(t.pick(mask), t.warned[mask])["learned_model"],
        }
    return result


def summary(results: list[dict[str, Any]]) -> dict[str, Any]:
    """Average, lowest and highest value of each number over several random choices of stations."""
    first = results[0]
    if isinstance(first, dict):
        return {k: summary([r[k] for r in results]) for k in first}
    if isinstance(first, str):
        return first  # type: ignore[return-value]
    return {"mean": float(np.mean(results)), "lowest": min(results), "highest": max(results)}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--days", type=int, help="collect this many past days first")
    p.add_argument("--until", help="the day after the last one to collect, such as 2026-07-19 (default: today)")
    p.add_argument("--folder", type=Path, default=DATA)
    p.add_argument("--earlier", type=Path, help="also test a model that learned from the period in this folder")
    p.add_argument("--splits", type=int, default=5, help="how many random choices of stations to average")
    p.add_argument("--out", type=Path)
    args = p.parse_args()
    if args.days:
        end = datetime.fromisoformat(args.until) if args.until else datetime.now(UTC)
        collect(args.days, end.replace(hour=0, minute=0, second=0, microsecond=0, tzinfo=UTC), args.folder)
    n = args.splits
    # Weather comes in regions, so a single choice of stations can be lucky or unlucky.
    with ProcessPoolExecutor(3) as pool:
        results = list(pool.map(evaluate, [args.folder] * n, [args.earlier] * n, range(n)))
    text = json.dumps({"splits": n, **summary(results)}, indent=2)
    print(text)
    if args.out:
        args.out.write_text(text + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
