"""Does the weather model work in other countries? Compare it with the official warnings of Canada and Europe.

    python scripts/evaluate_weather_abroad.py

The model learns as in the service, from warnings in the USA. It is tested in Canada and Europe on days and at
stations that it has never seen. A second model also learned from half of the stations there.

The files are collected beforehand, in data/external:
- weather_world/*.csv: readings of all stations, one file per day, from the archive of Iowa State University
- weather_usa/: warnings in the USA, as collected by evaluate_weather.py
- canada/*.cap: https://dd.weather.gc.ca keeps the messages of 30 days
- europe/*.json: https://feeds.meteoalarm.org had warnings of the last five days, but not those that were
  cancelled or replaced. europe/geocodes.json and europe/aliases.csv describe the areas, from
  https://gitlab.com/meteoalarm-pm-group/documents
"""

from __future__ import annotations

import argparse
import csv
import gzip
import json
import random
from concurrent.futures import ProcessPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np

from scripts.evaluate_weather import (
    CONFIG,
    LEARN_STATIONS,
    OTHER_STATIONS,
    Table,
    learn,
    saved_warnings,
    summary,
    table,
)
from scripts.warnings_abroad import Place, Places, canada, europe
from src.streaming.runner import build_state
from src.streaming.weather_source import Station, Warnings, load_stations, readings_before

DATA = Path("data/external")
DAY_S = 86400

def _day(number: int) -> float:
    return datetime(2026, 12, number, tzinfo=UTC).timestamp()


# The first day only fills the windows. Learn from the next ones until the second day, test until the third.
# The warnings of Europe are only known for the first of these periods.
PERIODS = {"end": (22, 29, 32), "after_christmas": (22, 26, 29), "middle": (12, 18, 21), "start": (4, 10, 13)}
# The warnings of Europe are only known from here on.
EUROPE_FROM = _day(28)
EUROPE = {
    "austria": "AT", "belgium": "BE", "bosnia-herzegovina": "BA", "bulgaria": "BG", "croatia": "HR", "cyprus": "CY",
    "czechia": "CZ", "denmark": "DK", "estonia": "EE", "finland": "FI", "france": "FR", "germany": "DE", "greece": "GR",
    "hungary": "HU", "iceland": "IS", "ireland": "IE", "israel": "IL", "italy": "IT", "latvia": "LV", "lithuania": "LT",
    "luxembourg": "LU", "moldova": "MD", "montenegro": "ME", "netherlands": "NL", "norway": "NO", "poland": "PL",
    "portugal": "PT", "serbia": "RS", "slovakia": "SK", "slovenia": "SI", "spain": "ES", "sweden": "SE",
    "switzerland": "CH", "ukraine": "UA", "united-kingdom": "GB",
}  # fmt: skip
Region = tuple[dict[str, Station], Warnings, dict[str, float]]


def places(countries: set[str]) -> Places:
    content = gzip.decompress((DATA / "weather/stations/names.json.gz").read_bytes())
    return Places(
        Place(x["icaoId"], x["lat"], x["lon"], x["elev"] or 0.0)
        for x in json.loads(content)
        if x["icaoId"] and x["country"] in countries and "METAR" in x["siteType"]
    )


def areas(known: Places) -> dict[str, np.ndarray]:
    """Which stations are in each area of MeteoAlarm. Some countries use other codes for the same areas."""
    found: dict[str, np.ndarray] = {}
    for area in json.loads((DATA / "europe/geocodes.json").read_bytes())["features"]:
        shape = area["geometry"]
        polygons = shape["coordinates"] if shape["type"] == "MultiPolygon" else [shape["coordinates"]]
        inside = np.zeros(len(known.all), dtype=bool)
        for outline, *_ in polygons:
            inside |= known.inside([(lat, lon) for lon, lat, *_ in outline])
        found[area["properties"]["code"]] = inside
    with (DATA / "europe/aliases.csv").open(encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            if row["CODE"] in found:
                alias = row["ALIAS_CODE"]
                found[alias] = found.get(alias, np.zeros(len(known.all), dtype=bool)) | found[row["CODE"]]
    return found


def region(name: str) -> Region:
    """Stations, warnings, and from when on the warnings at each station are known."""
    if name == "usa":
        return {k: s for k, s in load_stations().items() if s.zones}, saved_warnings(DATA / "weather_usa"), {}
    warnings = Warnings()
    since: dict[str, float] = {}
    # Here, each station is its own area.
    if name == "canada":
        known = places({"CA"})
        codes = [p.code for p in known.all]
        for span in canada((p.read_bytes() for p in sorted((DATA / "canada").glob("*.cap"))), known):
            warnings.add(*span)
    else:
        codes = []
        every = places(set(EUROPE.values()))
        by_code = areas(every)
        of_country = {c: {p.code for p in places({c}).all} for c in EUROPE.values()}
        for file, country in EUROPE.items():
            path = DATA / f"europe/{file}.json"
            feed = path.read_bytes() if path.exists() else b'{"warnings": []}'
            sent = [datetime.fromisoformat(w["alert"]["sent"]).timestamp() for w in json.loads(feed)["warnings"]]
            # Nobody knows whether a country without a warning had none, or did not send them.
            if not sent:
                continue
            codes += sorted(of_country[country])
            since |= dict.fromkeys(of_country[country], max(EUROPE_FROM, min(sent)))
            for span in europe(feed, every, by_code):
                if span.station in of_country[country]:
                    warnings.add(*span)
    return {code: Station(code, (code,)) for code in codes}, warnings, since


def prepared(name: str, first: int, last: int) -> Table:
    """The readings of a region on these days."""
    stations, warnings, since = region(name)
    readings = []
    for path in (DATA / f"weather_world/202612{number:02d}.csv" for number in range(first, last)):
        readings += [r for r in readings_before(path.read_text(encoding="utf-8"), stations) if r.station in stations]
    seen = sorted({r.station for r in readings})
    random.Random(0).shuffle(seen)
    used = set(seen[: LEARN_STATIONS + OTHER_STATIONS] if name == "usa" else seen)
    readings = sorted((r for r in readings if r.station in used), key=lambda r: r.ts)
    t = table(build_state(CONFIG, allow_restore=False), readings, stations, warnings)
    sure = np.array([ts >= since.get(s, 0.0) for s, ts in zip(t.station, t.ts, strict=True)])
    return Table(t.pick(sure), t.ts[sure], t.warned[sure], t.station[sure])


def learning(t: Table, name: str, split: int) -> np.ndarray:
    """Which readings are from stations to learn from: two thirds in the USA, and half of the others."""
    codes = sorted(set(t.station))
    random.Random(split).shuffle(codes)
    return np.isin(t.station, codes[: len(codes) * 2 // 3 if name == "usa" else len(codes) // 2])


def joined(tables: list[Table]) -> Table:
    order = np.argsort(np.concatenate([t.ts for t in tables]), kind="stable")
    rows = [r for t in tables for r in t.rows]
    others = (np.concatenate([getattr(t, k) for t in tables])[order] for k in ("ts", "warned", "station"))
    return Table([rows[i] for i in order], *others)


def evaluate(period: str, splits: int) -> dict[str, Any]:
    first, _, last = PERIODS[period]
    names = ("usa", "canada", "europe") if period == "end" else ("usa", "canada")
    with ProcessPoolExecutor(3) as pool:
        tables = dict(zip(names, pool.map(prepared, names, [first] * 3, [last] * 3), strict=False))
    results = [compare({n: (t, learning(t, n, i)) for n, t in tables.items()}, period) for i in range(splits)]
    return {"splits": splits, **summary(results)}


def compare(regions: dict[str, tuple[Table, np.ndarray]], period: str) -> dict[str, Any]:
    names = tuple(regions)
    learn_until = _day(1) + (PERIODS[period][1] - 1) * DAY_S

    def old(name: str) -> Table:
        t, is_learning = regions[name]
        mask = is_learning & (t.ts < learn_until)
        return Table(t.pick(mask), t.ts[mask], t.warned[mask], t.station[mask])

    state = build_state(CONFIG, allow_restore=False)
    sources = {"usa": old("usa"), "usa_and_canada": joined([old("usa"), old("canada")])}
    if "europe" in names:
        sources["all_three"] = joined([old(n) for n in names])
    models = {name: learn(state, t, np.ones(len(t.rows), dtype=bool)) for name, t in sources.items()}
    result: dict[str, Any] = {
        "learned_from": {
            n: {"readings": len(t.rows), "during_a_warning": int(t.warned.sum())} for n, t in ((n, old(n)) for n in names)
        }
    }
    for name, (t, is_learning) in regions.items():
        mask = ~is_learning & (t.ts >= learn_until)
        tested, truth = t.pick(mask), t.warned[mask]
        both = {source: m.compare(tested, truth) for source, m in models.items()}
        usa = both["usa"]
        result[name] = {
            "stations": len(set(t.station[mask])),
            **{k: usa[k] for k in ("readings", "during_a_warning", "strongest_gusts_first", "anomaly_model")},
            **{f"learned_in_{source}": compared["learned_model"] for source, compared in both.items()},
        }
    return result


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--period", choices=PERIODS, default="end")
    p.add_argument("--splits", type=int, default=5, help="how many random choices of stations to average")
    p.add_argument("--out", type=Path)
    args = p.parse_args()
    text = json.dumps(evaluate(args.period, args.splits), indent=2)
    print(text)
    if args.out:
        args.out.write_text(text + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
