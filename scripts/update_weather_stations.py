"""Make src/streaming/weather_stations.json: names of weather stations and their warning areas.

    python scripts/update_weather_stations.py     # rarely needed, takes a few minutes

Names come from aviationweather.gov. The areas used by official warnings in the USA come from the archive of
Iowa State University.
"""

from __future__ import annotations

import argparse
import gzip
import json
import time
from pathlib import Path

from scripts.evaluate_weather import STATES
from src.streaming.weather_source import ARCHIVE, STATIONS_FILE, WeatherConfig, WeatherSource

NAMES = "https://aviationweather.gov/data/cache/stations.cache.json.gz"


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--downloads", type=Path, default=Path("data/external/weather/stations"))
    folder = p.parse_args().downloads
    fetch = WeatherSource(WeatherConfig(), None, None, stations={})._download  # type: ignore[arg-type]
    folder.mkdir(parents=True, exist_ok=True)
    urls = {f"{s}.json": f"{ARCHIVE}/geojson/network.py?network={s}_ASOS" for s in STATES}
    for name, url in {"names.json.gz": NAMES, **urls}.items():
        if not (folder / name).exists():
            (folder / name).write_bytes(fetch(url))
            time.sleep(1)

    zones: dict[str, list[str]] = {}
    for state in STATES:
        for feature in json.loads((folder / f"{state}.json").read_bytes())["features"]:
            x = feature["properties"]
            code = x["sid"] if len(x["sid"]) == 4 else f"K{x['sid']}"
            if x["online"]:
                zones[code] = [z for z in (x["ugc_zone"], x["ugc_county"]) if z]
    stations = {}
    for x in json.loads(gzip.decompress((folder / "names.json.gz").read_bytes())):
        code = x.get("icaoId")
        if code and "METAR" in x.get("siteType", []):
            region = x.get("state") if x.get("country") == "US" else x.get("country")
            name = ", ".join(part for part in ((x.get("site") or code).replace("/", " ").strip(), region) if part)
            stations[code] = [name, *zones.get(code, [])]
    lines = [f"{json.dumps(k)}: {json.dumps(v, ensure_ascii=False)}" for k, v in sorted(stations.items())]
    STATIONS_FILE.write_text("{\n" + ",\n".join(lines) + "\n}\n", encoding="utf-8")
    print(f"{len(stations)} stations, {sum(len(v) > 1 for v in stations.values())} with official warnings")


if __name__ == "__main__":
    main()
