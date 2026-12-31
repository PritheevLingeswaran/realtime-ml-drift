"""Weather readings from stations all over the world, and official warnings for the USA.

Everything is public and needs no account:
- live readings: aviationweather.gov, one file with the newest reading of every station
- live warnings: api.weather.gov, the National Weather Service of the USA
- the hours before the start: the archive of Iowa State University (mesonet.agron.iastate.edu)

A reading counts as a problem while an official warning is in effect where the station is. Outside of
the USA nobody tells this service about warnings. Readings from there are watched, but not learned
from: a storm without a warning would teach the model that storms are harmless.

This is a demonstration. For your safety, follow the official warnings and not this program.
"""

from __future__ import annotations

import asyncio
import csv
import gzip
import io
import json
import math
import time
import urllib.parse
import urllib.request
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, NamedTuple

import structlog

from src.schemas.event_schema import BaseEvent
from src.streaming.sources import EventSource

READINGS_NOW = "https://aviationweather.gov/data/cache/metars.cache.csv.gz"
WARNINGS_NOW = "https://api.weather.gov/alerts/active?status=actual&message_type=alert,update"
ARCHIVE = "https://mesonet.agron.iastate.edu"
STATIONS_FILE = Path(__file__).with_name("weather_stations.json")

# The fields that configs/use_cases/weather.yaml has to describe.
NUMBERS = {"temperature", "humidity", "wind", "gusts", "visibility", "pressure"}
CATEGORIES = {"weather"}
IDS: set[str] = set()

# Official warnings, and advisories, which are one step below. Only those about weather that a station can
# measure: no floods, and nothing for ships. The codes are those of the archive (W: warning, Y: advisory).
WARNINGS = {
    "Tornado Warning": "TO.W",
    "Severe Thunderstorm Warning": "SV.W",
    "Extreme Wind Warning": "EW.W",
    "High Wind Warning": "HW.W",
    "Wind Advisory": "WI.Y",
    "Dust Storm Warning": "DS.W",
    "Blowing Dust Advisory": "DU.Y",
    "Blizzard Warning": "BZ.W",
    "Winter Storm Warning": "WS.W",
    "Winter Weather Advisory": "WW.Y",
    "Ice Storm Warning": "IS.W",
    "Snow Squall Warning": "SQ.W",
    "Lake Effect Snow Warning": "LE.W",
    "Dense Fog Advisory": "FG.Y",
    "Freezing Fog Advisory": "ZF.Y",
    "Dense Smoke Advisory": "SM.Y",
    "Extreme Cold Warning": "EC.W",
    "Cold Weather Advisory": "CW.Y",
    "Extreme Heat Warning": "XH.W",
    "Heat Advisory": "HT.Y",
    "Hurricane Warning": "HU.W",
    "Tropical Storm Warning": "TR.W",
}
WARNING_CODES = set(WARNINGS.values())

KNOT_KMH = 1.852
MILE_KM = 1.609344
INCH_HPA = 33.8639
# Many countries only report "10 km or more", which one source writes as 6 miles and the other as 6.21. So
# everything from 6 miles on counts as 10 km.
FAR_KM = 10.0
FAR_MILES = 6.0
WARNINGS_EVERY_S = 180.0
# Without news about warnings for this long, nothing is learned from new readings.
WARNINGS_TOO_OLD_S = 1800.0
ARCHIVE_STEP = timedelta(hours=2)
FETCH_TIMEOUT_S = 90.0
# Without history it takes hours until there is enough to compare with, so it is worth more than one try.
HISTORY_RETRIES_S = (5.0, 20.0, 60.0)
# A station whose clock is further ahead than this is wrong.
MAX_AHEAD_S = 300.0
# While catching up, reports are sent after this many readings. A report about a reading that still waits
# to be scored is tried again.
REPORT_EVERY = 10_000
REPORT_TRIES = 5
# New readings are passed on evenly over this part of the time until the next download. All at once, the
# dashboard would show one burst per minute.
SPREAD = 0.8

Report = Callable[[dict[str, bool]], Awaitable[list[str]]]


@dataclass(frozen=True)
class WeatherConfig:
    history_hours: float = 24.0
    poll_seconds: float = 60.0
    user_agent: str = "python-event-stream-client/1.0"


class Station(NamedTuple):
    name: str
    zones: tuple[str, ...]  # Areas of official warnings. Empty outside of the USA.


class Reading(NamedTuple):
    station: str
    ts: float
    temperature_c: float
    dew_point_c: float
    wind_kt: float
    gust_kt: float | None
    visibility_miles: float | None
    pressure_inches: float
    weather: str


def load_stations(path: Path = STATIONS_FILE) -> dict[str, Station]:
    raw = json.loads(path.read_text(encoding="utf-8"))
    return {code: Station(name, tuple(zones)) for code, (name, *zones) in raw.items()}


def kind_of_weather(codes: str) -> str:
    """The most dangerous part of a code such as "+TSRA BR"."""
    for kind, signs in (
        ("thunderstorm", ("TS", "FC", "SQ")),
        ("freezing rain", ("FZRA", "FZDZ", "PL")),
        ("snow", ("SN", "SG", "GS", "GR", "IC")),
        ("rain", ("RA", "DZ", "UP")),
        ("dust or smoke", ("DU", "SA", "DS", "SS", "FU", "VA")),
        ("fog", ("FG", "BR", "HZ")),
    ):
        # "VC" means nearby and not at the station.
        here = [part for part in codes.split() if not part.lstrip("+-").startswith("VC")]
        if any(sign in part for part in here for sign in signs):
            return kind
    return "nothing special"


def to_fields(r: Reading, station: Station, learn: bool) -> dict[str, Any] | None:
    """A reading as the fields of the use case. None if it cannot be right."""
    degrees_are_possible = all(-100 <= t <= 60 for t in (r.temperature_c, r.dew_point_c))
    if not (degrees_are_possible and 0 <= r.wind_kt <= 200 and 25 <= r.pressure_inches <= 33):
        return None
    # Magnus formula: how much water the air holds, compared with how much it could hold.
    steam = [math.exp(17.625 * t / (243.04 + t)) for t in (r.dew_point_c, r.temperature_c)]
    gust = max(r.wind_kt, r.gust_kt or 0.0)
    clear = r.visibility_miles is None or not r.visibility_miles < FAR_MILES
    visibility = FAR_KM if clear else max(0.0, r.visibility_miles * MILE_KM)
    return {
        "event_id": f"{r.station}-{int(r.ts)}",
        "ts": r.ts,
        "entity_id": f"{station.name} ({r.station})",
        "learn": learn,
        "temperature": round(r.temperature_c, 1),
        "humidity": round(min(100.0, 100.0 * steam[0] / steam[1]), 1),
        "wind": round(r.wind_kt * KNOT_KMH, 1),
        "gusts": round(min(200.0, gust) * KNOT_KMH, 1),
        "visibility": round(visibility, 2),
        "pressure": round(r.pressure_inches * INCH_HPA, 1),
        "weather": kind_of_weather(r.weather),
    }


def _unix(text: str) -> float:
    moment = datetime.fromisoformat(text)
    return (moment if moment.tzinfo else moment.replace(tzinfo=UTC)).timestamp()


def _miles(text: str) -> float | None:
    return float(text.rstrip("+")) if text else None


def readings_now(content: bytes) -> list[Reading]:
    lines = gzip.decompress(content).decode("utf-8", errors="replace").splitlines()
    header = next((i for i, line in enumerate(lines) if line.startswith("raw_text,")), None)
    if header is None:
        # Not StopIteration: from another thread, it would never arrive, and the stream would wait forever.
        raise ValueError("this is not a file with weather readings")
    out = []
    for r in csv.DictReader(lines[header:]):
        try:
            out.append(
                Reading(
                    r["station_id"], _unix(r["observation_time"]), float(r["temp_c"]), float(r["dewpoint_c"]),
                    float(r["wind_speed_kt"]), float(r["wind_gust_kt"]) if r["wind_gust_kt"] else None,
                    _miles(r["visibility_statute_mi"]), float(r["altim_in_hg"]), r["wx_string"] or "",
                )
            )  # fmt: skip
        except (ValueError, TypeError, AttributeError):
            continue  # Broken instruments send incomplete readings all the time.
    return out


def readings_before(content: str, stations: dict[str, Station]) -> list[Reading]:
    """Readings from the archive, which uses Fahrenheit and shorter names for stations in the USA."""
    out = []
    for r in csv.DictReader(io.StringIO(content)):
        code = r["station"] or ""
        code = code if code in stations else f"K{code}"
        try:
            celsius = [(float(r[k]) - 32.0) / 1.8 for k in ("tmpf", "dwpf")]
            out.append(
                Reading(
                    code, _unix(r["valid"]), celsius[0], celsius[1], float(r["sknt"]),
                    float(r["gust"]) if r["gust"] else None, _miles(r["vsby"]), float(r["alti"]), r["wxcodes"] or "",
                )
            )  # fmt: skip
        except (ValueError, TypeError, AttributeError):
            continue
    return sorted(out, key=lambda x: x.ts)


class Warnings:
    """Where and when official warnings were or are in effect."""

    def __init__(self) -> None:
        self._by_zone: dict[str, set[tuple[float, float]]] = {}

    def add(self, zone: str, start: float, end: float) -> None:
        self._by_zone.setdefault(zone, set()).add((start, end))

    def in_effect(self, zones: Iterable[str], ts: float) -> bool:
        return any(a <= ts <= b for zone in zones for a, b in self._by_zone.get(zone, ()))

    def add_archive(self, content: bytes) -> None:
        for w in json.loads(content)["data"]:
            if f"{w['phenomena']}.{w['significance']}" in WARNING_CODES:
                self.add(w["ugc"], _unix(w["utc_issue"]), _unix(w["utc_expire"]))

    def add_storms(self, content: bytes) -> None:
        """Warnings of storms, which often last less than an hour."""
        for w in json.loads(content)["data"]:
            if f"{w['phenomena']}.{w['significance']}" in WARNING_CODES:
                for zone in w["ugclist"].split(","):
                    self.add(zone.strip(), _unix(w["utc_issue"]), _unix(w["utc_expire"]))

    def replace_active(self, content: bytes) -> None:
        """Warnings can be cancelled or changed, so the current ones replace those from before."""
        now = time.time()
        # Read everything first. If the file is broken, the warnings from before must stay as they are.
        current = [
            (zone, _unix(p.get("onset") or p.get("effective") or p["sent"]), _unix(p.get("ends") or p["expires"]))
            for p in (alert["properties"] for alert in json.loads(content)["features"])
            if p.get("event") in WARNINGS and (p.get("ends") or p.get("expires"))
            for zone in (p.get("geocode") or {}).get("UGC") or []
        ]
        for zone, spans in list(self._by_zone.items()):
            # Those that have ended stay for a day, for readings that arrive late.
            self._by_zone[zone] = {(a, min(b, now)) for a, b in spans if a <= now and b > now - 86400}
        for warning in current:
            self.add(*warning)


class WeatherSource(EventSource):
    def __init__(
        self,
        cfg: WeatherConfig,
        event_model: type[BaseEvent],
        report: Report,
        fetch: Callable[[str], bytes] | None = None,
        stations: dict[str, Station] | None = None,
    ) -> None:
        self.cfg = cfg
        self._event_model = event_model
        self._report = report
        self._fetch = fetch or self._download
        self._stations = load_stations() if stations is None else stations
        self._warnings = Warnings()
        self._warnings_at = -math.inf
        self._newest: dict[str, float] = {}  # station: time of its last reading
        self._waiting: dict[str, int] = {}  # event id: tries left
        self._logger = structlog.get_logger()

    def _download(self, url: str) -> bytes:
        request = urllib.request.Request(url, headers={"User-Agent": self.cfg.user_agent})  # noqa: S310
        with urllib.request.urlopen(request, timeout=FETCH_TIMEOUT_S) as response:  # noqa: S310
            return response.read()

    def _history(self) -> list[Reading]:
        form = "%Y-%m-%dT%H:%M:%SZ"
        now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
        moment = start = now - timedelta(hours=self.cfg.history_hours)
        while moment <= now:
            self._warnings.add_archive(
                self._fetch(f"{ARCHIVE}/api/1/vtec/county_zone.json?valid={moment.strftime(form)}")
            )
            moment += ARCHIVE_STEP
        # Looking every two hours misses most warnings of thunderstorms and tornadoes.
        end = now + timedelta(hours=1)
        during = f"begints={start.strftime(form)}&endts={end.strftime(form)}"
        self._warnings.add_storms(self._fetch(f"{ARCHIVE}/api/1/vtec/sbw_interval.json?{during}"))
        self._warnings_at = time.monotonic()
        # And those since the last full hour.
        self._update_warnings()
        columns = ("tmpf", "dwpf", "sknt", "gust", "vsby", "alti", "wxcodes")
        query = urllib.parse.urlencode(
            [("hours", max(1, round(self.cfg.history_hours))), *(("data", c) for c in columns)]
            + [("tz", "Etc/UTC"), ("format", "onlycomma"), ("missing", "empty"), ("trace", "empty")]
            + [("report_type", "3"), ("report_type", "4")]
        )
        content = self._fetch(f"{ARCHIVE}/cgi-bin/request/asos.py?{query}").decode("utf-8", errors="replace")
        return readings_before(content, self._stations)

    def _update_warnings(self) -> None:
        try:
            self._warnings.replace_active(self._fetch(WARNINGS_NOW))
            self._warnings_at = time.monotonic()
        except Exception as ex:  # noqa: BLE001 - those from before are still known for a while.
            self._logger.warning("weather_warnings_not_available", error=repr(ex))

    def _now(self) -> list[Reading]:
        if time.monotonic() - self._warnings_at >= WARNINGS_EVERY_S:
            self._update_warnings()
        return sorted(readings_now(self._fetch(READINGS_NOW)), key=lambda r: r.ts)

    def events(self, readings: list[Reading]) -> list[tuple[BaseEvent, bool]]:
        """New readings as events, and whether each happened during an official warning."""
        out = []
        warnings_known = time.monotonic() - self._warnings_at < WARNINGS_TOO_OLD_S
        latest = time.time() + MAX_AHEAD_S
        for r in readings:
            station = self._stations.get(r.station)
            if station is None or not self._newest.get(r.station, 0.0) < r.ts <= latest:
                continue
            fields = to_fields(r, station, learn=bool(station.zones) and warnings_known)
            if fields is None:
                continue
            try:
                event = self._event_model(**fields)
            except ValueError as ex:  # One strange reading must not stop all others.
                self._logger.warning("weather_reading_not_understood", error=repr(ex))
                continue
            self._newest[r.station] = r.ts
            warned = fields["learn"] and self._warnings.in_effect(station.zones, r.ts)
            out.append((event, warned))
        return out

    async def _send_reports(self) -> None:
        if self._waiting:
            unknown = set(await self._report(dict.fromkeys(self._waiting, True)))
            # Still waiting to be scored, or never scored because the service was warming up.
            self._waiting = {i: n - 1 for i, n in self._waiting.items() if i in unknown and n > 1}

    async def stream(self) -> AsyncIterator[BaseEvent]:
        fetch = self._history if self.cfg.history_hours > 0 else self._now
        retries = list(HISTORY_RETRIES_S)
        while True:
            started = time.monotonic()
            live = fetch == self._now
            events: list[tuple[BaseEvent, bool]] = []
            try:
                # In another thread, because a whole day of readings would stop the API for seconds.
                events = await asyncio.to_thread(lambda: self.events(fetch()))  # noqa: B023
            except Exception as ex:  # noqa: BLE001 - whatever was sent, the next file may be fine.
                self._logger.warning("weather_not_available", error=repr(ex), history=not live)
                if not live and retries:
                    await asyncio.sleep(retries.pop(0))
                    continue
            pause = SPREAD * self.cfg.poll_seconds / len(events) if live and events else 0.0
            for n, (event, warned) in enumerate(events, 1):
                yield event
                if pause:
                    await asyncio.sleep(pause)
                # Only now: after a few tries, a report about an event nobody has seen is given up.
                if warned:
                    self._waiting[event.event_id] = REPORT_TRIES
                if n % REPORT_EVERY == 0:
                    await self._send_reports()
            await self._send_reports()
            if live:
                await asyncio.sleep(max(0.0, self.cfg.poll_seconds - (time.monotonic() - started)))
            fetch = self._now
