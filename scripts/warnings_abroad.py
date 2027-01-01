"""Official warnings of Canada and Europe, as times during which a station was under a warning.

- Canada: Environment and Climate Change Canada, one CAP file for each message (dd.weather.gc.ca, kept for 30 days)
- Europe: EUMETNET - MeteoAlarm, one file for each country (feeds.meteoalarm.org, CC BY 4.0)

As in the USA, only weather counts that a station can measure: no floods, no rain, and nothing for coasts.
Warnings are used to learn and to test. They are not shown or passed on: for that, MeteoAlarm has its own rules.
"""

from __future__ import annotations

import json
import re
import xml.etree.ElementTree as ElementTree
from collections.abc import Iterable, Iterator
from datetime import datetime
from typing import Any, NamedTuple

import numpy as np

Ring = list[tuple[float, float]]  # lat, lon


class Place(NamedTuple):
    code: str
    lat: float
    lon: float
    height_m: float


class Span(NamedTuple):
    station: str
    start: float
    end: float


CAP = "{urn:oasis:names:tc:emergency:cap:1.2}"
CANADA = re.compile(
    r"\b(wind|snowfall|winter storm|winter weather|blizzard|blowing snow|snow squall|freezing (rain|drizzle|spray)|flash freeze"
    r"|fog|cold|arctic outflow|heat|thunderstorm|tornado|hurricane|tropical storm|dust storm)\b"
)
CANADA_NOT = re.compile(r"\b(freezing spray|watch|statement)\b")
# The types of MeteoAlarm: wind, snow and ice, thunderstorm, fog, heat, cold. Yellow is an advisory.
EUROPE_TYPES = {"1", "2", "3", "4", "5", "6"}
EUROPE_LEVELS = {"2", "3", "4"}
FOOT_M = 0.3048


def _unix(text: str) -> float:
    return datetime.fromisoformat(text).timestamp()


class Places:
    """Finds the stations in an area."""

    def __init__(self, places: Iterable[Place]) -> None:
        self.all = list(places)
        self._lat = np.array([p.lat for p in self.all])
        self._lon = np.array([p.lon for p in self.all])
        self._height = np.array([p.height_m for p in self.all])

    def inside(self, ring: Ring) -> np.ndarray:
        """Which stations are inside: a line to the east crosses the border an odd number of times."""
        border = np.array(ring)
        result = np.zeros(len(self.all), dtype=bool)
        near = np.flatnonzero(
            (self._lat >= border[:, 0].min()) & (self._lat <= border[:, 0].max())
            & (self._lon >= border[:, 1].min()) & (self._lon <= border[:, 1].max())
        )  # fmt: skip
        if len(near) == 0:
            return result
        lat, lon = self._lat[near, None], self._lon[near, None]
        (y1, x1), (y2, x2) = border.T, np.roll(border, -1, axis=0).T
        between = (y1 > lat) != (y2 > lat)
        with np.errstate(divide="ignore", invalid="ignore"):
            crossing = x1 + (lat - y1) / (y2 - y1) * (x2 - x1)
        result[near] = (between & (lon < crossing)).sum(axis=1) % 2 == 1
        return result

    def codes(self, mask: np.ndarray, above_m: float = 0.0) -> list[str]:
        return [self.all[i].code for i in np.flatnonzero(mask & (self._height >= above_m))]


def _ring(text: str) -> Ring:
    return [(float(a), float(b)) for a, b in (point.split(",") for point in text.split())]


def canada(messages: Iterable[bytes], places: Places) -> list[Span]:
    """Each message replaces the earlier ones of the same kind for the same place."""
    parsed = sorted((ElementTree.fromstring(m) for m in messages), key=lambda r: _unix(r.findtext(f"{CAP}sent") or ""))  # noqa: S314 - from the official server, and Python refuses external entities
    spans: list[Span] = []
    current: dict[tuple[str, str], Span] = {}
    for root in parsed:
        sent = _unix(root.findtext(f"{CAP}sent") or "")
        for info in root.iter(f"{CAP}info"):
            if info.findtext(f"{CAP}language") != "en-CA":
                continue
            facts = {
                (p.findtext(f"{CAP}valueName") or "").split(":")[-1]: p.findtext(f"{CAP}value") or ""
                for p in info.iter(f"{CAP}parameter")
            }
            kind = facts.get("Alert_Name", "").split(" - ")[-1]
            if facts.get("Alert_Type") not in ("warning", "advisory") or not CANADA.search(kind) or CANADA_NOT.search(kind):
                continue
            inside = np.zeros(len(places.all), dtype=bool)
            for polygon in info.iter(f"{CAP}polygon"):
                inside |= places.inside(_ring(polygon.text or ""))
            start = _unix(info.findtext(f"{CAP}onset") or info.findtext(f"{CAP}effective") or "")
            end = _unix(facts.get("Event_End_Time") or info.findtext(f"{CAP}expires") or "")
            for code in places.codes(inside):
                before = current.pop((code, kind), None)
                if before and before.start < min(before.end, sent):
                    spans.append(before._replace(end=min(before.end, sent)))
                if facts.get("Alert_Location_Status") == "active" and end > start:
                    current[(code, kind)] = Span(code, start, end)
    return spans + list(current.values())


def europe(feed: bytes, places: Places, areas: dict[str, np.ndarray]) -> Iterator[Span]:
    """`areas`: which stations are in the area of a code."""
    for warning in json.loads(feed)["warnings"]:
        infos: list[dict[str, Any]] = warning["alert"]["info"]
        # The same again in every language.
        for info in [i for i in infos if i.get("language") == infos[0].get("language")]:
            facts = {p["valueName"]: p["value"] for p in info.get("parameter", [])}
            kind = facts.get("awareness_type", "").split(";")[0]
            level = facts.get("awareness_level", "").split(";")[0]
            if kind not in EUROPE_TYPES or level not in EUROPE_LEVELS:
                continue
            start, end = _unix(info.get("onset") or info.get("effective") or warning["alert"]["sent"]), _unix(info["expires"])
            for area in info["area"]:
                inside = np.zeros(len(places.all), dtype=bool)
                for polygon in area.get("polygon") or []:
                    inside |= places.inside(_ring(polygon) if isinstance(polygon, str) else [tuple(p) for p in polygon])
                for code in area.get("geocode") or []:
                    if code["value"] in areas:
                        inside |= areas[code["value"]]
                for station in places.codes(inside, float(area.get("altitude") or 0.0) * FOOT_M):
                    if end > start:
                        yield Span(station, start, end)
