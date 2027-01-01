"""Official warnings of Canada and Europe, which are only used to test the weather model."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import numpy as np

from scripts.warnings_abroad import Place, Places, canada, europe

PLACES = Places([Place("IN", 50.5, 10.5, 100.0), Place("HIGH", 50.6, 10.4, 1500.0), Place("OUT", 52.0, 10.5, 100.0)])
SQUARE = "50,10 50,11 51,11 51,10 50,10"


def _at(hour: int) -> str:
    return f"2026-12-28T{hour:02d}:00:00+00:00"


def _unix(hour: int) -> float:
    return datetime(2026, 12, 28, hour, tzinfo=UTC).timestamp()


def _message(sent: int, name: str, status: str = "active", kind: str = "warning", until: int = 20) -> bytes:
    facts = {"Alert_Type": kind, "Alert_Name": name, "Alert_Location_Status": status, "Event_End_Time": _at(until)}
    parameters = "".join(f"<parameter><valueName>layer:1.0:{k}</valueName><value>{v}</value></parameter>" for k, v in facts.items())
    infos = "".join(
        f"<info><language>{language}</language><onset>{_at(max(sent, 6))}</onset><expires>{_at(23)}</expires>{parameters}"
        f"<area><polygon>{SQUARE}</polygon></area></info>"
        for language in ("en-CA", "fr-CA")
    )
    return f'<alert xmlns="urn:oasis:names:tc:emergency:cap:1.2"><sent>{_at(sent)}</sent>{infos}</alert>'.encode()


def test_finds_the_stations_inside_an_area() -> None:
    l_shape = [(50.0, 10.0), (50.0, 12.0), (50.55, 12.0), (50.55, 10.45), (53.0, 10.45), (53.0, 10.0)]
    assert PLACES.codes(PLACES.inside(l_shape)) == ["IN", "HIGH"]
    assert PLACES.codes(PLACES.inside(l_shape), above_m=1000) == ["HIGH"]


def test_a_canadian_message_replaces_the_one_before() -> None:
    messages = [_message(12, "yellow warning - wind", status="ended"), _message(4, "yellow warning - wind"), _message(9, "yellow warning - wind")]
    spans = [(s.start, s.end) for s in canada(messages, PLACES) if s.station == "IN"]
    assert spans == [(_unix(6), _unix(9)), (_unix(9), _unix(12))]


def test_only_canadian_weather_that_a_station_can_measure() -> None:
    for name, kind, found in (
        ("orange warning - blizzard", "warning", 2), ("yellow advisory - fog", "advisory", 2),
        ("yellow warning - rainfall", "warning", 0), ("yellow watch - winter storm", "watch", 0), ("freezing spray warning", "warning", 0),
    ):  # fmt: skip
        assert len(canada([_message(4, name, kind=kind)], PLACES)) == found, name


def _european(level: str, kind: str, **area: Any) -> bytes:
    facts = [{"valueName": "awareness_level", "value": level}, {"valueName": "awareness_type", "value": kind}]
    info = {"onset": _at(6), "expires": _at(18), "parameter": facts, "area": [{"areaDesc": "x", **area}]}
    alert = {"sent": _at(4), "info": [{**info, "language": "de-DE"}, {**info, "language": "en"}]}
    return json.dumps({"warnings": [{"alert": alert}]}).encode()


def test_european_warnings_by_code_and_by_outline() -> None:
    areas = {"DE001": np.array([True, True, False])}
    by_code = {"geocode": [{"valueName": "EMMA_ID", "value": "DE001"}]}
    both = [("IN", _unix(6), _unix(18)), ("HIGH", _unix(6), _unix(18))]
    assert list(europe(_european("2; yellow; Moderate", "1; Wind", **by_code), PLACES, areas)) == both
    assert list(europe(_european("3; orange; Severe", "4; Fog", polygon=[SQUARE]), PLACES, areas)) == both
    # Above 1,000 m only, which is given in feet.
    assert [s.station for s in europe(_european("2; yellow", "1; Wind", altitude=3281, **by_code), PLACES, areas)] == ["HIGH"]
    assert not list(europe(_european("1; green; Minor", "1; Wind", **by_code), PLACES, areas))
    assert not list(europe(_european("3; orange; Severe", "10; Rain", **by_code), PLACES, areas))
