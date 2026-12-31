"""None of these tests uses the network."""

from __future__ import annotations

import asyncio
import gzip
import json
import time
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

import pytest

from src.schemas.use_case import UseCase
from src.streaming import weather_source as weather
from src.streaming.runner import _finalize_scored_event, build_state, save_feedback
from src.streaming.weather_source import Reading, Station, Warnings, WeatherConfig, WeatherSource
from src.utils.config import load_yaml

CASE = UseCase.model_validate(load_yaml("configs/use_cases/weather.yaml")["events"])
STATIONS = {"KORD": Station("Chicago, IL", ("ILZ104", "ILC031")), "VOMM": Station("Chennai Intl, IN", ())}
CALM = Reading("KORD", 1000.0, 20.0, 10.0, 10.0, None, 10.0, 30.0, "")


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def test_units_are_converted() -> None:
    fields = weather.to_fields(CALM, STATIONS["KORD"], learn=True)
    event = CASE.event_model()(**fields).model_dump()  # type: ignore[arg-type]
    assert event["entity_id"] == "Chicago, IL (KORD)" and event["event_id"] == "KORD-1000"
    assert (event["temperature"], event["wind"], event["gusts"]) == (20.0, 18.5, 18.5)
    assert event["humidity"] == pytest.approx(52.5, abs=0.5)
    assert event["pressure"] == pytest.approx(1015.9, abs=0.1)
    assert event["visibility"] == 10.0 and event["weather"] == "nothing special"


@pytest.mark.parametrize(
    ("codes", "kind"),
    [
        ("+TSRA BR", "thunderstorm"), ("-FZRA", "freezing rain"), ("-SN BLSN", "snow"), ("RA BR", "rain"),
        ("BR", "fog"), ("BLDU", "dust or smoke"), ("VCTS", "nothing special"), ("", "nothing special"),
    ],
)  # fmt: skip
def test_weather_codes(codes: str, kind: str) -> None:
    assert weather.kind_of_weather(codes) == kind


def test_impossible_readings_are_left_out() -> None:
    for broken in ({"temperature_c": 99.0}, {"wind_kt": 999.0}, {"pressure_inches": 0.0}, {"temperature_c": float("nan")}):
        assert weather.to_fields(CALM._replace(**broken), STATIONS["KORD"], learn=True) is None


def _live_file(*rows: tuple[str, float, str, str]) -> bytes:
    header = "raw_text,station_id,observation_time,temp_c,dewpoint_c,wind_speed_kt,wind_gust_kt,visibility_statute_mi,altim_in_hg,wx_string"
    lines = [f'"METAR, {s}",{s},{_iso(ts)},{temp},10,{wind},,10+,30.0,RA' for s, ts, temp, wind in rows]
    return gzip.compress("\n".join(["No errors", "5297 results", header, *lines]).encode())


def test_both_sources_give_the_same_reading() -> None:
    [now] = weather.readings_now(_live_file(("KORD", 1_800_000_000, "20", "10")))
    text = "station,valid,tmpf,dwpf,sknt,gust,vsby,alti,wxcodes\nORD,2027-01-15 08:00,68.00,50.00,10.00,,10.00,30.00,RA\n"
    [before] = weather.readings_before(text, STATIONS)
    assert before == now  # Same station and time, so it is not counted twice.
    # Incomplete lines are normal and must not stop the others.
    assert weather.readings_now(_live_file(("KORD", 1.0, "", "10"), ("VOMM", 1.0, "30", "5")))[0].station == "VOMM"
    assert weather.readings_before(text + "ORD,2027-01-15 09:00,,,,,,,\n,,,,,,,,\n", STATIONS) == [before]


def _alert(event: str, start: float, end: float, zone: str = "ILZ104") -> dict[str, Any]:
    return {"properties": {"event": event, "onset": _iso(start), "ends": _iso(end), "geocode": {"UGC": [zone]}}}


def test_only_warnings_that_a_station_can_measure_count() -> None:
    now = time.time()
    w = Warnings()
    w.replace_active(json.dumps({"features": [
        _alert("Blizzard Warning", now - 100, now + 100),
        _alert("Flood Warning", now - 100, now + 100, "TXZ001"),
        _alert("Winter Storm Watch", now - 100, now + 100, "TXZ001"),
    ]}).encode())  # fmt: skip
    assert w.in_effect(["ILZ104"], now) and not w.in_effect(["ILZ104"], now + 200)
    assert not w.in_effect(["TXZ001"], now) and not w.in_effect([], now)
    # It was cancelled: no longer in effect, but it was a minute ago.
    w.replace_active(b'{"features": []}')
    assert not w.in_effect(["ILZ104"], time.time() + 1) and w.in_effect(["ILZ104"], now - 60)


def test_archive_of_warnings() -> None:
    w = Warnings()
    rows = [
        {"ugc": "ILZ104", "significance": s, "phenomena": p, "utc_issue": _iso(a), "utc_expire": _iso(a + 50)}
        for s, p, a in (("W", "HW", 1000), ("A", "HW", 2000), ("W", "FL", 3000))
    ]
    w.add_archive(json.dumps({"data": rows}).encode())
    assert [w.in_effect(["ILZ104"], t) for t in (1020, 1060, 2020, 3020)] == [True, False, False, False]


class _Reports:
    def __init__(self) -> None:
        self.sent: list[dict[str, bool]] = []

    async def __call__(self, labels: dict[str, bool]) -> list[str]:
        self.sent.append(labels)
        return []


async def _take(source: WeatherSource, n: int) -> list[Any]:
    stream = source.stream()
    out = [await asyncio.wait_for(anext(stream), 5) for _ in range(n)]
    await stream.aclose()
    return out


def _source(fetch: Callable[[str], bytes], history_hours: float, reports: _Reports) -> WeatherSource:
    cfg = WeatherConfig(history_hours=history_hours, poll_seconds=0.0)
    return WeatherSource(cfg, CASE.event_model(), reports, fetch, STATIONS)


def test_live_readings_come_once_and_only_the_usa_is_learned_from() -> None:
    now = time.time()
    files = [
        _live_file(("KORD", now - 300, "5", "40"), ("VOMM", now - 200, "30", "5"), ("XXXX", now, "1", "1")),
        _live_file(("KORD", now - 300, "5", "40"), ("VOMM", now - 100, "30", "5")),
    ]

    def fetch(url: str) -> bytes:
        if url == weather.WARNINGS_NOW:
            return json.dumps({"features": [_alert("High Wind Warning", now - 900, now + 900)]}).encode()
        return files.pop(0) if len(files) > 1 else files[0]

    reports = _Reports()
    events = asyncio.run(_take(_source(fetch, 0, reports), 3))
    assert [e.event_id.split("-")[0] for e in events] == ["KORD", "VOMM", "VOMM"]
    assert [e.learn for e in events] == [True, False, False]
    assert reports.sent == [{events[0].event_id: True}]


def test_nothing_is_learned_without_news_about_warnings() -> None:
    def fetch(url: str) -> bytes:
        if url == weather.WARNINGS_NOW:
            raise TimeoutError
        return _live_file(("KORD", time.time() - 60, "5", "40"))

    [event] = asyncio.run(_take(_source(fetch, 0, _Reports()), 1))
    assert event.learn is False


def test_it_starts_in_the_past_and_goes_on_live_if_that_fails() -> None:
    now = time.time()
    minute = datetime.fromtimestamp(now - 7200, UTC).strftime("%Y-%m-%d %H:%M")
    archive = f"station,valid,tmpf,dwpf,sknt,gust,vsby,alti,wxcodes\nORD,{minute},68,50,10,,10,30,\n".encode()

    def run(history: bytes | Exception) -> list[str]:
        def fetch(url: str) -> bytes:
            if "asos.py" in url:
                if isinstance(history, Exception):
                    raise history
                return history
            if "vtec" in url:
                return b'{"data": []}'
            return b'{"features": []}' if url == weather.WARNINGS_NOW else _live_file(("VOMM", now, "30", "5"))

        n = 1 if isinstance(history, Exception) else 2
        return [e.event_id[:4] for e in asyncio.run(_take(_source(fetch, 4, _Reports()), n))]

    assert run(archive) == ["KORD", "VOMM"]
    assert run(ConnectionResetError()) == ["VOMM"]


def test_the_list_of_stations_is_complete() -> None:
    stations = weather.load_stations()
    assert len(stations) > 5000 and "Chicago" in stations["KORD"].name and stations["VOMM"].name == "Chennai Intl, IN"
    assert stations["KORD"].zones and not stations["VOMM"].zones
    assert sum(bool(s.zones) for s in stations.values()) > 1500
    assert all(len(f"{s.name} ({code})") <= 256 for code, s in stations.items())


def test_events_nobody_can_judge_are_not_remembered() -> None:
    state = build_state("configs/live_weather.yaml", allow_restore=False)
    state.feedback.cfg = type(state.feedback.cfg)(path=None)
    model = CASE.event_model()
    for i, learn in enumerate((True, False)):
        fields = weather.to_fields(CALM._replace(ts=1000.0 + i), STATIONS["KORD"], learn=learn)
        e = model(**fields)  # type: ignore[arg-type]
        row = state.featurizer.with_context(state.featurizer.ingest_and_featurize(e), e)
        _finalize_scored_event(state, e, row, 1.0, 9.0, ingest_wall_ts=time.time())
    found, unknown = asyncio.run(save_feedback(state, {"KORD-1000": True, "KORD-1001": True}, actor="stream"))
    assert [f["event_id"] for f in found] == ["KORD-1000"] and unknown == ["KORD-1001"]
    # The alert shows that there was an official warning.
    assert {a.event_id: a.confirmed for a in state.alerts.list()} == {"KORD-1000": True, "KORD-1001": None}


def test_the_hour_is_not_a_reason_for_danger() -> None:
    state = build_state("configs/live_weather.yaml", allow_restore=False)
    assert state.use_case.use_hour is False
    assert not {"count", "rate_per_min", "time_since_last"} & set(state.featurizer.enabled_features)


def test_a_long_history_does_not_lose_reports(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(weather, "REPORT_EVERY", 10)
    start = datetime(2026, 12, 30, tzinfo=UTC).timestamp()
    lines = [f"ORD,{datetime.fromtimestamp(start + 60 * i, UTC):%Y-%m-%d %H:%M},68,50,40,,10,30," for i in range(300)]
    warning = {"ugc": "ILZ104", "significance": "W", "phenomena": "HW", "utc_issue": _iso(start), "utc_expire": _iso(start + 10**6)}

    def fetch(url: str) -> bytes:
        if "asos.py" in url:
            return "\n".join(["station,valid,tmpf,dwpf,sknt,gust,vsby,alti,wxcodes", *lines]).encode()
        return json.dumps({"data": [warning]} if "vtec" in url else {"features": []}).encode()

    scored: list[str] = []
    saved: set[str] = set()

    async def report(labels: dict[str, bool]) -> list[str]:
        # The service scores more slowly than the history is read: the last 15 events always wait.
        known = set(scored[:-15])
        saved.update(known & set(labels))
        return [i for i in labels if i not in known]

    async def run() -> None:
        stream = WeatherSource(WeatherConfig(), CASE.event_model(), report, fetch, STATIONS).stream()
        for _ in range(300):
            scored.append((await anext(stream)).event_id)
        await stream.aclose()

    asyncio.run(run())
    assert len(saved) >= 270  # All but those that were still waiting at the end.


def test_a_restart_does_not_count_the_last_day_twice() -> None:
    cfg = build_state("configs/live_weather.yaml", allow_restore=False).config["streaming"]
    # 207,000 readings arrived on 31 December 2026. All of them come again after a restart.
    per_day = 207_000 * cfg["weather"]["history_hours"] / 24
    assert cfg["idempotency"]["dedupe_cache_size"] > 1.5 * per_day


def test_new_readings_do_not_come_all_at_once(monkeypatch: pytest.MonkeyPatch) -> None:
    now, slept = time.time(), []

    async def sleep(seconds: float) -> None:
        slept.append(seconds)

    monkeypatch.setattr(weather.asyncio, "sleep", sleep)

    def fetch(url: str) -> bytes:
        rows = [("KORD", now - 60, "5", "10"), ("VOMM", now - 50, "30", "5")]
        return b'{"features": []}' if url == weather.WARNINGS_NOW else _live_file(*rows)

    async def run() -> None:
        cfg = WeatherConfig(history_hours=0, poll_seconds=60)
        stream = WeatherSource(cfg, CASE.event_model(), _Reports(), fetch, STATIONS).stream()
        await anext(stream)
        await anext(stream)
        assert slept == [24.0]  # Two readings within 48 of 60 seconds.
        await stream.aclose()

    asyncio.run(run())


@pytest.mark.parametrize("live", ["weather", "wikipedia"])
def test_live_streams_count_unreported_alerts_as_wrong(live: str) -> None:
    state = build_state(f"configs/live_{live}.yaml", allow_restore=False)
    assert state.feedback.cfg.problems_report_themselves is True
    assert build_state("configs/demo.yaml", allow_restore=False).feedback.cfg.problems_report_themselves is False
