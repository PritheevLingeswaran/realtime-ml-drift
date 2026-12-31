"""The public page scores live weather in the browser. It has to give the same answers as the service."""

from __future__ import annotations

import asyncio
import gzip
import json
import random
import re
import shutil
import subprocess
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from scripts.publish_live import config_in, pack, run
from src.api.app import create_app
from src.streaming.runner import process_events_batch
from src.streaming.weather_source import (
    Reading,
    Station,
    load_stations,
    readings_before,
    readings_now,
    to_fields,
)

ROOT = Path(__file__).resolve().parents[1]
STATIONS = load_stations()
IN_THE_USA = [code for code, s in STATIONS.items() if s.zones and code.startswith("K")][:130]
CODES = [*IN_THE_USA, *[code for code, s in STATIONS.items() if not s.zones][:20]]
HOURS = 22  # Less than a day, because the page does not forget readings that are older than that.


def _reading(rng: random.Random, code: str, ts: float, storm: bool) -> Reading:
    wind = rng.uniform(25, 45) if storm else rng.expovariate(0.15)
    return Reading(
        code, ts, round(rng.gauss(-3 if storm else 8, 6), 1), round(rng.gauss(-6 if storm else 2, 3), 1), round(min(wind, 90)),
        round(min(wind, 90) * 1.4) if storm else None, rng.choice([0.25, 1.5, 3.0]) if storm else rng.choice([6.0, 10.0, None]),
        round(rng.gauss(29.4 if storm else 30.0, 0.1), 2), rng.choice(["-SN", "+SN BLSN"]) if storm else rng.choice(["", "", "RA", "BR"]),
    )  # fmt: skip


def _archive(readings: list[Reading]) -> str:
    def cell(value: float | None) -> str:
        return "" if value is None else f"{value:.2f}"

    lines = ["station,valid,tmpf,dwpf,sknt,gust,vsby,alti,wxcodes"]
    for r in readings:
        code = r.station[1:] if r.station.startswith("K") else r.station
        when = datetime.fromtimestamp(r.ts, UTC).strftime("%Y-%m-%d %H:%M")
        numbers = [r.temperature_c * 1.8 + 32, r.dew_point_c * 1.8 + 32, r.wind_kt, r.gust_kt, r.visibility_miles, r.pressure_inches]
        lines.append(",".join([code, when, *map(cell, numbers), r.weather]))
    return "\n".join([*lines, "ORD,2026-12-31 10:00,,,,,,,", "MIA,2026-12-31 10:00,M,50,3,,10,30,"])


def _newest(readings: list[Reading]) -> str:
    lines = ["No errors", "raw_text,station_id,observation_time,temp_c,dewpoint_c,wind_speed_kt,wind_gust_kt,visibility_statute_mi,altim_in_hg,wx_string"]
    for r in readings:
        when = datetime.fromtimestamp(r.ts, UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        far = "" if r.visibility_miles is None else f"{r.visibility_miles:g}{'+' if r.visibility_miles >= 6 else ''}"
        gust = "" if r.gust_kt is None else r.gust_kt
        lines.append(f'"METAR {r.station}, RMK, X",{r.station},{when},{r.temperature_c},{r.dew_point_c},{r.wind_kt},{gust},{far},{r.pressure_inches},{r.weather}')
    return "\n".join(lines)


@pytest.fixture(scope="module")
def compared(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    if shutil.which("node") is None:
        pytest.skip("Node.js is needed to run the code of the page")
    folder = tmp_path_factory.mktemp("live")
    rng = random.Random(1)
    end = time.time() // 60 * 60 - 7200
    app = create_app(config_in(str(folder)))
    state = app.state.service  # type: ignore[attr-defined]
    event_model = state.use_case.event_model()

    def event(r: Reading) -> Any:
        fields = to_fields(r, STATIONS[r.station], learn=bool(STATIONS[r.station].zones))
        return None if fields is None else event_model(**fields)

    history = []
    for minute in range(0, HOURS * 60, 8):
        for i, code in enumerate(CODES):
            storm = i % 13 == 0 and minute > 300
            e = event(_reading(rng, code, end - HOURS * 3600 + minute * 60 + i % 8 * 60, storm))
            history.append((e, storm and e.learn))
    history.sort(key=lambda pair: pair[0].ts)

    until = history[-1][0].ts
    later = [_reading(rng, code, until + 60 * (1 + i % 25 + 30 * n), rng.random() < 0.15) for n in range(2) for i, code in enumerate(CODES)]
    first, second = _archive(later[: len(CODES)]), _newest(later[len(CODES) :])
    with TestClient(app) as client:
        packed = pack(state, client, history, asyncio.run(run(state, history)))
        packed = json.loads(json.dumps(packed))
        state.threshold.freeze("the page keeps the threshold of the file")
        readings = [*readings_before(first, STATIONS), *readings_now(gzip.compress(second.encode()))]
        events = [e for e in map(event, readings) if e is not None]
        # Late alerts of the service come from the same call that the stream uses.
        out = asyncio.run(process_events_batch(state, events, ingest_wall_ts=[time.time()] * len(events)))
        alerts = {a.event_id: a.model_dump() for a in state.alerts.list(limit=500)}

    code = folder / "live.mjs"
    code.write_text((ROOT / "frontend/js/live.js").read_text(encoding="utf-8"), encoding="utf-8")
    given = folder / "given.json"
    given.write_text(json.dumps({"packed": packed, "archive": first, "newest": second, "now": time.time()}), encoding="utf-8")
    answer = subprocess.run(["node", ROOT / "tests/live_page.mjs", code.as_uri(), given], capture_output=True, text=True, check=True, encoding="utf-8")
    page = json.loads(answer.stdout)
    return {"packed": packed, "events": {e.event_id: e for e in events}, "service": {o["event_id"]: o for o in out}, "alerts": alerts, "page": page}


def test_the_page_scores_like_the_service(compared: dict[str, Any]) -> None:
    page = {s["event_id"]: s for s in compared["page"]["scored"]}
    assert set(page) == set(compared["service"]) and len(page) == 2 * len(CODES)
    for event_id, answer in compared["service"].items():
        event = compared["events"][event_id].model_dump()
        for field in ("temperature", "humidity", "wind", "gusts", "visibility", "pressure", "weather"):
            assert page[event_id]["row"][field] == event[field], (event_id, field)
        assert page[event_id]["score"] == pytest.approx(answer["score"], abs=1e-9), event_id
    assert compared["page"]["processed"] == compared["packed"]["state"]["processed_events_total"] + len(page)


def test_the_page_gives_the_same_alerts_and_reasons(compared: dict[str, Any]) -> None:
    page = {s["event_id"]: s["alert"] for s in compared["page"]["scored"] if s["alert"]}
    service = {i for i, o in compared["service"].items() if o["is_anomaly"]}
    assert set(page) == service and len(service) >= 10
    for event_id, alert in page.items():
        expected = compared["alerts"][event_id]
        for field in ("entity_id", "ts", "severity", "reason", "metadata", "learn"):
            assert alert[field] == expected[field], (event_id, field)
        for reason, other in zip(alert["reasons"], expected["reasons"], strict=True):
            for field in ("feature", "text", "value_text", "typical_text"):
                assert reason[field] == other[field], (event_id, field)


def test_the_file_has_everything_the_page_shows(compared: dict[str, Any]) -> None:
    packed = compared["packed"]
    assert packed["state"]["model_kind"] == "fraud"
    assert len(packed["samples"]) == 361 and packed["samples"][-1]["t"] == pytest.approx(packed["until"], abs=0.01)
    assert packed["use_case"]["name"] == "weather" and packed["window_seconds"] == 86400
    assert {len(s) for s in packed["stations"].values()} == {6}
    # Nothing of a normal service that nobody outside should see.
    assert "change-me" not in json.dumps(packed)


def test_the_page_reads_only_from_known_places() -> None:
    code = (ROOT / "frontend/js/live.js").read_text(encoding="utf-8")
    hosts = set(re.findall(r"https://([^/'`]+)", code))
    assert hosts == {"raw.githubusercontent.com", "mesonet.agron.iastate.edu", "api.weather.gov"}
    passed_on = json.loads((ROOT / "frontend/vercel.json").read_text(encoding="utf-8"))["rewrites"]
    assert [r["source"] for r in passed_on] == ["/live/readings"]


def test_stations_have_names_and_zones() -> None:
    assert isinstance(STATIONS[CODES[0]], Station) and len(IN_THE_USA) == 130
