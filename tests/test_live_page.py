"""The public page scores live weather in the browser. It has to give the same answers as the service."""

from __future__ import annotations

import asyncio
import gzip
import http.client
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

from scripts import publish_live
from scripts import publish_live_wikipedia as wikipedia
from scripts.publish_live import config_in, pack, run
from src.api.app import create_app
from src.schemas.use_case import UseCase
from src.streaming.runner import process_events_batch
from src.streaming.weather_source import (
    Reading,
    Station,
    load_stations,
    readings_before,
    readings_now,
    to_fields,
)
from src.streaming.wikipedia_source import to_fields as to_wikipedia_fields
from src.utils.config import load_yaml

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


def _page(folder: Path, name: str, given: dict[str, Any]) -> dict[str, Any]:
    """What the code of the page answers."""
    code = folder / "js"
    shutil.copytree(ROOT / "frontend/js", code, dirs_exist_ok=True)
    (code / "package.json").write_text('{"type": "module"}', encoding="utf-8")
    path = folder / "given.json"
    path.write_text(json.dumps(given), encoding="utf-8")
    command = ["node", ROOT / "tests/live_page.mjs", code.as_uri(), name, path]
    return json.loads(subprocess.run(command, capture_output=True, check=True).stdout.decode())


def _same_alerts(page: dict[str, Any], service: dict[str, Any], alerts: dict[str, Any], at_least: int) -> None:
    flagged = {s["event_id"]: s["alert"] for s in page["scored"] if s["alert"]}
    assert set(flagged) == {i for i, o in service.items() if o["is_anomaly"]} and len(flagged) >= at_least
    for event_id, alert in flagged.items():
        expected = alerts[event_id]
        for field in ("entity_id", "ts", "severity", "reason", "metadata", "learn"):
            assert alert[field] == expected[field], (event_id, field)
        for reason, other in zip(alert["reasons"], expected["reasons"], strict=True):
            for field in ("feature", "text", "value_text", "typical_text"):
                assert reason[field] == other[field], (event_id, field)


needs_node = pytest.mark.skipif(shutil.which("node") is None, reason="Node.js runs the code of the page")


@pytest.fixture(scope="module")
def compared(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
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

    page = _page(folder, "weather", {"packed": packed, "archive": first, "newest": second, "now": time.time()})
    return {"packed": packed, "events": {e.event_id: e for e in events}, "service": {o["event_id"]: o for o in out}, "alerts": alerts, "page": page}


@needs_node
def test_the_page_scores_like_the_service(compared: dict[str, Any]) -> None:
    page = {s["event_id"]: s for s in compared["page"]["scored"]}
    assert set(page) == set(compared["service"]) and len(page) == 2 * len(CODES)
    for event_id, answer in compared["service"].items():
        event = compared["events"][event_id].model_dump()
        for field in ("temperature", "humidity", "wind", "gusts", "visibility", "pressure", "weather"):
            assert page[event_id]["row"][field] == event[field], (event_id, field)
        assert page[event_id]["score"] == pytest.approx(answer["score"], abs=1e-9), event_id
    assert compared["page"]["processed"] == compared["packed"]["state"]["processed_events_total"] + len(page)


@needs_node
def test_the_page_gives_the_same_alerts_and_reasons(compared: dict[str, Any]) -> None:
    _same_alerts(compared["page"], compared["service"], compared["alerts"], at_least=10)


@needs_node
def test_averages_from_before_a_gap_count_less(compared: dict[str, Any], tmp_path: Path) -> None:
    packed = compared["packed"]
    given = {"packed": packed, "archive": "station,valid\n", "newest": "raw_text,\n", "now": time.time()}
    for hours, counts_as in ((11, None), (30, 6)):
        stations = _page(tmp_path, "weather", {**given, "opened": packed["until"] + hours * 3600})["stations"]
        for code, (_, _, _, n, mean, spread) in packed["stations"].items():
            less = 1 if counts_as is None else min(1, counts_as / n)
            assert stations[code]["n"] == pytest.approx(n * less)
            assert stations[code]["mean"] == mean
            # The spread is a sum, so the standard deviation stays the same.
            assert stations[code]["spread"] == pytest.approx([s * less for s in spread])


@needs_node
def test_the_file_has_everything_the_page_shows(compared: dict[str, Any]) -> None:
    packed = compared["packed"]
    assert packed["state"]["model_kind"] == "fraud"
    assert len(packed["samples"]) == 361 and packed["samples"][-1]["t"] == pytest.approx(packed["until"], abs=0.01)
    assert packed["use_case"]["name"] == "weather" and packed["window_seconds"] == 86400
    assert {len(s) for s in packed["stations"].values()} == {6}
    # Nothing of a normal service that nobody outside should see.
    assert "change-me" not in json.dumps(packed)


def test_the_pages_read_only_from_known_places() -> None:
    code = "".join(p.read_text(encoding="utf-8") for p in (ROOT / "frontend/js").glob("*.js"))
    hosts = set(re.findall(r"https://([^/'`]+)/", code))
    expected = {"raw.githubusercontent.com", "mesonet.agron.iastate.edu", "api.weather.gov", "en.wikipedia.org", "stream.wikimedia.org"}
    assert hosts == expected
    passed_on = json.loads((ROOT / "frontend/vercel.json").read_text(encoding="utf-8"))["rewrites"]
    assert [r["source"] for r in passed_on] == ["/live/readings"]


def test_stations_have_names_and_zones() -> None:
    assert isinstance(STATIONS[CODES[0]], Station) and len(IN_THE_USA) == 130


def test_a_silent_archive_is_asked_again(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    waited: list[float] = []
    monkeypatch.setattr(publish_live.time, "sleep", waited.append)
    answers: list[Any] = [TimeoutError("no answer"), http.client.IncompleteRead(b"read"), b"readings"]

    def fetch(url: str) -> bytes:
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer  # type: ignore[no-any-return]

    assert publish_live.patiently(fetch)("https://archive") == b"readings" and waited == [20.0, 60.0]

    # If it stays silent, the page keeps its model, and the run is not a failure.
    def silent(self: Any, url: str) -> bytes:
        raise TimeoutError("no answer")

    monkeypatch.setattr(publish_live.WeatherSource, "_download", silent)
    monkeypatch.setattr("sys.argv", ["publish_live.py", "--out", str(tmp_path / "weather.json")])
    publish_live.main()
    assert "nothing is published" in capsys.readouterr().out and not (tmp_path / "weather.json").exists()


# Wikipedia


def _edit(rng: random.Random, number: int, ts: int) -> dict[str, Any]:
    """One edit, as it is described in both sources."""
    bad = rng.random() < 0.12
    editor = rng.randrange(300, 420) if bad else rng.randrange(60)
    temporary = bad and rng.random() < 0.5
    before = rng.randrange(500, 90_000)
    tags = rng.sample(["visualeditor", "mobile edit", "mw-reverted"], rng.randrange(3))
    if bad and rng.random() < 0.5:
        tags += rng.sample(["possible vandalism", "references removed", "possible link spam"], rng.randrange(1, 3))
    if rng.random() < 0.1:
        tags.append(rng.choice(["mw-undo", "mw-rollback"]))
    return {
        "id": 1_000_000 + number, "ts": ts, "bad": bad, "tags": tags, "page": rng.randrange(1, 900), "before": before,
        "after": max(0, before + rng.choice([rng.randrange(-60, 200), rng.randrange(-400, 3000)])),
        "user": f"~2026-{editor}-7" if temporary else f"Editor Ü {editor}", "temporary": temporary,
        "count": rng.randrange(30) if bad else 1000 + editor * 137,
        "registered": None if editor % 17 == 0 else datetime.fromtimestamp(ts // 86400 * 86400 - (editor % 9 + (0 if bad else 900)) * 86400 - 777, UTC),
        "comment": rng.choice(["", "/* History */", "/* History */ fixed a date", "typo", " /* */ "]), "minor": rng.random() < 0.2,
    }  # fmt: skip


def _iso(moment: Any) -> str:
    return (datetime.fromtimestamp(moment, UTC) if isinstance(moment, int | float) else moment).strftime("%Y-%m-%dT%H:%M:%SZ")


def _in_the_streams(e: dict[str, Any]) -> dict[str, Any]:
    performer = {"user_text": e["user"], "user_id": 5, "edit_count": e["count"], "is_bot": False, "is_temp": e["temporary"]}
    if e["registered"]:
        performer["registration_dt"] = _iso(e["registered"])
    return {
        "wiki_id": "enwiki", "page_change_kind": "edit", "dt": _iso(e["ts"]), "meta": {"dt": _iso(e["ts"])}, "performer": performer,
        "page": {"page_id": e["page"], "namespace_id": 0}, "prior_state": {"revision": {"rev_size": e["before"]}},
        "revision": {"rev_id": e["id"], "rev_dt": _iso(e["ts"]), "rev_size": e["after"], "comment": e["comment"], "is_minor_edit": e["minor"]},
    }  # fmt: skip


def _in_the_list(e: dict[str, Any]) -> dict[str, Any]:
    change = {
        "revid": e["id"], "pageid": e["page"], "oldlen": e["before"], "newlen": e["after"], "timestamp": _iso(e["ts"]), "tags": e["tags"],
        "user": e["user"], "userid": 5, "comment": e["comment"], "minor": e["minor"],
    }  # fmt: skip
    account = {"name": e["user"], "editcount": e["count"], "registration": _iso(e["registered"]) if e["registered"] else None}
    return {"change": change, "account": None if e["temporary"] else account}


@needs_node
def test_the_wikipedia_page_is_like_the_service(tmp_path: Path) -> None:
    case = UseCase.model_validate(load_yaml(wikipedia.USE_CASE)["events"])
    event_model = case.event_model()

    def fields(e: dict[str, Any]) -> dict[str, Any]:
        found = to_wikipedia_fields(_in_the_streams(e), e["tags"])
        assert found is not None
        return wikipedia.for_page(found, set(e["tags"]), case)

    rng = random.Random(2)
    start = int(time.time()) - 9 * 3600
    history = [_edit(rng, i, start + i * 3) for i in range(8 * 1200)]
    later = [_edit(rng, 90_000 + i, start + 8 * 3600 + i * 4) for i in range(400)]
    app = create_app(config_in(str(tmp_path), wikipedia.CONFIG, use_case=wikipedia.USE_CASE))
    state = app.state.service  # type: ignore[attr-defined]
    events = [event_model(**fields(e)) for e in history]
    new = [event_model(**fields(e)) for e in later]
    with TestClient(app) as client:
        asyncio.run(run(state, [(e, h["bad"]) for e, h in zip(events, history, strict=True)]))
        packed = json.loads(json.dumps(wikipedia.pack(state, client, events[-1])))
        state.threshold.freeze("the page keeps the threshold of the file")
        out = asyncio.run(process_events_batch(state, new, ingest_wall_ts=[time.time()] * len(new)))
        alerts = {a.event_id: a.model_dump() for a in state.alerts.list(limit=500)}

    names = [*case.numbers, *case.categories, *case.ids]
    before = [{"event_id": e.event_id, "ts": e.ts, "entity_id": e.entity_id, "fields": {n: getattr(e, n) for n in names}} for e in events[-2400:]]
    given = {"packed": packed, "before": before, "changes": [], "now": time.time()}
    bot = _in_the_streams(later[0])
    bot["performer"]["is_bot"] = True
    other_wiki = {**_in_the_streams(later[1]), "wiki_id": "dewiki"}
    heard = [{"event": e, "tags": []} for e in (bot, other_wiki, {**bot, "page_change_kind": "move"})]
    heard += [{"event": _in_the_streams(e), "tags": e["tags"]} for e in later]
    service = {o["event_id"]: o for o in out}
    # The list of recent changes, and the streams that the page listens to if the list is refused.
    for more in ({"changes": [_in_the_list(e) for e in later]}, {"heard": heard}):
        page = _page(tmp_path, "wikipedia", {**given, **more})
        scored = {s["event_id"]: s for s in page["scored"]}
        assert set(scored) == set(service) and len(scored) == len(later)
        for e in new:
            row = scored[e.event_id]["row"]
            for name in (*case.numbers, *case.categories):
                assert row[name] == getattr(e, name), (e.event_id, name)
            assert scored[e.event_id]["score"] == pytest.approx(service[e.event_id]["score"], abs=1e-9), e.event_id
        _same_alerts(page, service, alerts, at_least=5)

    # The file is public for good, so it must not point at anyone's edit.
    text = json.dumps(packed)
    assert "Editor" not in text and "editor " not in text and str(history[-1]["id"]) not in text
    assert "mw-reverted" not in text


@pytest.mark.parametrize("name", ["weather", "wikipedia"])
def test_the_website_has_its_own_model(name: str, compared: dict[str, Any]) -> None:
    """For the case that the newest one cannot be loaded."""
    own = json.loads((ROOT / f"frontend/models/{name}.json").read_text(encoding="utf-8"))
    config = load_yaml(f"configs/use_cases/{'wikipedia_page' if name == 'wikipedia' else name}.yaml")["events"]
    case = UseCase.model_validate(config)
    assert own["numbers"] == list(case.numbers) and own["use_case"]["name"] == name
    assert own["state"]["model_kind"] == "fraud" and own["model"]["trees"]
    everywhere = set(compared["packed"]) - {"stations", "samples", "alerts"}
    assert everywhere <= set(own)


@needs_node
def test_the_page_waits_for_both_streams(tmp_path: Path) -> None:
    """All old tags arrive before the first edit. Once, the page took that for everything and showed no edits."""
    now = int(time.time())
    edit = {**_edit(random.Random(4), 1, now - 60), "tags": []}
    event = _in_the_streams(edit)
    meta = {"dt": _iso(now), "stream": "mediawiki.page_change.v1"}
    tags = {
        "wiki_id": "enwiki", "meta": {**meta, "stream": "mediawiki.revision_tags_change.v1"},
        "revision": {"rev_id": edit["id"]}, "tags": [{"tag_name": "mw-reverted"}, {"tag_name": "possible vandalism"}],
    }  # fmt: skip
    answer = _page(tmp_path, "stream", {"tags": [tags], "edits": [{**event, "meta": meta}]})
    assert answer == {"waits": [True, False], "revision": edit["id"], "tags": ["mw-reverted", "possible vandalism"], "undone": True}


@needs_node
@pytest.mark.parametrize(
    ("status", "kind", "opens"),
    [(404, "text/html", "page"), (200, "application/json", "service"), (403, "text/html", "asks again"), (502, "text/html", "asks again")],
)
def test_an_error_of_the_web_server_is_not_a_service(tmp_path: Path, status: int, kind: str, opens: str) -> None:
    """The page would wait for that service for good."""
    assert _page(tmp_path, "connect", {"status": status, "kind": kind}) == {"opens": opens}


def test_edits_are_kept_between_two_runs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    case = UseCase.model_validate(load_yaml(wikipedia.USE_CASE)["events"])
    rng = random.Random(3)
    now = int(time.time())
    old, first, second = (_edit(rng, i, now - ago) for i, ago in enumerate((26 * 3600, 5000, 600)))
    undoing = {**_edit(rng, 3, now - 300), "user": "Someone else", "page": first["page"], "tags": ["mw-undo"]}
    asked: list[float] = []

    def streams(edits: list[dict[str, Any]]) -> Any:
        def read(stream: str, since: float, until: float) -> Any:
            asked.append(since)
            for e in edits:
                change = _in_the_streams(e)
                if e is undoing:
                    change["revision"]["revert"] = {"rev_original_id": first["id"] - 1}
                yield {**change, "tags": [{"tag_name": t} for t in e["tags"]]}

        return read

    kept = tmp_path / "kept.jsonl"
    monkeypatch.setattr(wikipedia, "read", streams([old, first]))
    wikipedia.collect(kept, case)
    assert asked[0] == pytest.approx(now - 25 * 3600, abs=5)
    monkeypatch.setattr(wikipedia, "read", streams([first, second, undoing]))
    edits = {e["event_id"]: e for e in wikipedia.collect(kept, case)}
    assert str(old["id"]) not in edits  # A day is enough.
    # Only the time since the last edit is read again, and the first edit was undone in the meantime.
    assert asked[-1] == pytest.approx(first["ts"] - wikipedia.AGAIN_S, abs=5)
    assert edits[str(first["id"])]["undone"] == pytest.approx(undoing["ts"], abs=1) and edits[str(second["id"])]["undone"] is None
    assert edits[str(undoing["id"])]["kind"] == "undoes an edit"
