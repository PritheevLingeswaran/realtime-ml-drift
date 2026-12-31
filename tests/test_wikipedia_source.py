"""None of these tests uses the network."""

from __future__ import annotations

import asyncio
import io
import json
from pathlib import Path
from typing import Any

import pytest

from src.schemas.use_case import UseCase
from src.streaming import wikipedia_source as wiki
from src.streaming.runner import build_state, save_feedback
from src.utils.config import load_yaml
from src.utils.config_schema import ConfigError

CASE = UseCase.model_validate(load_yaml("configs/use_cases/wikipedia.yaml")["events"])


def _change(revision: int, page: int = 1, user: str = "Ann", undoes: tuple[int, int] | None = None, **more: Any) -> dict:
    dt = f"2026-12-30T12:{revision % 60:02d}:00Z"
    performer: dict[str, Any] = {
        "user_text": user, "user_id": 7, "edit_count": 120, "is_bot": False, "is_temp": False,
        "registration_dt": "2026-12-20T12:00:00Z",
    }  # fmt: skip
    change = {
        "meta": {"dt": dt, "domain": "en.wikipedia.org"},
        "wiki_id": "enwiki", "page_change_kind": "edit", "dt": dt,
        "page": {"page_id": page, "page_title": "Porto", "namespace_id": 0},
        "performer": performer,
        "revision": {"rev_id": revision, "rev_dt": dt, "rev_size": 900, "comment": "", "is_minor_edit": False},
        "prior_state": {"revision": {"rev_size": 1000}},
    }  # fmt: skip
    if undoes:
        oldest, newest = undoes
        change["revision"]["revert"] = {"rev_reverted_oldest_id": oldest, "rev_reverted_newest_id": newest}
    for key, value in more.items():
        part, name = key.split("__")
        change[part][name] = value
    return change


def test_an_edit_becomes_an_event_of_the_use_case() -> None:
    fields = wiki.to_fields(_change(10, revision__comment="/* History */ fixed a date"))
    assert fields is not None
    event = CASE.event_model()(**fields).model_dump()
    assert (event["added"], event["removed"], event["page_size"]) == (0, 100, 1000)
    assert (event["edits_before"], event["editor_type"], event["summary"]) == (120, "registered", "written")
    assert event["account_age"] == pytest.approx(10.0, abs=0.01)
    assert "Ann" not in json.dumps(event)  # Nobody is named in an alert.

    def one(name: str, **more: Any) -> Any:
        return wiki.to_fields(_change(10, **more))[name]  # type: ignore[index]

    assert one("summary") == "none" and one("summary", revision__comment="/* History */") == "section only"
    assert one("kind", undoes=(1, 2)) == "undoes others" and one("kind", revision__is_minor_edit=True) == "minor change"
    new = {"performer__is_temp": True, "performer__edit_count": None}
    assert (one("editor_type", **new), one("edits_before", **new), one("account_age", **new)) == ("temporary", 0, 0.0)
    assert one("account_age", performer__registration_dt=None) > 5000  # From before Wikipedia noted it.


def test_only_edits_of_articles_by_people_are_scored() -> None:
    for more in (
        {"performer__is_bot": True}, {"performer__is_system": True}, {"page__namespace_id": 1},
        {"prior_state__revision": {}},
    ):  # fmt: skip
        assert wiki.to_fields(_change(10, **more)) is None
    assert wiki.to_fields({**_change(10), "wiki_id": "dewiki"}) is None
    assert wiki.to_fields({**_change(10), "page_change_kind": "create"}) is None


def test_undone_edits_are_found() -> None:
    undone = wiki.UndoneEdits()
    for change in (_change(10, user="Bob"), _change(11, user="Bob"), _change(12, page=2, user="Bob"), _change(13)):
        undone.remember(change)
    # Both edits of Bob on this page. Not the one on another page, nor a later one, nor Ann's own.
    assert undone.undone_by(_change(14, undoes=(10, 13))) == ["10", "11"]
    # Bots undo edits too, although their own edits are not scored.
    assert undone.undone_by(_change(15, user="Bot", undoes=(13, 13), performer__is_bot=True)) == ["13"]
    assert undone.undone_by(_change(16)) == [] == undone.undone_by(_change(17, undoes=(1, 2)))


def test_memory_of_edits_is_limited(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(wiki, "MAX_REMEMBERED_EDITS", 3)
    undone = wiki.UndoneEdits()
    for i in range(10, 16):
        undone.remember(_change(i, page=i % 2, user="Bob"))
    assert undone.undone_by(_change(20, page=0, undoes=(0, 99))) == ["14"]
    assert undone.undone_by(_change(20, page=1, undoes=(0, 99))) == ["13", "15"]
    assert len(undone._seen) == 3 and set(undone._by_page) == {0, 1}


class _Response(io.BytesIO):
    def __init__(self, lines: list[bytes], error: Exception | None = None) -> None:
        super().__init__(b"\n".join(lines) + b"\n")
        self.error = error

    def read1(self, size: int | None = -1) -> bytes:
        chunk = super().read1(37)  # Small pieces, so that lines are cut in the middle.
        if not chunk and self.error:
            raise self.error
        return chunk


def _line(change: dict) -> bytes:
    return json.dumps(change).encode()


def test_the_stream_survives_interruptions_and_nonsense(monkeypatch: pytest.MonkeyPatch) -> None:
    real_sleep, waits = asyncio.sleep, []

    async def sleep(seconds: float) -> None:
        waits.append(seconds)
        await real_sleep(0)

    monkeypatch.setattr(asyncio, "sleep", sleep)
    canary = {**_change(59), "meta": {"dt": "2026-12-31T00:00:00Z", "domain": "canary"}}
    broken = _change(12)
    del broken["page"]["page_id"]
    answers: list[Any] = [
        _Response([_line(_change(10)), b'{"enwiki": cut', _line(canary), _line(broken), b'"enwiki"'], TimeoutError()),
        ConnectionResetError(),
        _Response([_line(_change(11))]),
    ]
    since: list[str] = []

    def open_stream(moment: str) -> Any:
        since.append(moment)
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def report(labels: dict[str, bool]) -> list[str]:
        return []

    async def two() -> list[str]:
        source = wiki.WikipediaSource(wiki.WikipediaConfig(), CASE.event_model(), report, open_stream)
        source._last = wiki.datetime.fromisoformat("2026-12-30T06:00:00Z")
        stream = source.stream()
        ids = [(await anext(stream)).event_id for _ in range(2)]
        await stream.aclose()
        return ids

    assert asyncio.run(two()) == ["10", "11"]
    # It goes on where it stopped, and a test message from the future does not change that.
    assert since == ["2026-12-30T06:00:00Z", "2026-12-30T12:12:00Z", "2026-12-30T12:12:00Z"]
    assert waits[:2] == [1.0, 2.0]


def test_reports_are_repeated_until_the_edit_is_known(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(wiki, "REPORT_EVERY_S", 0.0)
    sent: list[dict[str, bool]] = []

    async def report(labels: dict[str, bool]) -> list[str]:
        sent.append(labels)
        return ["10"]

    async def run() -> None:
        source = wiki.WikipediaSource(wiki.WikipediaConfig(), CASE.event_model(), report)
        source._waiting = {"10": 3, "11": 3}
        for _ in range(5):
            await source._send_reports()

    asyncio.run(run())
    assert sent == [{"10": True, "11": True}, {"10": True}, {"10": True}]


def test_undone_edits_reach_the_feedback_store(tmp_path: Path) -> None:
    state = build_state("configs/live_wikipedia.yaml", allow_restore=False)
    state.feedback.cfg = type(state.feedback.cfg)(path=None)
    state.feedback.remember("10", 1.0, 0.5, True, 1, {"added": 1.0})
    found, unknown = asyncio.run(save_feedback(state, {"10": True, "99": True}, actor="stream"))
    assert [f["event_id"] for f in found] == ["10"] and unknown == ["99"]
    assert state.feedback.quality(30)["models"][0]["known_frauds"] == 1


def test_the_source_needs_matching_fields(tmp_path: Path) -> None:
    path = tmp_path / "config.yaml"
    path.write_text(json.dumps({"use_case": "tests/use_cases/logins.yaml", "streaming": {"source": "wikipedia"}}), encoding="utf-8")
    with pytest.raises(ConfigError, match="wikipedia needs use_case wikipedia"):
        build_state(str(path), allow_restore=False)


def test_a_link_must_be_safe() -> None:
    events = load_yaml("configs/use_cases/wikipedia.yaml")["events"]
    for link in ("javascript:alert({event_id})", "http://x.org/{event_id}", "https://x.org/", "https://x.org/{ts}{event_id}"):
        with pytest.raises(ValueError, match="link"):
            UseCase.model_validate({**events, "link": link})
