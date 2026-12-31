"""None of these tests uses the network."""

from __future__ import annotations

import asyncio
import io
import json
import time
from pathlib import Path
from typing import Any

import pytest

from src.schemas.use_case import UseCase
from src.streaming import wikipedia_source as wiki
from src.streaming.runner import _build_source, build_state, save_feedback
from src.utils.config import load_yaml
from src.utils.config_schema import ConfigError

CASE = UseCase.model_validate(load_yaml("configs/use_cases/wikipedia.yaml")["events"])


def _change(revision: int, page: int = 1, user: str = "Ann", undoes: int | None = None, **more: Any) -> dict:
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
        change["revision"]["revert"] = {"rev_original_id": undoes, "method": "undo", "is_exact": True}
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
    assert one("kind", undoes=2) == "undoes others" and one("kind", revision__is_minor_edit=True) == "minor change"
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
    # The page is again as it was in revision 9: both edits of Bob on this page are gone. Not the one on
    # another page, nor Ann's own.
    assert undone.undone_by(_change(14, undoes=9)) == ["10", "11"]
    assert undone.undone_by(_change(14, undoes=10)) == ["11"]
    # Bots undo edits too, although their own edits are not scored.
    assert undone.undone_by(_change(15, user="Bot", undoes=11, performer__is_bot=True)) == ["13"]
    assert undone.undone_by(_change(16)) == [] == undone.undone_by(_change(17, undoes=16))


def test_memory_of_edits_is_limited(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(wiki, "MAX_REMEMBERED_EDITS", 3)
    undone = wiki.UndoneEdits()
    for i in range(10, 16):
        undone.remember(_change(i, page=i % 2, user="Bob"))
    assert undone.undone_by(_change(20, page=0, undoes=1)) == ["14"]
    assert undone.undone_by(_change(20, page=1, undoes=1)) == ["13", "15"]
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
    monkeypatch.setattr(wiki, "MAX_WAIT_S", 0.0)
    since: list[str] = []

    def open_stream(stream: str, moment: str) -> Any:
        if stream == wiki.TAGS:
            return _Response([])
        since.append(moment)
        answer = answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    async def report(labels: dict[str, bool]) -> list[str]:
        return []

    async def two() -> list[str]:
        source = wiki.WikipediaSource(wiki.WikipediaConfig(), CASE.event_model(), report, open_stream)
        source._last[wiki.EDITS] = wiki.datetime.fromisoformat("2026-12-30T06:00:00Z")
        stream = source.stream()
        ids = [(await anext(stream)).event_id for _ in range(2)]
        await stream.aclose()
        return ids

    assert asyncio.run(two()) == ["10", "11"]
    # It goes on where it stopped, and a test message from the future does not change that.
    assert since == ["2026-12-30T06:00:00Z", "2026-12-30T12:12:00Z", "2026-12-30T12:12:00Z"]
    assert {1.0, 2.0} <= set(waits)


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


def _tags(revision: int, *names: str, seconds: int = 2, **more: Any) -> dict:
    """The message that an edit got tags, some seconds after it was saved."""
    edit = _change(revision)
    late = wiki.datetime.fromisoformat(edit["dt"]) + wiki.timedelta(seconds=seconds)
    tags = [{"tag_name": name, "tag_id": 1} for name in names]
    return {**edit, "meta": {**edit["meta"], "dt": late.strftime("%Y-%m-%dT%H:%M:%SZ")}, "tags": tags, **more}


def _delta(**counts: dict[str, int]) -> dict:
    return {"revision": {"rendering": {"features": {"counts": counts}}}}


@pytest.mark.parametrize(
    ("counts", "text"),
    [
        ({"sentence": {"inserted": 1}, "word": {"inserted": 9}}, "new text without a source"),
        ({"sentence": {"inserted": 1}, "reference": {"inserted": 1}}, "new text with a source"),
        ({"reference": {"removed": 2, "inserted": 1}, "sentence": {"inserted": 1}}, "source removed"),
        ({"sentence": {"removed": 3}}, "text removed"),
        ({"word": {"modified": 1}}, "wording changed"),
        ({"word": {"removed": 7}, "heading": {"removed": 1}}, "wording changed"),
        ({"category": {"inserted": 1}}, "no text changed"),
        ({}, "no text changed"),
    ],
)
def test_what_happened_to_the_text(counts: dict, text: str) -> None:
    fields = wiki.to_fields({**_change(10), "delta": _delta(**counts)})
    assert fields is not None and fields["text"] == text
    assert CASE.event_model()(**fields).model_dump()["words_added"] == counts.get("word", {}).get("inserted", 0)


def test_the_most_serious_warning_counts() -> None:
    tags = {"mobile web edit", "references removed", "possible vandalism", "visualeditor"}
    fields = wiki.to_fields(_change(10), tags)
    assert fields is not None and fields["warning"] == "possible vandalism"
    fields = wiki.to_fields(_change(10), {"wikieditor"})
    assert fields is not None and fields["warning"] == "none"
    # Every name must be allowed in the use case.
    assert {*wiki.WARNINGS.values(), "none"} == set(CASE.categories["warning"].values or [])


def test_the_answer_is_never_an_input() -> None:
    # This tag says that the edit was undone, which is what the model has to find out.
    assert not any("revert" in tag or "undo" in tag for tag in wiki.WARNINGS)
    tags = wiki.Tags()
    tags.add(_tags(10, "possible vandalism", seconds=2))
    tags.add(_tags(10, "references removed", seconds=int(wiki.TAGS_WITHIN_S) + 5))  # Too late to know it.
    assert tags.take(10) == {"possible vandalism"} and tags.take(10) == set()


def test_old_edits_that_are_sent_again_are_left_out() -> None:
    old = _change(10)
    old["revision"]["rev_dt"] = "2004-10-25T06:09:25Z"
    assert wiki.to_fields(old) is None


def _run(edits: list[bytes], tags: list[bytes], n: int) -> list[Any]:
    async def report(labels: dict[str, bool]) -> list[str]:
        return []

    async def take() -> list[Any]:
        served = {wiki.EDITS: _Response(edits), wiki.TAGS: _Response(tags)}
        source = wiki.WikipediaSource(
            wiki.WikipediaConfig(), CASE.event_model(), report, lambda stream, _: served.pop(stream, _Response([]))
        )
        stream = source.stream()
        events = [await asyncio.wait_for(anext(stream), 10) for _ in range(n)]
        await stream.aclose()
        return events

    return asyncio.run(take())


def test_edits_wait_for_their_warning_signs(monkeypatch: pytest.MonkeyPatch) -> None:
    real_sleep = asyncio.sleep
    monkeypatch.setattr(asyncio, "sleep", lambda _: real_sleep(0.001))
    # The last tag shows that everything about the edits before it has been read.
    tags = [_line(_tags(10, "possible vandalism")), _line(_tags(12, "wikieditor"))]
    [first, second] = _run([_line(_change(10)), _line(_change(11))], tags, 2)
    assert (first.warning, second.warning) == ("possible vandalism", "none")


def test_edits_do_not_wait_forever(monkeypatch: pytest.MonkeyPatch) -> None:
    real_sleep = asyncio.sleep
    monkeypatch.setattr(asyncio, "sleep", lambda _: real_sleep(0.001))
    monkeypatch.setattr(wiki, "MAX_WAIT_S", 0.0)
    [event] = _run([_line(_change(10))], [], 1)
    assert event.warning == "none"


def _before(revision: int, user: str) -> dict[str, Any]:
    return {"rev_id": revision, "rev_size": 1000, "editor": {"user_text": user}}


def test_undoing_an_own_edit_is_not_undoing_others() -> None:
    def kind(previous_editor: str) -> str:
        change = _change(14, user="Ann", undoes=12, prior_state__revision=_before(13, previous_editor))
        fields = wiki.to_fields(change)
        assert fields is not None
        return CASE.event_model()(**fields).model_dump()["kind"]

    assert (kind("Bob"), kind("Ann")) == ("undoes others", "undoes own edit")


def test_undone_edits_are_found_without_memory() -> None:
    # After a restart, the edits from before are not in memory. The version before the undoing one is named.
    undone = wiki.UndoneEdits()
    assert undone.undone_by(_change(14, undoes=12, prior_state__revision=_before(13, "Bob"))) == ["13"]
    assert undone.undone_by(_change(14, undoes=12, prior_state__revision=_before(13, "Ann"))) == []


def test_an_edit_that_arrives_after_the_one_that_undid_it() -> None:
    undone = wiki.UndoneEdits()
    assert undone.undone_by(_change(14, undoes=11)) == []
    assert undone.remember(_change(12, user="Bob")) is True
    assert undone.remember(_change(12, user="Bob")) is False  # Reported once.
    assert undone.remember(_change(13, user="Ann")) is False  # Ann changed her mind.
    assert undone.remember(_change(15, user="Bob")) is False and undone.remember(_change(11, user="Bob")) is False


def test_undoing_one_older_edit() -> None:
    undone = wiki.UndoneEdits()
    for revision in (10, 11):
        undone.remember(_change(revision, user="Bob"))
    summary = "Undid revision [[Special:Diff/10|10]] by [[Special:Contributions/Bob|Bob]]"
    change = _change(12, revision__comment=summary)
    change["revision"]["revert"] = {"method": "undo", "is_exact": False}
    assert undone.undone_by(change) == ["10"]
    change["page"]["page_id"] = 2  # The summary is written by people, so it may name anything.
    assert undone.undone_by(change) == []


@pytest.mark.parametrize(
    "odd", [{"delta": [1]}, {"delta": _delta(word=None)}, {"performer": None}, {"page": None}, {"meta": "x"}]  # type: ignore[arg-type]
)
def test_one_odd_message_does_not_stop_the_stream(odd: dict, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(wiki, "MAX_WAIT_S", 0.0)
    [event] = _run([_line({**_change(10), **odd}), _line(_change(11))], [], 1)
    assert event.event_id == "11"


def test_a_restart_does_not_read_everything_again() -> None:
    async def report(labels: dict[str, bool]) -> list[str]:
        return []

    def start(last_scored: float | None) -> float:
        source = wiki.WikipediaSource(wiki.WikipediaConfig(), CASE.event_model(), report, last_scored=last_scored)
        assert source._last[wiki.EDITS] == source._last[wiki.TAGS]
        return time.time() - source._last[wiki.EDITS].timestamp()

    assert start(None) == pytest.approx(6 * 3600, abs=5)
    assert start(time.time() - 60) == pytest.approx(3660, abs=5)
    assert start(time.time() - 86400) == pytest.approx(6 * 3600, abs=5)  # After a day, the last hours are enough.


def test_the_service_says_where_to_go_on() -> None:
    config = build_state("configs/live_wikipedia.yaml", allow_restore=False).config
    source, _ = _build_source(config, None, time.time())
    assert time.time() - source._last[wiki.EDITS].timestamp() == pytest.approx(wiki.READ_AGAIN_S, abs=5)
