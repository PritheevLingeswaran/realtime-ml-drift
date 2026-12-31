"""Edits of Wikipedia while they happen, and which of them were undone.

Uses public streams of the Wikimedia Foundation, which need no account:
https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service
- edits, with a summary of what changed in the text: words, sentences, sources
- tags, with which filters of Wikipedia mark edits that look wrong. They arrive some seconds later, so
  each edit waits for them. The text itself is not in the streams.

When someone undoes edits, the stream says which ones. So the answers that other use cases need
people for arrive by themselves. An undone edit is not always a bad one: editors also disagree.
"""

from __future__ import annotations

import asyncio
import hashlib
import http.client
import json
import re
import time
import urllib.request
from collections import OrderedDict, deque
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import structlog

from src.schemas.event_schema import BaseEvent
from src.streaming.sources import EventSource

STREAMS = "https://stream.wikimedia.org/v2/stream/"
EDITS = STREAMS + "mediawiki.page_html_feature_counts_change.v1"
TAGS = STREAMS + "mediawiki.revision_tags_change.v1"
WIKI = "enwiki"
# The fields that configs/use_cases/wikipedia.yaml has to describe.
NUMBERS = {
    "added", "removed", "page_size", "edits_before", "account_age",
    "words_added", "words_removed", "sources_added", "sources_removed",
}  # fmt: skip
CATEGORIES = {"editor_type", "summary", "kind", "text", "warning"}
IDS = {"page"}

# One odd message must not stop the stream.
NOT_UNDERSTOOD = (KeyError, TypeError, ValueError, AttributeError)
READ_TIMEOUT_S = 60.0
REPORT_EVERY_S = 5.0
MAX_REMEMBERED_EDITS = 300_000
MAX_REMEMBERED_REVERTS = 50_000
# After a restart, this much before the last scored edit is read again. All of the history would be almost 2 GB.
# In a test, some edits arrived up to half an hour late.
READ_AGAIN_S = 3600.0
# Tags that arrive later than this after the edit are not used. In a test they came after 2 seconds, and 90%
# within 7. Later ones often say what happened to the edit, and nobody knows that when it is scored.
TAGS_WITHIN_S = 20.0
# If the tags do not arrive at all, edits go on without them after this time.
MAX_WAIT_S = 90.0
# Some old edits are sent again, for example when a page is imported.
MAX_AGE_S = 3600.0
# An undone edit may still wait to be scored. After this many tries it was never scored.
REPORT_TRIES = 12

# Takes {event id: is it a problem}, and returns the ids that are not known (yet).
Report = Callable[[dict[str, bool]], Awaitable[list[str]]]


@dataclass(frozen=True)
class WikipediaConfig:
    history_hours: float = 6.0
    # Wikimedia asks for a contact here if you read a lot. See their user agent policy.
    user_agent: str = "python-event-stream-client/1.0"


# Filters of Wikipedia read the changed text and mark edits that look wrong. The most serious come first.
# "mw-reverted" must never be used here: it says that an edit was undone, which is the question.
WARNINGS = {
    "possible vandalism": "possible vandalism",
    "possible libel or vandalism": "possible vandalism",
    "possible unexplained content removal": "text removed without a reason",
    "blanking": "text removed without a reason",
    "Section blanking": "text removed without a reason",
    "possible link spam": "possible advertising",
    "non-English content": "not in English",
    "possibly inaccurate edit summary": "misleading summary",
    "references removed": "sources removed",
    "possible birth or death date change": "personal data changed",
    "changing height or weight": "personal data changed",
    "removal of Category:Living People": "personal data changed",
    "possible unreferenced addition to BLP": "claim about a living person without a source",
    "self-published-blog": "weak source",
    "self-published source": "weak source",
    "deprecated source": "weak source",
    "possible AI-generated citations": "weak source",
    "editcheck-tone": "promotion or opinion",
    "editcheck-references-shown": "asked for a source while writing",
    "editcheck-references": "asked for a source while writing",
    "editcheck-paste-shown": "copied text",
    "editcheck-llm-paste-shown": "copied text",
    "editcheck-llm-paste": "copied text",
}


def warning_sign(tags: Iterable[str]) -> str:
    """Tags also say whether someone used a phone. That is left out: it is no reason to suspect anyone."""
    tags = set(tags)
    return next((name for tag, name in WARNINGS.items() if tag in tags), "none")


def _text(counts: dict[str, dict[str, int]]) -> str:
    """What happened to the text and its sources."""

    def number(what: str, how: str) -> int:
        return int(counts.get(what, {}).get(how, 0))

    if number("reference", "removed") > number("reference", "inserted"):
        return "source removed"
    if number("sentence", "inserted"):
        return "new text with a source" if number("reference", "inserted") else "new text without a source"
    if number("sentence", "removed"):
        return "text removed"
    if number("sentence", "modified") or any(number("word", how) for how in ("inserted", "modified", "removed")):
        return "wording changed"
    return "no text changed"


def _seconds(timestamp: str) -> float:
    return datetime.fromisoformat(timestamp).timestamp()


def _is_article(change: dict[str, Any]) -> bool:
    return (
        change.get("wiki_id") == WIKI
        and change.get("page_change_kind") == "edit"
        and change["page"]["namespace_id"] == 0
    )


def _editor(change: dict[str, Any]) -> str:
    # Accounts are public, but there is no need to show who is behind a flagged edit.
    name = str(change["performer"].get("user_text") or "hidden")
    return "editor " + hashlib.sha256(name.encode()).hexdigest()[:8]


def to_fields(change: dict[str, Any], tags: Iterable[str] = ()) -> dict[str, Any] | None:
    """An edit of an article by a person, as the fields of the use case. None for everything else."""
    performer, revision = change.get("performer") or {}, change.get("revision") or {}
    before = (change.get("prior_state") or {}).get("revision") or {}
    if not _is_article(change) or performer.get("is_bot") or performer.get("is_system"):
        return None
    if "rev_size" not in before or "rev_size" not in revision:
        return None
    ts = _seconds(revision["rev_dt"])
    if _seconds(change["meta"]["dt"]) - ts > MAX_AGE_S:
        return None
    temporary = bool(performer.get("is_temp")) or performer.get("user_id") is None
    if temporary:
        age_days = 0.0
    elif performer.get("registration_dt"):
        age_days = max(0.0, (ts - _seconds(performer["registration_dt"])) / 86400)
    else:
        age_days = 7300.0  # Wikipedia did not note this in its first years.
    comment = str(revision.get("comment") or "").strip()
    written = comment.rpartition("*/")[2].strip()  # "/* History */ fixed a date"
    grown = int(revision["rev_size"]) - int(before["rev_size"])
    delta = ((change.get("delta") or {}).get("revision") or {}).get("rendering") or {}
    counts = (delta.get("features") or {}).get("counts") or {}
    if revision.get("revert"):
        own = "editor" in before and before["editor"].get("user_text") == performer.get("user_text")
        kind = "undoes own edit" if own else "undoes others"
    else:
        kind = "minor change" if revision.get("is_minor_edit") else "change"
    return {
        "event_id": str(revision["rev_id"]),
        "ts": ts,
        "entity_id": _editor(change),
        "added": max(0, grown),
        "removed": max(0, -grown),
        "page_size": int(before["rev_size"]),
        "edits_before": 0 if temporary else int(performer.get("edit_count") or 0),
        "account_age": round(age_days, 2),
        "editor_type": "temporary" if temporary else "registered",
        "summary": "written" if written else "section only" if comment else "none",
        "kind": kind,
        "words_added": int(counts.get("word", {}).get("inserted", 0)),
        "words_removed": int(counts.get("word", {}).get("removed", 0)),
        "sources_added": int(counts.get("reference", {}).get("inserted", 0)),
        "sources_removed": int(counts.get("reference", {}).get("removed", 0)),
        "text": _text(counts),
        "warning": warning_sign(tags),
        "page": str(change["page"]["page_id"]),
    }


class UndoneEdits:
    """Finds out which of the edits seen so far were undone by a later one."""

    def __init__(self) -> None:
        self._seen: OrderedDict[int, tuple[int, str]] = OrderedDict()  # revision: page, editor
        self._by_page: dict[int, list[int]] = {}
        # page: versions that were restored, by which later version, and by whom
        self._reverts: OrderedDict[int, list[tuple[int, int, str]]] = OrderedDict()

    def remember(self, change: dict[str, Any]) -> bool:
        """Returns whether it is already known to be undone. Edits can arrive after the one that undid them."""
        revision, page = int(change["revision"]["rev_id"]), int(change["page"]["page_id"])
        if revision in self._seen:
            return False
        editor = _editor(change)
        self._seen[revision] = (page, editor)
        self._by_page.setdefault(page, []).append(revision)
        if len(self._seen) > MAX_REMEMBERED_EDITS:
            old, (old_page, _) = self._seen.popitem(last=False)
            rest = [r for r in self._by_page[old_page] if r != old]
            if rest:
                self._by_page[old_page] = rest
            else:
                del self._by_page[old_page]
        return any(a < revision < b and editor != by for a, b, by in self._reverts.get(page, ()))

    def undone_by(self, change: dict[str, Any]) -> list[str]:
        """Editors who undo their own edits are not counted: they only changed their mind."""
        revert = (change.get("revision") or {}).get("revert")
        if not revert or not _is_article(change):
            return []
        page, editor, this = int(change["page"]["page_id"]), _editor(change), int(change["revision"]["rev_id"])
        restored = revert.get("rev_original_id")
        if restored is None:
            # A single older edit was taken back, and later ones stayed. Only the edit summary says which.
            named = re.search(r"Special:Diff/(\d+)", str(change["revision"].get("comment") or ""))
            seen = self._seen.get(int(named[1])) if named else None
            return [named[1]] if named and seen and seen[0] == page and seen[1] != editor else []
        # The page is again as it was in that version, so everything in between was undone.
        self._reverts.setdefault(page, []).append((int(restored), this, editor))
        self._reverts.move_to_end(page)
        if len(self._reverts) > MAX_REMEMBERED_REVERTS:
            self._reverts.popitem(last=False)
        undone = {r for r in self._by_page.get(page, []) if int(restored) < r < this and self._seen[r][1] != editor}
        # The version before this one was undone in any case. This also works for edits from before a restart.
        before = (change.get("prior_state") or {}).get("revision") or {}
        by_someone_else = before.get("editor") and _editor({"performer": before["editor"]}) != editor
        if by_someone_else and int(restored) < int(before["rev_id"]) < this:
            undone.add(int(before["rev_id"]))
        return [str(r) for r in sorted(undone)]


class Tags:
    """Tags that edits got shortly after they were saved."""

    def __init__(self) -> None:
        self.until = 0.0  # Everything up to this moment has been read.
        self._by_edit: OrderedDict[int, set[str]] = OrderedDict()

    def add(self, change: dict[str, Any]) -> None:
        moment = _seconds(change["meta"]["dt"])
        self.until = max(self.until, moment)
        revision = change["revision"]
        if change.get("wiki_id") == WIKI and moment - _seconds(revision["rev_dt"]) <= TAGS_WITHIN_S:
            names = {tag["tag_name"] for tag in change["tags"]}
            self._by_edit.setdefault(int(revision["rev_id"]), set()).update(names)
            if len(self._by_edit) > MAX_REMEMBERED_EDITS:
                self._by_edit.popitem(last=False)

    def take(self, revision: int) -> set[str]:
        return self._by_edit.pop(revision, set())


class WikipediaSource(EventSource):
    def __init__(
        self,
        cfg: WikipediaConfig,
        event_model: type[BaseEvent],
        report: Report,
        open_stream: Callable[[str, str], Any] | None = None,
        last_scored: float | None = None,
    ) -> None:
        self.cfg = cfg
        self._event_model = event_model
        self._report = report
        self._open = open_stream or self._connect
        self._undone = UndoneEdits()
        self._tags = Tags()
        # Edits that wait for their tags: when they arrived here, until when tags count, and the edit.
        self._held: deque[tuple[float, float, dict[str, Any]]] = deque()
        self._tags_are_late = False
        self._waiting: dict[str, int] = {}  # event id: tries left
        self._reported_at = 0.0
        start = datetime.now(UTC) - timedelta(hours=cfg.history_hours)
        if last_scored is not None:
            start = max(start, datetime.fromtimestamp(last_scored - READ_AGAIN_S, UTC))
        self._last = {EDITS: start, TAGS: start}
        self._logger = structlog.get_logger()

    def _connect(self, stream: str, since: str) -> Any:
        headers = {"User-Agent": self.cfg.user_agent, "Accept": "application/json"}
        request = urllib.request.Request(f"{stream}?since={since}", headers=headers)  # noqa: S310
        return urllib.request.urlopen(request, timeout=READ_TIMEOUT_S)  # noqa: S310

    async def _lines(self, stream: str) -> AsyncIterator[list[bytes]]:
        """Lines in groups, as they arrive. Reading happens in another thread."""
        since = self._last[stream].strftime("%Y-%m-%dT%H:%M:%SZ")
        response = await asyncio.to_thread(self._open, stream, since)
        rest = b""
        try:
            while chunk := await asyncio.to_thread(response.read1, 1 << 18):
                *lines, rest = (rest + chunk).split(b"\n")
                yield lines
        finally:
            response.close()

    def _changes(self, stream: str, lines: list[bytes]) -> Iterator[dict[str, Any]]:
        for line in lines:
            # Most lines are about other wikis. This saves reading them as JSON.
            if WIKI.encode() not in line:
                continue
            try:
                change = json.loads(line)
                moment = datetime.fromisoformat(change["meta"]["dt"])
            except NOT_UNDERSTOOD:
                self._logger.warning("wikipedia_line_not_understood")
                continue
            if change["meta"].get("domain") != "canary":  # Test messages of the operators.
                self._last[stream] = max(self._last[stream], moment)
                yield change

    async def _send_reports(self) -> None:
        if not self._waiting or time.monotonic() - self._reported_at < REPORT_EVERY_S:
            return
        self._reported_at = time.monotonic()
        unknown = set(await self._report(dict.fromkeys(self._waiting, True)))
        self._waiting = {i: n - 1 for i, n in self._waiting.items() if i in unknown and n > 1}

    async def _repeat(self, stream: str) -> AsyncIterator[list[dict[str, Any]]]:
        """Changes in groups. The server ends every connection after a while. Then it goes on where it stopped."""
        wait = 1.0
        while True:
            try:
                async for lines in self._lines(stream):
                    changes = list(self._changes(stream, lines))
                    if changes:
                        wait = 1.0
                    yield changes
            except (OSError, http.client.HTTPException) as ex:
                self._logger.warning("wikipedia_disconnected", error=repr(ex), retry_in_seconds=wait)
            await asyncio.sleep(wait)
            wait = min(60.0, wait * 2)

    async def _read_tags(self) -> None:
        async for changes in self._repeat(TAGS):
            for change in changes:
                try:
                    self._tags.add(change)
                except NOT_UNDERSTOOD as ex:
                    self._logger.warning("wikipedia_tags_not_understood", error=repr(ex))

    def _hold(self, change: dict[str, Any]) -> None:
        try:
            if _is_article(change):
                tags_until = _seconds(change["revision"]["rev_dt"]) + TAGS_WITHIN_S
                self._held.append((time.monotonic(), tags_until, change))
        except NOT_UNDERSTOOD as ex:
            self._logger.warning("wikipedia_edit_not_understood", error=repr(ex))

    def _ready(self) -> Iterator[dict[str, Any]]:
        """Edits whose tags have arrived, or that have waited long enough."""
        while self._held:
            arrived, tags_until, change = self._held[0]
            late = self._tags.until < tags_until
            if late and time.monotonic() - arrived < MAX_WAIT_S:
                return
            if late and not self._tags_are_late:
                self._logger.warning("wikipedia_tags_missing", waited_seconds=MAX_WAIT_S)
            self._tags_are_late = late
            self._held.popleft()
            yield change

    async def stream(self) -> AsyncIterator[BaseEvent]:
        reading = asyncio.create_task(self._read_tags())
        try:
            async for changes in self._repeat(EDITS):
                for change in changes:
                    self._hold(change)
                for change in self._ready():
                    try:
                        fields = to_fields(change, self._tags.take(int(change["revision"]["rev_id"])))
                        event = None if fields is None else self._event_model(**fields)
                        undone = self._undone.undone_by(change)
                        if event is not None and self._undone.remember(change):
                            undone.append(event.event_id)
                    except NOT_UNDERSTOOD as ex:
                        self._logger.warning("wikipedia_edit_not_understood", error=repr(ex))
                        continue
                    self._waiting.update(dict.fromkeys(undone, REPORT_TRIES))
                    if event is not None:
                        yield event
                await self._send_reports()
        finally:
            reading.cancel()
