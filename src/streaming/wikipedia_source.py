"""Edits of Wikipedia while they happen, and which of them were undone.

Uses the public stream of the Wikimedia Foundation, which needs no account:
https://wikitech.wikimedia.org/wiki/Event_Platform/EventStreams_HTTP_Service

When someone undoes edits, the stream says which ones. So the answers that other use cases need
people for arrive by themselves. An undone edit is not always a bad one: editors also disagree.
"""

from __future__ import annotations

import asyncio
import hashlib
import http.client
import json
import time
import urllib.request
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import structlog

from src.schemas.event_schema import BaseEvent
from src.streaming.sources import EventSource

STREAM = "https://stream.wikimedia.org/v2/stream/mediawiki.page_change.v1"
WIKI = "enwiki"
# The fields that configs/use_cases/wikipedia.yaml has to describe.
NUMBERS = {"added", "removed", "page_size", "edits_before", "account_age"}
CATEGORIES = {"editor_type", "summary", "kind"}
IDS = {"page"}

READ_TIMEOUT_S = 60.0
REPORT_EVERY_S = 5.0
MAX_REMEMBERED_EDITS = 300_000
# An undone edit may still wait to be scored. After this many tries it was never scored.
REPORT_TRIES = 12

# Takes {event id: is it a problem}, and returns the ids that are not known (yet).
Report = Callable[[dict[str, bool]], Awaitable[list[str]]]


@dataclass(frozen=True)
class WikipediaConfig:
    history_hours: float = 6.0
    # Wikimedia asks for a contact here if you read a lot. See their user agent policy.
    user_agent: str = "python-event-stream-client/1.0"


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


def to_fields(change: dict[str, Any]) -> dict[str, Any] | None:
    """An edit of an article by a person, as the fields of the use case. None for everything else."""
    performer, revision = change.get("performer") or {}, change.get("revision") or {}
    before = (change.get("prior_state") or {}).get("revision") or {}
    if not _is_article(change) or performer.get("is_bot") or performer.get("is_system"):
        return None
    if "rev_size" not in before or "rev_size" not in revision:
        return None
    ts = _seconds(revision["rev_dt"])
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
    if revision.get("revert"):
        kind = "undoes others"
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
        "page": str(change["page"]["page_id"]),
    }


class UndoneEdits:
    """Finds out which of the edits seen so far were undone by a later one."""

    def __init__(self) -> None:
        self._seen: OrderedDict[int, tuple[int, str]] = OrderedDict()  # revision: page, editor
        self._by_page: dict[int, list[int]] = {}

    def remember(self, change: dict[str, Any]) -> None:
        revision, page = int(change["revision"]["rev_id"]), int(change["page"]["page_id"])
        if revision in self._seen:
            return
        self._seen[revision] = (page, _editor(change))
        self._by_page.setdefault(page, []).append(revision)
        if len(self._seen) > MAX_REMEMBERED_EDITS:
            old, (old_page, _) = self._seen.popitem(last=False)
            rest = [r for r in self._by_page[old_page] if r != old]
            if rest:
                self._by_page[old_page] = rest
            else:
                del self._by_page[old_page]

    def undone_by(self, change: dict[str, Any]) -> list[str]:
        """Editors who undo their own edits are not counted: they only changed their mind."""
        revert = (change.get("revision") or {}).get("revert")
        if not revert or not _is_article(change):
            return []
        oldest, newest = revert.get("rev_reverted_oldest_id"), revert.get("rev_reverted_newest_id")
        if oldest is None or newest is None:
            return []
        editor = _editor(change)
        return [
            str(r)
            for r in self._by_page.get(int(change["page"]["page_id"]), [])
            if int(oldest) <= r <= int(newest) and self._seen[r][1] != editor
        ]


class WikipediaSource(EventSource):
    def __init__(
        self,
        cfg: WikipediaConfig,
        event_model: type[BaseEvent],
        report: Report,
        open_stream: Callable[[str], Any] | None = None,
    ) -> None:
        self.cfg = cfg
        self._event_model = event_model
        self._report = report
        self._open = open_stream or self._connect
        self._undone = UndoneEdits()
        self._waiting: dict[str, int] = {}  # event id: tries left
        self._reported_at = 0.0
        self._last = datetime.now(UTC) - timedelta(hours=cfg.history_hours)
        self._logger = structlog.get_logger()

    def _connect(self, since: str) -> Any:
        headers = {"User-Agent": self.cfg.user_agent, "Accept": "application/json"}
        request = urllib.request.Request(f"{STREAM}?since={since}", headers=headers)  # noqa: S310
        return urllib.request.urlopen(request, timeout=READ_TIMEOUT_S)  # noqa: S310

    async def _lines(self) -> AsyncIterator[list[bytes]]:
        """Lines in groups, as they arrive. Reading happens in another thread."""
        since = self._last.strftime("%Y-%m-%dT%H:%M:%SZ")
        response = await asyncio.to_thread(self._open, since)
        rest = b""
        try:
            while chunk := await asyncio.to_thread(response.read1, 1 << 18):
                *lines, rest = (rest + chunk).split(b"\n")
                yield lines
        finally:
            response.close()

    def _changes(self, lines: list[bytes]) -> Iterator[dict[str, Any]]:
        for line in lines:
            # Most lines are about other wikis. This saves reading them as JSON.
            if WIKI.encode() not in line:
                continue
            try:
                change = json.loads(line)
                moment = datetime.fromisoformat(change["meta"]["dt"])
            except (ValueError, KeyError, TypeError):
                self._logger.warning("wikipedia_line_not_understood")
                continue
            if change["meta"].get("domain") != "canary":  # Test messages of the operators.
                self._last = max(self._last, moment)
                yield change

    async def _send_reports(self) -> None:
        if not self._waiting or time.monotonic() - self._reported_at < REPORT_EVERY_S:
            return
        self._reported_at = time.monotonic()
        unknown = set(await self._report(dict.fromkeys(self._waiting, True)))
        self._waiting = {i: n - 1 for i, n in self._waiting.items() if i in unknown and n > 1}

    async def stream(self) -> AsyncIterator[BaseEvent]:
        wait = 1.0
        while True:
            try:
                async for lines in self._lines():
                    for change in self._changes(lines):
                        try:
                            fields = to_fields(change)
                            event = None if fields is None else self._event_model(**fields)
                            undone = self._undone.undone_by(change)
                        except (KeyError, TypeError, ValueError) as ex:
                            self._logger.warning("wikipedia_edit_not_understood", error=repr(ex))
                            continue
                        self._waiting.update(dict.fromkeys(undone, REPORT_TRIES))
                        if event is not None:
                            self._undone.remember(change)
                            yield event
                        wait = 1.0
                    await self._send_reports()
                # The server ends every connection after a while. Then it goes on where it stopped.
            except (OSError, http.client.HTTPException) as ex:
                self._logger.warning("wikipedia_disconnected", error=repr(ex), retry_in_seconds=wait)
            await asyncio.sleep(wait)
            wait = min(60.0, wait * 2)
