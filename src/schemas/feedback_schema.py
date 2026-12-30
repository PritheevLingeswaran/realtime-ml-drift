from __future__ import annotations

from typing import Annotated

from pydantic import BaseModel, Field

from src.schemas.event_schema import Identifier


class EventLabel(BaseModel):
    event_id: Identifier
    is_fraud: bool


class FeedbackRequest(BaseModel):
    # A list, because reports from banks arrive as files with many events.
    labels: Annotated[list[EventLabel], Field(min_length=1, max_length=1000)]
