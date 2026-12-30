from __future__ import annotations

from typing import Annotated

from pydantic import AliasChoices, BaseModel, Field

from src.schemas.event_schema import Identifier


class EventLabel(BaseModel):
    event_id: Identifier
    # Was it what we look for? The name comes from payments; is_problem reads better elsewhere.
    is_fraud: bool = Field(validation_alias=AliasChoices("is_problem", "is_fraud"))


class FeedbackRequest(BaseModel):
    # A list, because reports from banks arrive as files with many events.
    labels: Annotated[list[EventLabel], Field(min_length=1, max_length=1000)]
