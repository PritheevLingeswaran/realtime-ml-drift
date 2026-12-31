from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field


class Alert(BaseModel):
    alert_id: str
    ts: float
    entity_id: str
    event_id: str
    score: float = Field(..., ge=0.0, le=1.0)
    threshold: float = Field(..., ge=0.0, le=1.0)
    severity: Literal["low", "medium", "high", "critical"]
    reason: str
    # The same reasons one by one, most important first, see src/models/explain.py.
    reasons: list[dict[str, Any]] = Field(default_factory=list)
    # false: nobody can say whether it was a real problem, so the dashboard does not ask.
    learn: bool = True
    # What someone said about it later: True for a real problem, None if nobody has.
    confirmed: bool | None = None
    drift_state: dict[str, Any] = Field(default_factory=dict)
    metadata: dict[str, Any] | None = None
