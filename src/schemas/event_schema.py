from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, Field

# Length limits stop oversized values from filling memory, snapshots and logs.
Identifier = Annotated[str, Field(min_length=1, max_length=256)]
Label = Annotated[str, Field(min_length=1, max_length=128)]


class Event(BaseModel):
    event_id: Identifier = Field(..., description="Unique event id (stable for replay)")
    ts: float = Field(..., ge=0, allow_inf_nan=False, description="Unix timestamp (seconds)")
    entity_id: Identifier = Field(..., description="Entity key (e.g., user/account/device)")

    # Domain-like fields (transaction/log style)
    # Infinity or huge values would corrupt the running sums of the entity's window.
    amount: float = Field(..., ge=0, le=1e12, allow_inf_nan=False)
    merchant_id: Identifier
    merchant_category: Label
    country: Label
    channel: Literal["web", "mobile", "pos"]
    device_type: Literal["ios", "android", "desktop", "unknown"] = "unknown"

    # Optional: used by generator/eval to know ground-truth drift intervals
    drift_tag: str | None = Field(
        default=None, max_length=64, description="Generator label for evaluation only"
    )
