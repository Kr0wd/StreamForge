from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

EventType = Literal["page_view", "product_view", "add_to_cart", "checkout", "purchase"]


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: UUID
    event_type: EventType
    user_id: str = Field(min_length=1)
    session_id: str = Field(min_length=1)
    ts: datetime  # must be timezone-aware
    page: str = Field(min_length=1)
    props: dict[str, Any] = Field(default_factory=dict)


def parse_event(raw: bytes | str) -> Event:
    """Validate a raw Kafka message. Raises ValueError (pydantic.ValidationError subclasses it) on bad input."""
    e = Event.model_validate_json(raw)
    if e.ts.tzinfo is None:
        raise ValueError("ts must include a timezone")
    return e
