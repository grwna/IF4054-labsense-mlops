from datetime import datetime, timezone
import hashlib
import math
from typing import Annotated, Any
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, PlainSerializer, field_validator


def require_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("datetime must be timezone-aware")
    return value.astimezone(timezone.utc)


UtcDatetime = Annotated[
    datetime,
    AfterValidator(require_utc),
    PlainSerializer(
        lambda dt: dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
        return_type=str,
        when_used="json",
    ),
]


def build_event_id(moteid: int, epoch: int, event_time: datetime | str) -> str:
    ts = event_time.isoformat() if isinstance(event_time, datetime) else str(event_time)
    raw = f"{moteid}|{epoch}|{ts}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


class SensorReadingContract(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_time: UtcDatetime
    send_time: UtcDatetime
    epoch: int = Field(ge=0)
    moteid: int = Field(ge=1, le=54)
    temperature: float
    humidity: float
    light: float
    voltage: float
    event_id: str | None = None

    @field_validator("temperature", "humidity", "light", "voltage")
    @classmethod
    def check_finite(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("must be a finite number")
        return value

    def resolved_event_id(self) -> str:
        if self.event_id:
            return self.event_id
        return build_event_id(self.moteid, self.epoch, self.event_time)


class DLQEnvelope(BaseModel):
    raw_payload: str
    reason: str
    errors: list[dict[str, Any]] = Field(default_factory=list)
    topic: str
    partition: int
    offset: int
    ingest_time: UtcDatetime
