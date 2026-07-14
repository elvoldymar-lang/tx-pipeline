from datetime import datetime, timezone
from decimal import Decimal

from pydantic import BaseModel, Field, field_validator


class Event(BaseModel):
    """A transaction event as it arrives on the wire."""

    id: str = Field(min_length=1, max_length=64)
    user_id: str = Field(min_length=1, max_length=64)
    amount: Decimal = Field(gt=0, max_digits=18, decimal_places=4)
    currency: str
    timestamp: datetime

    @field_validator("amount", mode="before")
    @classmethod
    def reject_float_amounts(cls, v):
        # a JSON-number amount arrives here as a float, already mangled by
        # IEEE-754; require strings so precision survives the trip
        if isinstance(v, float):
            raise ValueError("amount must be a string, JSON numbers lose precision")
        return v

    @field_validator("id", "user_id")
    @classmethod
    def no_nul_bytes(cls, v: str) -> str:
        if "\x00" in v:
            raise ValueError("NUL bytes are not allowed")  # postgres text can't store them
        return v

    @field_validator("currency")
    @classmethod
    def normalize_currency(cls, v: str) -> str:
        v = v.strip().upper()
        # isascii() too: isalpha() alone would let unicode "letters" through
        if len(v) != 3 or not (v.isascii() and v.isalpha()):
            raise ValueError("currency must be a 3-letter code")
        return v

    @field_validator("timestamp")
    @classmethod
    def force_utc(cls, v: datetime) -> datetime:
        # naive timestamps are assumed to be UTC
        if v.tzinfo is None:
            return v.replace(tzinfo=timezone.utc)
        return v
