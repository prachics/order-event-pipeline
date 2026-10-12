"""What each event's payload must hold. A consumer checks it before applying any
effect: an event that fails is parked, and nothing in the database changes."""

from __future__ import annotations

from pydantic import BaseModel, ConfigDict, Field, ValidationError, model_validator

from orderflow.orders.service import (
    MAX_LINES,
    MAX_QUANTITY,
    MAX_TOTAL_CENTS,
    MAX_UNIT_PRICE_CENTS,
    SKU,
)

ORDER_ID = r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$"


class Invalid(Exception):
    """The payload is not what its event type promises."""


class _Payload(BaseModel):
    # Strict: a quantity of "2" is not 2. Fields an event carries for others are ignored.
    model_config = ConfigDict(strict=True, extra="ignore")
    order_id: str = Field(pattern=ORDER_ID)


class Line(BaseModel):
    model_config = ConfigDict(strict=True, extra="ignore")
    sku: str = Field(pattern=SKU)
    quantity: int = Field(ge=1, le=MAX_QUANTITY)


class PricedLine(Line):
    unit_price_cents: int = Field(ge=1, le=MAX_UNIT_PRICE_CENTS)


class _Lines(_Payload):
    # Bounded by what an order can add up to, which also keeps it inside BIGINT.
    total_cents: int = Field(ge=1, le=MAX_TOTAL_CENTS)

    @model_validator(mode="after")
    def _one_line_per_sku(self):
        skus = [line.sku for line in self.items]            # type: ignore[attr-defined]
        if len(set(skus)) != len(skus):
            raise ValueError("each sku may appear once")
        return self


class OrderPlaced(_Lines):
    items: list[PricedLine] = Field(min_length=1, max_length=MAX_LINES)

    @model_validator(mode="after")
    def _total_is_the_lines(self):
        if self.total_cents != sum(i.quantity * i.unit_price_cents for i in self.items):
            raise ValueError("total_cents is not the sum of the lines")
        return self


class StockReserved(_Lines):
    items: list[Line] = Field(min_length=1, max_length=MAX_LINES)


class _Because(_Payload):
    reason: str = Field(min_length=1, max_length=1000)


class _Settled(_Payload):
    reason: str | None = None


class PaymentCaptured(_Payload):
    amount_cents: int = Field(ge=1, le=MAX_TOTAL_CENTS)


PAYLOADS: dict[str, type[_Payload]] = {
    "OrderPlaced": OrderPlaced,
    "OrderConfirmed": _Settled,
    "OrderCancelled": _Settled,
    "StockReserved": StockReserved,
    "StockRejected": _Because,
    "PaymentCaptured": PaymentCaptured,
    "PaymentDeclined": _Because,
}


def check(event_type: str, payload: dict) -> dict:
    """The payload as `event_type` promises it, with only the fields that type has;
    Invalid if it does not hold. A NUL character anywhere is refused too: Postgres
    stores no text with one."""
    if _holds_nul(payload):
        raise Invalid(f"{event_type}: a NUL character, which no text field may hold")
    try:
        return PAYLOADS[event_type].model_validate(payload).model_dump()
    except ValidationError as exc:
        problems = "; ".join(f"{'.'.join(str(p) for p in e['loc']) or 'payload'}: {e['msg']}"
                             for e in exc.errors())
        raise Invalid(f"{event_type}: {problems}") from None


def _holds_nul(value: object) -> bool:
    stack = [value]
    while stack:
        item = stack.pop()
        if isinstance(item, str):
            if "\x00" in item:
                return True
        elif isinstance(item, dict):
            stack += [*item.keys(), *item.values()]
        elif isinstance(item, list):
            stack += item
    return False
