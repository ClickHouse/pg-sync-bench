"""Shared row, observation, and result types."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime


ITEMS = (1, 2, 3)
ROWS_PER_COMMIT = 5


@dataclass(frozen=True)
class ItemState:
    item_no: int
    version: int
    sku: int
    quantity: int
    price: int
    delivery_ts: datetime | None
    payload: str


@dataclass(frozen=True)
class OrderState:
    """Expected Postgres state for one order, either just inserted or delivered."""

    order_id: int
    writer_id: int
    version: int
    status: int
    customer_id: int
    amount: int
    order_ts: datetime
    delivered_ts: datetime | None
    payload: str
    items: tuple[ItemState, ItemState, ItemState]
    pending_payload: str
    enqueued_ts: datetime

    def item(self, item_no: int) -> ItemState:
        for item in self.items:
            if item.item_no == item_no:
                return item
        raise KeyError(item_no)


@dataclass(frozen=True)
class OrderRow:
    writer_id: int
    version: int
    status: int
    customer_id: int
    amount: int
    order_ts: datetime
    delivered_ts: datetime | None
    payload: str


@dataclass(frozen=True)
class PendingRow:
    writer_id: int
    enqueued_ts: datetime
    payload: str


@dataclass
class Observation:
    """One destination response for a single order id."""

    order: OrderRow | None = None
    items: dict[int, ItemState] = field(default_factory=dict)
    pending: PendingRow | None = None
    duplicate_order: bool = False
    duplicate_item: bool = False
    duplicate_pending: bool = False


@dataclass(frozen=True)
class ClassResult:
    kind: str
    update_visible: bool = False
    delete_visible: bool = False


@dataclass(frozen=True)
class PollRecord:
    start: float
    end: float
    kind: str
    update_visible: bool
    delete_visible: bool
    error: str | None = None

    @property
    def query_s(self) -> float:
        return self.end - self.start


@dataclass(frozen=True)
class Visibility:
    """Commit acknowledgement to the first correct response, on one monotonic clock."""

    latency_s: float | None
    interval_low_s: float | None
    interval_high_s: float | None
    interval_kind: str
    partial_seen: bool
    timeout: bool
    unexpected: int
    errors: int
    update_latency_s: float | None
    delete_latency_s: float | None
