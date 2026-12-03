"""Classify a destination response and derive visibility from poll timestamps."""

from __future__ import annotations

from datetime import datetime

from pg_sync_bench.model import (
    ITEMS,
    ClassResult,
    ItemState,
    Observation,
    OrderRow,
    OrderState,
    PendingRow,
    PollRecord,
    Visibility,
)

_ABSENT = "absent"
_OLD = "old"
_PARTIAL = "partial"
_COMPLETE = "complete"
_VISIBLE = "visible"
_UNEXPECTED = "unexpected"
_ERROR = "error"


def _ts_eq(left: datetime | None, right: datetime | None) -> bool:
    if left is None or right is None:
        return left is None and right is None
    return abs((left - right).total_seconds()) < 1e-6


def _order_eq(row: OrderRow, state: OrderState) -> bool:
    return (
        row.writer_id == state.writer_id
        and row.version == state.version
        and row.status == state.status
        and row.customer_id == state.customer_id
        and row.amount == state.amount
        and _ts_eq(row.order_ts, state.order_ts)
        and _ts_eq(row.delivered_ts, state.delivered_ts)
        and row.payload == state.payload
    )


def _item_eq(row: ItemState, state: ItemState) -> bool:
    return (
        row.item_no == state.item_no
        and row.version == state.version
        and row.sku == state.sku
        and row.quantity == state.quantity
        and row.price == state.price
        and _ts_eq(row.delivery_ts, state.delivery_ts)
        and row.payload == state.payload
    )


def _pending_eq(row: PendingRow, state: OrderState) -> bool:
    return (
        row.writer_id == state.writer_id
        and _ts_eq(row.enqueued_ts, state.enqueued_ts)
        and row.payload == state.pending_payload
    )


def _empty(obs: Observation) -> bool:
    return obs.order is None and not obs.items and obs.pending is None


def _duplicates(obs: Observation) -> bool:
    return obs.duplicate_order or obs.duplicate_item or obs.duplicate_pending


def _delivery_fields_legal(obs: Observation, old: OrderState, new: OrderState) -> bool:
    if _duplicates(obs):
        return False
    if _empty(obs):
        return True
    row = obs.order
    if row is not None:
        if row.writer_id != old.writer_id or row.customer_id != old.customer_id:
            return False
        if row.amount != old.amount or row.payload != old.payload:
            return False
        if not _ts_eq(row.order_ts, old.order_ts):
            return False
        if row.version not in (old.version, new.version):
            return False
        if row.status not in (old.status, new.status):
            return False
        if not (_ts_eq(row.delivered_ts, old.delivered_ts) or _ts_eq(row.delivered_ts, new.delivered_ts)):
            return False
    for item_no, item in obs.items.items():
        if item_no not in ITEMS:
            return False
        old_item = old.item(item_no)
        new_item = new.item(item_no)
        if item.sku != old_item.sku or item.quantity != old_item.quantity or item.price != old_item.price:
            return False
        if item.payload != old_item.payload:
            return False
        if item.version not in (old_item.version, new_item.version):
            return False
        if not (
            _ts_eq(item.delivery_ts, old_item.delivery_ts) or _ts_eq(item.delivery_ts, new_item.delivery_ts)
        ):
            return False
    if obs.pending is not None and not _pending_eq(obs.pending, old):
        return False
    return True


def _matches_old(obs: Observation, old: OrderState) -> bool:
    if obs.order is None or not _order_eq(obs.order, old):
        return False
    if obs.pending is None or not _pending_eq(obs.pending, old):
        return False
    if set(obs.items) != set(ITEMS):
        return False
    return all(_item_eq(obs.items[item_no], old.item(item_no)) for item_no in ITEMS)


def _updates_visible(obs: Observation, new: OrderState) -> bool:
    if obs.order is None or not _order_eq(obs.order, new):
        return False
    if set(obs.items) != set(ITEMS):
        return False
    return all(_item_eq(obs.items[item_no], new.item(item_no)) for item_no in ITEMS)


def _deletes_visible(obs: Observation) -> bool:
    if obs.pending is not None or obs.order is None:
        return False
    return set(obs.items) == set(ITEMS)


def classify_delivery(obs: Observation, old: OrderState, new: OrderState) -> ClassResult:
    if _duplicates(obs) or not _delivery_fields_legal(obs, old, new):
        return ClassResult(_UNEXPECTED)
    if _empty(obs):
        return ClassResult(_ABSENT)
    if _matches_old(obs, old):
        return ClassResult(_OLD)
    update = _updates_visible(obs, new)
    delete = _deletes_visible(obs)
    if update and delete:
        return ClassResult(_COMPLETE, update_visible=True, delete_visible=True)
    return ClassResult(_PARTIAL, update_visible=update, delete_visible=delete)


def classify_new_order(obs: Observation, expected: OrderState) -> ClassResult:
    if _duplicates(obs):
        return ClassResult(_UNEXPECTED)
    if _empty(obs):
        return ClassResult(_ABSENT)
    if obs.order is not None and not _order_eq(obs.order, expected):
        return ClassResult(_UNEXPECTED)
    for item_no, item in obs.items.items():
        if item_no not in ITEMS or not _item_eq(item, expected.item(item_no)):
            return ClassResult(_UNEXPECTED)
    if obs.pending is not None and not _pending_eq(obs.pending, expected):
        return ClassResult(_UNEXPECTED)
    complete = (
        obs.order is not None
        and obs.pending is not None
        and set(obs.items) == set(ITEMS)
    )
    if complete:
        return ClassResult(_VISIBLE)
    return ClassResult(_PARTIAL)


def qualifying_kind(operation: str) -> str:
    if operation == "new_order":
        return _VISIBLE
    if operation == "delivery":
        return _COMPLETE
    raise ValueError(f"unknown operation {operation}")


def visibility_from_polls(
    commit_ack: float,
    polls: list[PollRecord],
    operation: str,
    timed_out: bool,
    timeout_s: float = float("inf"),
) -> Visibility:
    """Map poll timestamps to the shared visibility metric.

    The latency is the first qualifying response end minus commit acknowledgement.
    When an earlier poll returned a real stale state, the interval is that poll's
    start through the qualifying response end. When the first real response is
    already correct, only the upper bound is known. Errors are not stale reads.
    """

    want = qualifying_kind(operation)
    deadline = commit_ack + timeout_s
    partial_seen = False
    unexpected = 0
    errors = 0
    last_stale_start: float | None = None
    correct_end: float | None = None
    update_at: float | None = None
    delete_at: float | None = None
    for poll in polls:
        if poll.end > deadline:
            continue
        if poll.error or poll.kind == _ERROR:
            errors += 1
            continue
        if poll.kind == _PARTIAL:
            partial_seen = True
        if poll.kind == _UNEXPECTED:
            unexpected += 1
        if operation == "delivery":
            if poll.update_visible and update_at is None:
                update_at = poll.end
            if poll.delete_visible and delete_at is None:
                delete_at = poll.end
        if poll.kind == want and correct_end is None:
            correct_end = poll.end
            break
        if poll.kind in {_OLD, _PARTIAL, _ABSENT, _VISIBLE}:
            last_stale_start = poll.start
    latency = None if correct_end is None else correct_end - commit_ack
    if correct_end is None:
        interval_kind = "timeout" if timed_out else "incomplete"
        low = None
        high = None
    elif last_stale_start is None:
        interval_kind = "upper"
        low = None
        high = correct_end - commit_ack
    else:
        interval_kind = "bounded"
        low = last_stale_start - commit_ack
        high = correct_end - commit_ack
    return Visibility(
        latency_s=latency,
        interval_low_s=low,
        interval_high_s=high,
        interval_kind=interval_kind,
        partial_seen=partial_seen,
        timeout=timed_out and correct_end is None,
        unexpected=unexpected,
        errors=errors,
        update_latency_s=None if update_at is None else update_at - commit_ack,
        delete_latency_s=None if delete_at is None else delete_at - commit_ack,
    )
