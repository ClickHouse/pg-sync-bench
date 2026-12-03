"""Turn one batched destination response into per-order observations."""

from __future__ import annotations

from datetime import datetime, timezone

from pg_sync_bench.model import ITEMS, ItemState, Observation, OrderRow, PendingRow


def as_utc(value):
    if value is None:
        return None
    if not isinstance(value, datetime):
        raise TypeError(f"expected datetime, got {type(value).__name__}")
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def _text(value) -> str:
    if isinstance(value, bytes):
        return value.decode()
    return str(value)


def _int(value) -> int:
    return int(value)


def rows_to_observations(column_names: list[str], rows: list[tuple]) -> dict[int, Observation]:
    index = {name: pos for pos, name in enumerate(column_names)}
    found: dict[int, Observation] = {}
    for row in rows:
        source = _text(row[index["source"]])
        order_id = _int(row[index["order_id"]])
        obs = found.get(order_id)
        if obs is None:
            obs = Observation()
            found[order_id] = obs
        if source == "orders":
            if obs.order is not None:
                obs.duplicate_order = True
                continue
            obs.order = OrderRow(
                writer_id=_int(row[index["writer_id"]]),
                version=_int(row[index["version"]]),
                status=_int(row[index["status"]]),
                customer_id=_int(row[index["customer_id"]]),
                amount=_int(row[index["amount"]]),
                order_ts=as_utc(row[index["order_ts"]]),
                delivered_ts=as_utc(row[index["event_ts"]]),
                payload=_text(row[index["payload"]]),
            )
        elif source == "items":
            item_no = _int(row[index["item_no"]])
            if item_no in obs.items:
                obs.duplicate_item = True
                continue
            obs.items[item_no] = ItemState(
                item_no=item_no,
                version=_int(row[index["version"]]),
                sku=_int(row[index["sku"]]),
                quantity=_int(row[index["quantity"]]),
                price=_int(row[index["price"]]),
                delivery_ts=as_utc(row[index["event_ts"]]),
                payload=_text(row[index["payload"]]),
            )
        elif source == "pending":
            if obs.pending is not None:
                obs.duplicate_pending = True
                continue
            obs.pending = PendingRow(
                writer_id=_int(row[index["writer_id"]]),
                enqueued_ts=as_utc(row[index["event_ts"]]),
                payload=_text(row[index["payload"]]),
            )
        else:
            raise ValueError(f"unknown source {source}")
    for obs in found.values():
        extra = [item_no for item_no in obs.items if item_no not in ITEMS]
        if extra:
            obs.duplicate_item = True
    return found
