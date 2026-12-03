"""Deterministic order rows from an integer id and a fixed seed."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from pg_sync_bench.model import ITEMS, ItemState, OrderState

EPOCH = datetime(2024, 1, 1, tzinfo=timezone.utc)
NEW_VERSION = 1
DELIVERED_VERSION = 2
STATUS_NEW = 0
STATUS_DELIVERED = 1


def mix(seed: int, order_id: int, salt: int) -> int:
    x = (seed * 0x9E3779B185EBCA87) ^ (order_id * 0xBF58476D1CE4E5B9) ^ (salt * 0x94D049BB133111EB)
    x &= (1 << 64) - 1
    x ^= x >> 30
    x = (x * 0xBF58476D1CE4E5B9) & ((1 << 64) - 1)
    x ^= x >> 27
    x = (x * 0x94D049BB133111EB) & ((1 << 64) - 1)
    x ^= x >> 31
    return x


def payload(seed: int, order_id: int, salt: int, width: int) -> str:
    if width < 1:
        raise ValueError("payload width must be >= 1")
    block = f"{mix(seed, order_id, salt):016x}"
    return (block * ((width + 15) // 16))[:width]


def _ts(seed: int, order_id: int, salt: int) -> datetime:
    offset_us = mix(seed, order_id, salt) % (86_400 * 1_000_000)
    return EPOCH + timedelta(microseconds=offset_us)


def new_order_state(
    seed: int,
    order_id: int,
    writer_id: int,
    payload_width: int = 64,
) -> OrderState:
    order_ts = _ts(seed, order_id, 1)
    enqueued_ts = _ts(seed, order_id, 2)
    items = []
    for item_no in ITEMS:
        items.append(
            ItemState(
                item_no=item_no,
                version=NEW_VERSION,
                sku=(mix(seed, order_id, 10 + item_no) % 1_000_000) + 1,
                quantity=(mix(seed, order_id, 20 + item_no) % 5) + 1,
                price=(mix(seed, order_id, 30 + item_no) % 9_900) + 100,
                delivery_ts=None,
                payload=payload(seed, order_id, 40 + item_no, payload_width),
            )
        )
    return OrderState(
        order_id=order_id,
        writer_id=writer_id,
        version=NEW_VERSION,
        status=STATUS_NEW,
        customer_id=(mix(seed, order_id, 3) % 100_000) + 1,
        amount=(mix(seed, order_id, 4) % 10_000) + 100,
        order_ts=order_ts,
        delivered_ts=None,
        payload=payload(seed, order_id, 5, payload_width),
        items=(items[0], items[1], items[2]),
        pending_payload=payload(seed, order_id, 6, payload_width),
        enqueued_ts=enqueued_ts,
    )


def delivered_state(state: OrderState) -> OrderState:
    delivery_ts = state.order_ts + timedelta(days=1)
    items = tuple(
        ItemState(
            item_no=item.item_no,
            version=DELIVERED_VERSION,
            sku=item.sku,
            quantity=item.quantity,
            price=item.price,
            delivery_ts=delivery_ts,
            payload=item.payload,
        )
        for item in state.items
    )
    return OrderState(
        order_id=state.order_id,
        writer_id=state.writer_id,
        version=DELIVERED_VERSION,
        status=STATUS_DELIVERED,
        customer_id=state.customer_id,
        amount=state.amount,
        order_ts=state.order_ts,
        delivered_ts=delivery_ts,
        payload=state.payload,
        items=(items[0], items[1], items[2]),
        pending_payload=state.pending_payload,
        enqueued_ts=state.enqueued_ts,
    )
