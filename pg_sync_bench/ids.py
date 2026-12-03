"""Disjoint integer id ranges for seed data, writers, probes, and smoke rows."""

from __future__ import annotations

INSERT_STRIDE = 1_000_000_000
PROBE_NEW_BASE = 8_000_000_000_000
SMOKE_NEW_ORDER = 7_000_000_000_001
SMOKE_ROLLBACK = 7_000_000_000_002


def writer_seed_span(writer_id: int, writers: int, seed_orders: int) -> tuple[int, int]:
    """Return [start, end) of background seed ids owned by this writer.

    Spans partition 1..seed_orders inclusive. A writer may receive an empty span
    when seed_orders < writers.
    """

    if writers < 1:
        raise ValueError("writers must be >= 1")
    if seed_orders < 0:
        raise ValueError("seed_orders must be >= 0")
    if not 0 <= writer_id < writers:
        raise ValueError(f"writer_id {writer_id} outside 0..{writers - 1}")
    base, rem = divmod(seed_orders, writers)
    if writer_id < rem:
        count = base + 1
        start = 1 + writer_id * count
    else:
        start = 1 + rem * (base + 1) + (writer_id - rem) * base
        count = base
    return start, start + count


def probe_delivery_bounds(seed_orders: int, probe_reserve: int) -> tuple[int, int]:
    """Return [start, end) of delivery-probe seed ids. Empty when reserve is 0."""

    if seed_orders < 0 or probe_reserve < 0:
        raise ValueError("seed sizes must be >= 0")
    start = seed_orders + 1
    return start, start + probe_reserve


def writer_insert_base(writer_id: int) -> int:
    if writer_id < 0:
        raise ValueError("writer_id must be >= 0")
    return INSERT_STRIDE * (writer_id + 1)


def probe_new_order_id(index: int) -> int:
    if index < 0:
        raise ValueError("index must be >= 0")
    return PROBE_NEW_BASE + index + 1


def assert_capacity(writers: int, commits_per_writer: int) -> None:
    if commits_per_writer >= INSERT_STRIDE:
        raise ValueError(
            f"run would allocate {commits_per_writer} ids per writer, "
            f"which collides with the next writer stride ({INSERT_STRIDE})"
        )
    if writers < 1:
        raise ValueError("writers must be >= 1")
