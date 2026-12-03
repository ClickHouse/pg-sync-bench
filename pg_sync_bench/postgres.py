"""Postgres source: schema, seed, the two transactions, and run counters."""

from __future__ import annotations

import time
from dataclasses import dataclass

import psycopg

from pg_sync_bench.generate import new_order_state
from pg_sync_bench.ids import probe_delivery_bounds, writer_seed_span
from pg_sync_bench.model import OrderState

ORDERS_DDL = """
CREATE TABLE IF NOT EXISTS orders (
    id BIGINT PRIMARY KEY,
    writer_id INTEGER NOT NULL,
    version INTEGER NOT NULL,
    status SMALLINT NOT NULL,
    customer_id INTEGER NOT NULL,
    amount INTEGER NOT NULL,
    order_ts TIMESTAMPTZ NOT NULL,
    delivered_ts TIMESTAMPTZ,
    payload TEXT NOT NULL
)
"""

ITEMS_DDL = """
CREATE TABLE IF NOT EXISTS order_items (
    order_id BIGINT NOT NULL,
    item_no SMALLINT NOT NULL,
    version INTEGER NOT NULL,
    sku INTEGER NOT NULL,
    quantity SMALLINT NOT NULL,
    price INTEGER NOT NULL,
    delivery_ts TIMESTAMPTZ,
    payload TEXT NOT NULL,
    PRIMARY KEY (order_id, item_no)
)
"""

PENDING_DDL = """
CREATE TABLE IF NOT EXISTS pending_orders (
    order_id BIGINT PRIMARY KEY,
    writer_id INTEGER NOT NULL,
    enqueued_ts TIMESTAMPTZ NOT NULL,
    payload TEXT NOT NULL
)
"""


@dataclass(frozen=True)
class Checksum:
    orders: int
    order_versions: int
    order_statuses: int
    order_amounts: int
    items: int
    item_versions: int
    item_skus: int
    pending: int


def connect(host: str, port: int, user: str, password: str, database: str, sslmode: str):
    return psycopg.connect(
        host=host,
        port=port,
        user=user,
        password=password,
        dbname=database,
        sslmode=sslmode,
        application_name="pg-sync-bench",
        connect_timeout=15,
        autocommit=True,
    )


def server_facts(conn) -> dict:
    version = conn.execute("SELECT version()").fetchone()[0]
    wal_level = conn.execute("SHOW wal_level").fetchone()[0]
    return {"version": version, "wal_level": wal_level}


def clock_epoch(conn) -> float:
    row = conn.execute("SELECT EXTRACT(EPOCH FROM clock_timestamp())").fetchone()
    return float(row[0])


def ensure_schema(conn) -> None:
    conn.execute(ORDERS_DDL)
    conn.execute(ITEMS_DDL)
    conn.execute(PENDING_DDL)


def truncate(conn) -> None:
    conn.execute("TRUNCATE orders, order_items, pending_orders")


def seed_counts(conn, start: int, end: int) -> tuple[int, int, int]:
    orders = conn.execute(
        "SELECT count(*) FROM orders WHERE id >= %s AND id < %s",
        (start, end),
    ).fetchone()[0]
    items = conn.execute(
        "SELECT count(*) FROM order_items WHERE order_id >= %s AND order_id < %s",
        (start, end),
    ).fetchone()[0]
    pending = conn.execute(
        "SELECT count(*) FROM pending_orders WHERE order_id >= %s AND order_id < %s",
        (start, end),
    ).fetchone()[0]
    return int(orders), int(items), int(pending)


def iter_seed_states(seed: int, seed_orders: int, probe_reserve: int, writers: int, payload_width: int):
    for writer_id in range(writers):
        start, end = writer_seed_span(writer_id, writers, seed_orders)
        for order_id in range(start, end):
            yield new_order_state(seed, order_id, writer_id, payload_width)
    start, end = probe_delivery_bounds(seed_orders, probe_reserve)
    for order_id in range(start, end):
        yield new_order_state(seed, order_id, -1, payload_width)


def load_seed(conn, state_factory) -> int:
    """Insert undelivered orders. state_factory() must return a fresh iterator.

    Postgres allows one COPY at a time, so the three tables are loaded in passes.
    """

    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            count = 0
            with cur.copy(
                "COPY orders (id, writer_id, version, status, customer_id, amount, "
                "order_ts, delivered_ts, payload) FROM STDIN"
            ) as copy_orders:
                for state in state_factory():
                    copy_orders.write_row(
                        (
                            state.order_id,
                            state.writer_id,
                            state.version,
                            state.status,
                            state.customer_id,
                            state.amount,
                            state.order_ts,
                            state.delivered_ts,
                            state.payload,
                        )
                    )
                    count += 1
            with cur.copy(
                "COPY order_items (order_id, item_no, version, sku, quantity, price, "
                "delivery_ts, payload) FROM STDIN"
            ) as copy_items:
                for state in state_factory():
                    for item in state.items:
                        copy_items.write_row(
                            (
                                state.order_id,
                                item.item_no,
                                item.version,
                                item.sku,
                                item.quantity,
                                item.price,
                                item.delivery_ts,
                                item.payload,
                            )
                        )
            with cur.copy(
                "COPY pending_orders (order_id, writer_id, enqueued_ts, payload) FROM STDIN"
            ) as copy_pending:
                for state in state_factory():
                    copy_pending.write_row(
                        (
                            state.order_id,
                            state.writer_id,
                            state.enqueued_ts,
                            state.pending_payload,
                        )
                    )
        conn.commit()
        return count
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.autocommit = True


def commit_new_order(conn, state: OrderState) -> float:
    conn.autocommit = False
    try:
        conn.execute(
            "INSERT INTO orders "
            "(id, writer_id, version, status, customer_id, amount, order_ts, delivered_ts, payload) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                state.order_id,
                state.writer_id,
                state.version,
                state.status,
                state.customer_id,
                state.amount,
                state.order_ts,
                state.delivered_ts,
                state.payload,
            ),
        )
        for item in state.items:
            conn.execute(
                "INSERT INTO order_items "
                "(order_id, item_no, version, sku, quantity, price, delivery_ts, payload) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                (
                    state.order_id,
                    item.item_no,
                    item.version,
                    item.sku,
                    item.quantity,
                    item.price,
                    item.delivery_ts,
                    item.payload,
                ),
            )
        conn.execute(
            "INSERT INTO pending_orders (order_id, writer_id, enqueued_ts, payload) "
            "VALUES (%s, %s, %s, %s)",
            (state.order_id, state.writer_id, state.enqueued_ts, state.pending_payload),
        )
        started = time.perf_counter()
        conn.commit()
        return time.perf_counter() - started
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.autocommit = True


def commit_delivery(conn, state: OrderState) -> float:
    delivered = state
    conn.autocommit = False
    try:
        updated = conn.execute(
            "UPDATE orders SET version = %s, status = %s, delivered_ts = %s "
            "WHERE id = %s AND version = 1 AND status = 0",
            (delivered.version, delivered.status, delivered.delivered_ts, delivered.order_id),
        )
        if updated.rowcount != 1:
            raise RuntimeError(f"delivery missed order {delivered.order_id}")
        for item in delivered.items:
            item_updated = conn.execute(
                "UPDATE order_items SET version = %s, delivery_ts = %s "
                "WHERE order_id = %s AND item_no = %s AND version = 1",
                (item.version, item.delivery_ts, delivered.order_id, item.item_no),
            )
            if item_updated.rowcount != 1:
                raise RuntimeError(f"delivery missed item {delivered.order_id}/{item.item_no}")
        deleted = conn.execute(
            "DELETE FROM pending_orders WHERE order_id = %s",
            (delivered.order_id,),
        )
        if deleted.rowcount != 1:
            raise RuntimeError(f"delivery missed pending {delivered.order_id}")
        started = time.perf_counter()
        conn.commit()
        return time.perf_counter() - started
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.autocommit = True


def rollback_new_order(conn, state: OrderState) -> None:
    conn.autocommit = False
    try:
        conn.execute(
            "INSERT INTO orders "
            "(id, writer_id, version, status, customer_id, amount, order_ts, delivered_ts, payload) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)",
            (
                state.order_id,
                state.writer_id,
                state.version,
                state.status,
                state.customer_id,
                state.amount,
                state.order_ts,
                state.delivered_ts,
                state.payload,
            ),
        )
        conn.rollback()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.autocommit = True


def order_exists(conn, order_id: int) -> bool:
    row = conn.execute("SELECT 1 FROM orders WHERE id = %s", (order_id,)).fetchone()
    return row is not None


def checksum(conn, start: int, end: int) -> Checksum:
    orders = conn.execute(
        "SELECT count(*), coalesce(sum(version), 0), coalesce(sum(status), 0), "
        "coalesce(sum(amount), 0) FROM orders WHERE id >= %s AND id < %s",
        (start, end),
    ).fetchone()
    items = conn.execute(
        "SELECT count(*), coalesce(sum(version), 0), coalesce(sum(sku), 0) "
        "FROM order_items WHERE order_id >= %s AND order_id < %s",
        (start, end),
    ).fetchone()
    pending = conn.execute(
        "SELECT count(*) FROM pending_orders WHERE order_id >= %s AND order_id < %s",
        (start, end),
    ).fetchone()
    return Checksum(
        orders=int(orders[0]),
        order_versions=int(orders[1]),
        order_statuses=int(orders[2]),
        order_amounts=int(orders[3]),
        items=int(items[0]),
        item_versions=int(items[1]),
        item_skus=int(items[2]),
        pending=int(pending[0]),
    )


def wal_snapshot(conn) -> dict | None:
    try:
        row = conn.execute(
            "SELECT wal_bytes::text, wal_records::text FROM pg_stat_wal"
        ).fetchone()
    except psycopg.Error:
        conn.rollback()
        return None
    if row is None:
        return None
    return {"wal_bytes": int(row[0]), "wal_records": int(row[1])}
