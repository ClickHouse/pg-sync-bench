"""Read current order state back from Postgres for the smoke check."""

from __future__ import annotations

from pg_sync_bench.model import ITEMS, ItemState, Observation, OrderRow, PendingRow


def fetch(conn, order_ids: list[int]) -> dict[int, Observation]:
    if not order_ids:
        return {}
    found = {order_id: Observation() for order_id in order_ids}
    orders = conn.execute(
        "SELECT id, writer_id, version, status, customer_id, amount, order_ts, "
        "delivered_ts, payload FROM orders WHERE id = ANY(%s)",
        (order_ids,),
    ).fetchall()
    for row in orders:
        obs = found[int(row[0])]
        obs.order = OrderRow(
            writer_id=int(row[1]),
            version=int(row[2]),
            status=int(row[3]),
            customer_id=int(row[4]),
            amount=int(row[5]),
            order_ts=row[6],
            delivered_ts=row[7],
            payload=row[8],
        )
    items = conn.execute(
        "SELECT order_id, item_no, version, sku, quantity, price, delivery_ts, payload "
        "FROM order_items WHERE order_id = ANY(%s)",
        (order_ids,),
    ).fetchall()
    for row in items:
        obs = found[int(row[0])]
        item_no = int(row[1])
        if item_no in obs.items or item_no not in ITEMS:
            obs.duplicate_item = True
        obs.items[item_no] = ItemState(
            item_no=item_no,
            version=int(row[2]),
            sku=int(row[3]),
            quantity=int(row[4]),
            price=int(row[5]),
            delivery_ts=row[6],
            payload=row[7],
        )
    pending = conn.execute(
        "SELECT order_id, writer_id, enqueued_ts, payload "
        "FROM pending_orders WHERE order_id = ANY(%s)",
        (order_ids,),
    ).fetchall()
    for row in pending:
        obs = found[int(row[0])]
        if obs.pending is not None:
            obs.duplicate_pending = True
            continue
        obs.pending = PendingRow(
            writer_id=int(row[1]),
            enqueued_ts=row[2],
            payload=row[3],
        )
    return found
