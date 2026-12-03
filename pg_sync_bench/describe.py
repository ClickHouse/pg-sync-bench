"""Text used in the results so the reduced schema travels with the numbers."""

SCHEMA_AND_MIX = """\
Reduced schema. Three logged tables, no foreign keys.

orders (id bigint primary key, writer_id int, version int, status smallint,
customer_id int, amount int, order_ts timestamptz, delivered_ts timestamptz,
payload text). status 0 is undelivered and 1 is delivered. A new order is
version 1. Delivery sets version 2, status 1, and a delivery timestamp that is
exactly one day after order_ts.

order_items (order_id bigint, item_no smallint, version int, sku int,
quantity smallint, price int, delivery_ts timestamptz, payload text,
primary key (order_id, item_no)). Each order has items 1, 2, and 3. Delivery
sets version 2 and the same delivery timestamp on all three items.

pending_orders (order_id bigint primary key, writer_id int,
enqueued_ts timestamptz, payload text). New-Order inserts one row. Delivery
deletes it.

Payloads are 64 hexadecimal characters. Every column is a pure
function of (seed, order_id, item_no), so a probe knows the expected values
without reading them back from Postgres.

Transaction mix. Both commits change five rows. New-Order inserts one order,
three items, and one pending row. Delivery updates the order, updates its
three items, and deletes the pending row. Mixed mode runs ten New-Order
commits per Delivery. Each writer delivers the oldest still-pending order in
its own seed range, then the oldest order it inserted during the run, and
never touches another writer's keys or the probe range. Insert-only mode runs
New-Order only. Probe orders sit in a reserved id range and are counted in the
offered rate.
"""
