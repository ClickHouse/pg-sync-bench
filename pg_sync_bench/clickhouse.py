"""ClickHouse read surface for WalShadow destination tables."""

from __future__ import annotations

from pg_sync_bench.decode import rows_to_observations
from pg_sync_bench.model import Observation
from pg_sync_bench.postgres import Checksum
from pg_sync_bench.sqlutil import clickhouse_table, id_list

_STAMPED = "_received_at > toDateTime64('2020-01-01 00:00:00', 6, 'UTC')"


class DestinationNotReady(RuntimeError):
    pass


def connect_client(host: str, port: int, user: str, password: str, database: str, secure: bool):
    import clickhouse_connect

    return clickhouse_connect.get_client(
        host=host,
        port=port,
        username=user,
        password=password,
        database=database,
        secure=secure,
        connect_timeout=15,
        send_receive_timeout=120,
    )


def _split_table(name: str, default_database: str) -> tuple[str, str, str]:
    quoted = clickhouse_table(name)
    parts = name.split(".")
    if len(parts) == 1:
        return default_database, parts[0], quoted
    if len(parts) == 2:
        return parts[0], parts[1], quoted
    raise ValueError(f"unsafe ClickHouse table name: {name!r}")


class ClickHouseSurface:
    def __init__(self, client, database: str, orders: str, items: str, pending: str):
        self.client = client
        self.database = database
        self.orders_db, self.orders_name, self.orders = _split_table(orders, database)
        self.items_db, self.items_name, self.items = _split_table(items, database)
        self.pending_db, self.pending_name, self.pending = _split_table(pending, database)
        self.received_at = {
            "orders": self._has_column(self.orders_db, self.orders_name, "_received_at"),
            "items": self._has_column(self.items_db, self.items_name, "_received_at"),
            "pending": self._has_column(self.pending_db, self.pending_name, "_received_at"),
        }

    def _has_column(self, database: str, table: str, column: str) -> bool:
        result = self.client.query(
            "SELECT 1 FROM system.columns "
            "WHERE database = {database:String} AND table = {table:String} "
            "AND name = {column:String} LIMIT 1",
            parameters={"database": database, "table": table, "column": column},
        )
        return bool(result.result_rows)

    def require_walshadow_tables(self) -> None:
        missing = []
        for database, table in (
            (self.orders_db, self.orders_name),
            (self.items_db, self.items_name),
            (self.pending_db, self.pending_name),
        ):
            for column in ("_lsn", "_is_deleted", "_commit_ts"):
                if not self._has_column(database, table, column):
                    missing.append(f"{database}.{table}.{column}")
        if missing:
            raise DestinationNotReady(
                "ClickHouse tables are missing WalShadow metadata columns: "
                + ", ".join(missing)
            )

    def ensure_received_at(self) -> dict[str, bool]:
        for key, table in (
            ("orders", self.orders),
            ("items", self.items),
            ("pending", self.pending),
        ):
            if self.received_at[key]:
                continue
            self.client.command(
                f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS "
                "_received_at DateTime64(6, 'UTC') "
                "MATERIALIZED nowInBlock64(6, 'UTC')"
            )
        self.received_at = {
            "orders": self._has_column(self.orders_db, self.orders_name, "_received_at"),
            "items": self._has_column(self.items_db, self.items_name, "_received_at"),
            "pending": self._has_column(self.pending_db, self.pending_name, "_received_at"),
        }
        return dict(self.received_at)

    def warmup(self) -> None:
        self.client.command("SELECT 1")
        self.client.command(f"SELECT count() FROM {self.orders} FINAL WHERE id = 0")

    def fetch(self, order_ids: list[int]) -> dict[int, Observation]:
        if not order_ids:
            return {}
        ids = id_list(order_ids)
        sql = " UNION ALL ".join(
            (
                self._orders_select(ids),
                self._items_select(ids),
                self._pending_select(ids),
            )
        )
        result = self.client.query(sql)
        return rows_to_observations(list(result.column_names), list(result.result_rows))

    def _received(self, key: str) -> str:
        if self.received_at.get(key):
            return "_received_at"
        return "CAST(NULL AS Nullable(DateTime64(6, 'UTC')))"

    def _orders_select(self, ids: str) -> str:
        return f"""
            SELECT
                'orders' AS source,
                toInt64(id) AS order_id,
                toInt16(0) AS item_no,
                toInt32(version) AS version,
                toInt16(status) AS status,
                toInt32(customer_id) AS customer_id,
                toInt32(amount) AS amount,
                toInt32(0) AS sku,
                toInt16(0) AS quantity,
                toInt32(0) AS price,
                toInt32(writer_id) AS writer_id,
                order_ts AS order_ts,
                delivered_ts AS event_ts,
                payload AS payload,
                _lsn AS lsn,
                toUInt8(_is_deleted) AS is_deleted,
                _commit_ts AS commit_ts,
                {self._received("orders")} AS received_at
            FROM {self.orders} FINAL
            WHERE id IN {ids} AND _is_deleted = 0
        """

    def _items_select(self, ids: str) -> str:
        return f"""
            SELECT
                'items' AS source,
                toInt64(order_id) AS order_id,
                toInt16(item_no) AS item_no,
                toInt32(version) AS version,
                toInt16(0) AS status,
                toInt32(0) AS customer_id,
                toInt32(0) AS amount,
                toInt32(sku) AS sku,
                toInt16(quantity) AS quantity,
                toInt32(price) AS price,
                toInt32(0) AS writer_id,
                CAST(NULL AS Nullable(DateTime64(6, 'UTC'))) AS order_ts,
                delivery_ts AS event_ts,
                payload AS payload,
                _lsn AS lsn,
                toUInt8(_is_deleted) AS is_deleted,
                _commit_ts AS commit_ts,
                {self._received("items")} AS received_at
            FROM {self.items} FINAL
            WHERE order_id IN {ids} AND _is_deleted = 0
        """

    def _pending_select(self, ids: str) -> str:
        return f"""
            SELECT
                'pending' AS source,
                toInt64(order_id) AS order_id,
                toInt16(0) AS item_no,
                toInt32(0) AS version,
                toInt16(0) AS status,
                toInt32(0) AS customer_id,
                toInt32(0) AS amount,
                toInt32(0) AS sku,
                toInt16(0) AS quantity,
                toInt32(0) AS price,
                toInt32(writer_id) AS writer_id,
                CAST(NULL AS Nullable(DateTime64(6, 'UTC'))) AS order_ts,
                enqueued_ts AS event_ts,
                payload AS payload,
                _lsn AS lsn,
                toUInt8(_is_deleted) AS is_deleted,
                _commit_ts AS commit_ts,
                {self._received("pending")} AS received_at
            FROM {self.pending} FINAL
            WHERE order_id IN {ids} AND _is_deleted = 0
        """

    def version(self) -> str:
        return str(self.client.query("SELECT version()").result_rows[0][0])

    def clock_epoch(self) -> float:
        row = self.client.query("SELECT toUnixTimestamp64Micro(now64(6))").result_rows[0][0]
        return int(row) / 1_000_000

    def counts(self, start: int, end: int) -> tuple[int, int, int]:
        orders = self._count(self.orders, "id", start, end)
        items = self._count(self.items, "order_id", start, end)
        pending = self._count(self.pending, "order_id", start, end)
        return orders, items, pending

    def _count(self, table: str, column: str, start: int, end: int) -> int:
        if not isinstance(start, int) or not isinstance(end, int):
            raise ValueError("range bounds must be ints")
        result = self.client.query(
            f"SELECT count() FROM {table} FINAL "
            f"WHERE {column} >= {int(start)} AND {column} < {int(end)} AND _is_deleted = 0"
        )
        return int(result.result_rows[0][0])

    def checksum(self, start: int, end: int) -> Checksum:
        if not isinstance(start, int) or not isinstance(end, int):
            raise ValueError("range bounds must be ints")
        orders = self.client.query(
            "SELECT count(), sum(version), sum(status), sum(amount) "
            f"FROM {self.orders} FINAL "
            f"WHERE id >= {int(start)} AND id < {int(end)} AND _is_deleted = 0"
        ).result_rows[0]
        items = self.client.query(
            "SELECT count(), sum(version), sum(sku) "
            f"FROM {self.items} FINAL "
            f"WHERE order_id >= {int(start)} AND order_id < {int(end)} AND _is_deleted = 0"
        ).result_rows[0]
        pending = self.client.query(
            "SELECT count() "
            f"FROM {self.pending} FINAL "
            f"WHERE order_id >= {int(start)} AND order_id < {int(end)} AND _is_deleted = 0"
        ).result_rows[0]
        return Checksum(
            orders=int(orders[0]),
            order_versions=int(orders[1] or 0),
            order_statuses=int(orders[2] or 0),
            order_amounts=int(orders[3] or 0),
            items=int(items[0]),
            item_versions=int(items[1] or 0),
            item_skus=int(items[2] or 0),
            pending=int(pending[0]),
        )

    def ingest_distribution(self, table: str, ranges: list[tuple[int, int]]) -> dict | None:
        predicate = _range_predicate("id" if table == self.orders else "order_id", ranges)
        if predicate is None or not any(self.received_at.values()):
            return None
        sql = f"""
            SELECT
                count() AS arrived,
                countIf({_STAMPED}) AS stamped,
                avgIf(dateDiff('microsecond', _commit_ts, _received_at), {_STAMPED}) AS mean_us,
                quantileIf(0.5)(dateDiff('microsecond', _commit_ts, _received_at), {_STAMPED}) AS p50_us,
                quantileIf(0.95)(dateDiff('microsecond', _commit_ts, _received_at), {_STAMPED}) AS p95_us,
                quantileIf(0.99)(dateDiff('microsecond', _commit_ts, _received_at), {_STAMPED}) AS p99_us
            FROM {table}
            WHERE {predicate}
        """
        row = self.client.query(sql).result_rows[0]
        final_count = self.client.query(
            f"SELECT count() FROM {table} FINAL WHERE {predicate} AND _is_deleted = 0"
        ).result_rows[0][0]
        return {
            "arrived": int(row[0]),
            "stamped": int(row[1]),
            "final_live": int(final_count),
            "mean_us": None if row[2] is None else float(row[2]),
            "p50_us": None if row[3] is None else float(row[3]),
            "p95_us": None if row[4] is None else float(row[4]),
            "p99_us": None if row[5] is None else float(row[5]),
        }

    def tombstones(self, order_ids: list[int]) -> dict[int, dict]:
        if not order_ids or not self.received_at.get("pending"):
            return {}
        result = self.client.query(
            "SELECT toInt64(order_id), min(_received_at), count() "
            f"FROM {self.pending} "
            f"WHERE order_id IN {id_list(order_ids)} AND _is_deleted = 1 "
            "GROUP BY order_id"
        )
        found = {}
        for order_id, received_at, count in result.result_rows:
            found[int(order_id)] = {"received_at": str(received_at), "versions": int(count)}
        return found


def _range_predicate(column: str, ranges: list[tuple[int, int]]) -> str | None:
    parts = []
    for start, end in ranges:
        if not isinstance(start, int) or not isinstance(end, int) or end <= start:
            continue
        parts.append(f"({column} >= {start} AND {column} < {end})")
    if not parts:
        return None
    return "(" + " OR ".join(parts) + ")"
