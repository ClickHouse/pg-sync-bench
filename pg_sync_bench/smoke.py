"""One-order smoke: source transactions, then a destination visibility check."""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone
from pathlib import Path

from pg_sync_bench.classify import classify_delivery, classify_new_order, qualifying_kind, visibility_from_polls
from pg_sync_bench.clickhouse import ClickHouseSurface, DestinationNotReady, connect_client
from pg_sync_bench.config import Settings
from pg_sync_bench.generate import delivered_state, new_order_state
from pg_sync_bench.ids import SMOKE_NEW_ORDER, SMOKE_ROLLBACK
from pg_sync_bench.model import Observation, PollRecord
from pg_sync_bench.pgsurface import fetch as fetch_postgres
from pg_sync_bench.postgres import (
    commit_delivery,
    commit_new_order,
    connect,
    ensure_schema,
    order_exists,
    rollback_new_order,
    server_facts,
    wal_snapshot,
)

SMOKE_WRITER = -1
POLL_CADENCE_S = 0.2
DESTINATION_TIMEOUT_S = 45.0


def _clear(conn, order_ids: list[int]) -> None:
    conn.execute("DELETE FROM order_items WHERE order_id = ANY(%s)", (order_ids,))
    conn.execute("DELETE FROM pending_orders WHERE order_id = ANY(%s)", (order_ids,))
    conn.execute("DELETE FROM orders WHERE id = ANY(%s)", (order_ids,))


def _replication(conn) -> dict:
    slots = []
    try:
        rows = conn.execute(
            "SELECT slot_name, slot_type, plugin, active FROM pg_replication_slots"
        ).fetchall()
        slots = [
            {"name": row[0], "type": row[1], "plugin": row[2], "active": bool(row[3])}
            for row in rows
        ]
    except Exception as exc:
        slots = [{"error": str(exc).splitlines()[0]}]
    publications = []
    try:
        publications = [row[0] for row in conn.execute("SELECT pubname FROM pg_publication").fetchall()]
    except Exception as exc:
        publications = [f"error: {str(exc).splitlines()[0]}"]
    return {"slots": slots, "publications": publications}


def _source_visibility(conn, order_id: int, operation: str, old, new, commit_ack: float) -> dict:
    started = time.perf_counter()
    obs = fetch_postgres(conn, [order_id]).get(order_id) or Observation()
    ended = time.perf_counter()
    if operation == "new_order":
        classified = classify_new_order(obs, new)
    else:
        classified = classify_delivery(obs, old, new)
    poll = PollRecord(
        start=started,
        end=ended,
        kind=classified.kind,
        update_visible=classified.update_visible,
        delete_visible=classified.delete_visible,
    )
    visibility = visibility_from_polls(commit_ack, [poll], operation, timed_out=False)
    return {
        "kind": classified.kind,
        "update_visible": classified.update_visible,
        "delete_visible": classified.delete_visible,
        "visibility_s": visibility.latency_s,
        "interval_kind": visibility.interval_kind,
        "query_s": poll.query_s,
    }


def _discover_destination(client) -> list[dict]:
    result = client.query(
        "SELECT database, name FROM system.tables "
        "WHERE database NOT IN ('system', 'INFORMATION_SCHEMA', 'information_schema') "
        "AND (name ILIKE '%order%' OR name ILIKE '%pending%') "
        "ORDER BY database, name"
    )
    return [{"database": row[0], "name": row[1]} for row in result.result_rows]


def _open_destination(settings: Settings) -> tuple[object, ClickHouseSurface, dict]:
    client = connect_client(
        settings.ch_host,
        settings.ch_port,
        settings.ch_user,
        settings.ch_password,
        settings.ch_database,
        settings.ch_secure,
    )
    version = str(client.query("SELECT version()").result_rows[0][0])
    tables = _discover_destination(client)
    surface = ClickHouseSurface(
        client,
        settings.ch_database,
        settings.ch_orders,
        settings.ch_items,
        settings.ch_pending,
    )
    surface.require_walshadow_tables()
    received_error = None
    try:
        received = surface.ensure_received_at()
    except Exception as exc:
        received = dict(surface.received_at)
        received_error = str(exc).splitlines()[0]
    return client, surface, {
        "clickhouse_version": version,
        "tables": tables,
        "ready": True,
        "received_at": received,
        "received_at_error": received_error,
    }


def _poll_destination(surface: ClickHouseSurface, order_id: int, operation: str, old, new, commit_ack: float) -> dict:
    """Poll immediately after commit acknowledgement. The first response is the measurement."""

    want = qualifying_kind(operation)
    deadline = commit_ack + DESTINATION_TIMEOUT_S
    polls: list[PollRecord] = []
    kind = "absent"
    while time.perf_counter() < deadline:
        started = time.perf_counter()
        try:
            obs = surface.fetch([order_id]).get(order_id) or Observation()
            classified = (
                classify_new_order(obs, new) if operation == "new_order" else classify_delivery(obs, old, new)
            )
            error = None
            kind = classified.kind
            update = classified.update_visible
            delete = classified.delete_visible
        except Exception as exc:
            error = str(exc).splitlines()[0]
            kind = "error"
            update = False
            delete = False
        ended = time.perf_counter()
        polls.append(
            PollRecord(
                start=started,
                end=ended,
                kind=kind,
                update_visible=update,
                delete_visible=delete,
                error=error,
            )
        )
        if kind == want:
            break
        time.sleep(POLL_CADENCE_S)
    visibility = visibility_from_polls(
        commit_ack,
        polls,
        operation,
        timed_out=kind != want,
        timeout_s=DESTINATION_TIMEOUT_S,
    )
    return {
        "final_kind": kind,
        "polls": len(polls),
        "trace": [
            {"at_s": round(poll.end - commit_ack, 4), "kind": poll.kind, "query_s": round(poll.query_s, 4)}
            for poll in polls
        ],
        "visibility_s": visibility.latency_s,
        "interval_low_s": visibility.interval_low_s,
        "interval_high_s": visibility.interval_high_s,
        "interval_kind": visibility.interval_kind,
        "partial_seen": visibility.partial_seen,
        "timeout": visibility.timeout,
        "unexpected": visibility.unexpected,
        "errors": visibility.errors,
    }


def run_smoke(settings: Settings, results: Path) -> dict:
    missing = [
        name
        for name, value in (
            ("POSTGRES_HOST", settings.pg_host),
            ("POSTGRES_PASSWORD", settings.pg_password),
            ("CLICKHOUSE_HOST", settings.ch_host),
            ("CLICKHOUSE_PASSWORD", settings.ch_password),
        )
        if not value
    ]
    if missing:
        raise SystemExit(f"missing connection settings: {', '.join(missing)}")

    conn = connect(
        settings.pg_host,
        settings.pg_port,
        settings.pg_user,
        settings.pg_password,
        settings.pg_database,
        settings.pg_sslmode,
    )
    report: dict = {"settings": settings.redacted(), "client": "local"}
    destination_client = None
    try:
        facts = server_facts(conn)
        report["postgres"] = facts
        report["replication"] = _replication(conn)
        report["wal_before"] = wal_snapshot(conn)
        ensure_schema(conn)
        _clear(conn, [SMOKE_NEW_ORDER, SMOKE_ROLLBACK])

        surface = None
        try:
            destination_client, surface, report["destination"] = _open_destination(settings)
        except DestinationNotReady as exc:
            report["destination"] = {"ready": False, "detail": str(exc)}
        except Exception as exc:
            report["destination"] = {"ready": False, "detail": str(exc).splitlines()[0]}

        fresh = new_order_state(1, SMOKE_NEW_ORDER, SMOKE_WRITER)
        new_commit_s = commit_new_order(conn, fresh)
        new_ack = time.perf_counter()
        if surface is not None:
            report["destination"]["new_order"] = _poll_destination(
                surface, SMOKE_NEW_ORDER, "new_order", None, fresh, new_ack
            )
        new_check = _source_visibility(conn, SMOKE_NEW_ORDER, "new_order", None, fresh, new_ack)

        delivered = delivered_state(fresh)
        # Delivery is only a fair probe once ClickHouse already shows the undelivered row.
        new_order_ready = (
            surface is not None and report["destination"].get("new_order", {}).get("final_kind") == "visible"
        )
        if new_order_ready:
            delivery_commit_s = commit_delivery(conn, delivered)
            delivery_ack = time.perf_counter()
            report["destination"]["delivery"] = _poll_destination(
                surface, SMOKE_NEW_ORDER, "delivery", fresh, delivered, delivery_ack
            )
            delivery_check = _source_visibility(
                conn, SMOKE_NEW_ORDER, "delivery", fresh, delivered, delivery_ack
            )
        else:
            delivery_commit_s = None
            delivery_check = {"kind": "skipped", "detail": "destination did not show the new order"}

        rolled = new_order_state(1, SMOKE_ROLLBACK, SMOKE_WRITER)
        rollback_new_order(conn, rolled)
        rollback_absent = not order_exists(conn, SMOKE_ROLLBACK)

        report["source"] = {
            "new_order": {"commit_s": new_commit_s, **new_check},
            "delivery": {"commit_s": delivery_commit_s, **delivery_check},
            "rollback_absent": rollback_absent,
        }
        report["wal_after"] = wal_snapshot(conn)
        report["source_ok"] = (
            new_check["kind"] == "visible" and delivery_check["kind"] == "complete" and rollback_absent
        )
    finally:
        conn.close()
        if destination_client is not None:
            destination_client.close()

    results.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = results / f"smoke-{stamp}.json"
    path.write_text(json.dumps(report, indent=2, default=str) + "\n")
    report["wrote"] = str(path)
    return report
