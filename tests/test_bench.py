from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from pg_sync_bench.classify import classify_delivery, classify_new_order, visibility_from_polls
from pg_sync_bench.config import load_settings, parse_clickhouse_endpoint
from pg_sync_bench.decode import rows_to_observations
from pg_sync_bench.generate import delivered_state, new_order_state
from pg_sync_bench.ids import (
    INSERT_STRIDE,
    SMOKE_NEW_ORDER,
    SMOKE_ROLLBACK,
    assert_capacity,
    probe_delivery_bounds,
    probe_new_order_id,
    writer_insert_base,
    writer_seed_span,
)
from pg_sync_bench.model import Observation, OrderRow, PendingRow, PollRecord
from pg_sync_bench.sqlutil import clickhouse_table, id_list
from pg_sync_bench.stats import Histogram, percentile


def _observation_from_state(state, *, include_pending: bool = True) -> Observation:
    return Observation(
        order=OrderRow(
            writer_id=state.writer_id,
            version=state.version,
            status=state.status,
            customer_id=state.customer_id,
            amount=state.amount,
            order_ts=state.order_ts,
            delivered_ts=state.delivered_ts,
            payload=state.payload,
        ),
        items={item.item_no: item for item in state.items},
        pending=(
            PendingRow(
                writer_id=state.writer_id,
                enqueued_ts=state.enqueued_ts,
                payload=state.pending_payload,
            )
            if include_pending
            else None
        ),
    )


def test_key_ranges_are_disjoint():
    seed_orders = 100
    probe_reserve = 20
    writers = 7

    covered: list[int] = []
    for wid in range(writers):
        lo, hi = writer_seed_span(wid, writers, seed_orders)
        covered.extend(range(lo, hi))
    assert covered == list(range(1, seed_orders + 1))

    plo, phi = probe_delivery_bounds(seed_orders, probe_reserve)
    assert (plo, phi) == (101, 121)
    assert set(covered).isdisjoint(range(plo, phi))

    insert_bases = [writer_insert_base(wid) for wid in range(writers)]
    assert all(b >= INSERT_STRIDE for b in insert_bases)
    assert len(set(insert_bases)) == writers
    assert probe_new_order_id(0) > max(insert_bases) + INSERT_STRIDE
    assert SMOKE_NEW_ORDER not in covered
    assert SMOKE_ROLLBACK != SMOKE_NEW_ORDER

    with pytest.raises(ValueError):
        assert_capacity(writers=4, commits_per_writer=INSERT_STRIDE)


def test_deterministic_generator_and_delivery_transition():
    s1 = new_order_state(seed=1, order_id=42, writer_id=3)
    s2 = new_order_state(seed=1, order_id=42, writer_id=3)
    assert s1 == s2
    assert s1.version == 1 and s1.status == 0 and s1.delivered_ts is None
    assert len(s1.payload) == 64 and len(s1.pending_payload) == 64
    assert [it.item_no for it in s1.items] == [1, 2, 3]

    dlv = delivered_state(s1)
    assert dlv.version == 2 and dlv.status == 1
    assert dlv.delivered_ts == s1.order_ts + timedelta(days=1)
    assert all(it.version == 2 and it.delivery_ts == dlv.delivered_ts for it in dlv.items)


def test_new_order_and_delivery_classification():
    old = new_order_state(1, 500, -1)
    new = delivered_state(old)

    assert classify_new_order(Observation(), old).kind == "absent"
    full_old = _observation_from_state(old, include_pending=True)
    assert classify_new_order(full_old, old).kind == "visible"

    missing_pending = _observation_from_state(old, include_pending=False)
    assert classify_new_order(missing_pending, old).kind == "partial"

    assert classify_delivery(full_old, old, new).kind == "old"

    delete_first = _observation_from_state(old, include_pending=False)
    res_del = classify_delivery(delete_first, old, new)
    assert res_del.kind == "partial"
    assert res_del.delete_visible is True and res_del.update_visible is False

    update_first = _observation_from_state(new, include_pending=True)
    res_upd = classify_delivery(update_first, old, new)
    assert res_upd.kind == "partial"
    assert res_upd.update_visible is True and res_upd.delete_visible is False

    complete = _observation_from_state(new, include_pending=False)
    res_done = classify_delivery(complete, old, new)
    assert res_done.kind == "complete"
    assert res_done.update_visible is True and res_done.delete_visible is True


def test_visibility_interval_bounds_and_error_handling():
    ack = 10.0
    upper = visibility_from_polls(
        ack,
        [PollRecord(10.05, 10.08, "visible", False, False)],
        "new_order",
        timed_out=False,
    )
    assert upper.interval_kind == "upper"
    assert upper.interval_low_s is None
    assert pytest.approx(upper.latency_s) == 0.08

    bounded = visibility_from_polls(
        ack,
        [
            PollRecord(10.10, 10.12, "old", False, False),
            PollRecord(10.20, 10.22, "error", False, False, error="boom"),
            PollRecord(10.30, 10.33, "partial", False, True),
            PollRecord(10.40, 10.44, "complete", True, True),
        ],
        "delivery",
        timed_out=False,
    )
    assert bounded.interval_kind == "bounded"
    assert bounded.partial_seen is True
    assert bounded.errors == 1
    assert pytest.approx(bounded.interval_low_s) == 0.30
    assert pytest.approx(bounded.interval_high_s) == 0.44
    assert pytest.approx(bounded.delete_latency_s) == 0.33
    assert pytest.approx(bounded.update_latency_s) == 0.44


def test_decode_batched_union_rows():
    state = new_order_state(1, 77, 2)
    cols = [
        "source", "order_id", "item_no", "version", "status",
        "customer_id", "amount", "sku", "quantity", "price",
        "writer_id", "order_ts", "event_ts", "payload",
    ]
    rows = [
        ("orders", 77, 0, state.version, state.status, state.customer_id, state.amount, 0, 0, 0, state.writer_id, state.order_ts, None, state.payload),
        ("pending", 77, 0, 0, 0, 0, 0, 0, 0, 0, state.writer_id, None, state.enqueued_ts, state.pending_payload),
    ]
    for it in state.items:
        rows.append(("items", 77, it.item_no, it.version, 0, 0, 0, it.sku, it.quantity, it.price, 0, None, None, it.payload))

    decoded = rows_to_observations(cols, rows)
    assert classify_new_order(decoded[77], state).kind == "visible"


def test_histogram_merge_and_snapshot_roundtrip():
    h1 = Histogram()
    h2 = Histogram()
    for v in (0.002, 0.004, 0.008):
        h1.add(v)
    for v in (0.015, 0.042):
        h2.add(v)
    h1.merge(h2)
    rebuilt = Histogram.from_snapshot(h1.to_json())
    assert rebuilt.n == 5
    assert pytest.approx(rebuilt.mean()) == (0.002 + 0.004 + 0.008 + 0.015 + 0.042) / 5
    assert percentile([10.0, 20.0, 30.0], 0.5) == 20.0


def test_sql_identifiers_and_config_loading(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    assert clickhouse_table("default.public_orders") == "`default`.`public_orders`"
    assert id_list([1, 2, 3]) == "(1,2,3)"
    with pytest.raises(ValueError):
        clickhouse_table("orders; DROP TABLE x")
    with pytest.raises(ValueError):
        id_list([True])

    for key in (
        "POSTGRES_HOST", "POSTGRES_PORT", "POSTGRES_USER", "POSTGRES_PASSWORD",
        "POSTGRES_DB", "POSTGRES_SSLMODE", "CLICKHOUSE_HOST", "CLICKHOUSE_PORT",
        "CLICKHOUSE_USERNAME", "CLICKHOUSE_PASSWORD", "CLICKHOUSE_DATABASE",
    ):
        monkeypatch.delenv(key, raising=False)

    assert parse_clickhouse_endpoint("https://ch.example.internal:8443") == (
        "ch.example.internal", 8443, True
    )

    toml_file = tmp_path / "config.toml"
    toml_file.write_text(
        '[postgres]\nhost = "pg.toml.local"\npassword = "secret"\n'
        '[clickhouse]\nhost = "https://ch.toml.local:8443"\npassword = "chsecret"\n'
    )
    env_file = tmp_path / ".env"
    env_file.write_text("POSTGRES_HOST=pg.env.local\n")

    settings = load_settings(dotenv=env_file, toml_path=toml_file)
    assert settings.pg_host == "pg.env.local"
    assert settings.pg_password == "secret"
    assert settings.ch_host == "ch.toml.local"
    assert settings.ch_port == 8443
    assert settings.ch_secure is True
    assert "pg_password" not in settings.redacted()
    assert "ch_password" not in settings.redacted()
