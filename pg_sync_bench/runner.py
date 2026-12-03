"""Sustained New-Order and Delivery load, with ClickHouse visibility probes."""

from __future__ import annotations

import json
import multiprocessing
import socket
import threading
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from multiprocessing.synchronize import Event as MpEvent
from pathlib import Path
from queue import Empty

from pg_sync_bench.classify import classify_delivery, classify_new_order, qualifying_kind, visibility_from_polls
from pg_sync_bench.clickhouse import ClickHouseSurface, connect_client
from pg_sync_bench.config import Settings
from pg_sync_bench.describe import SCHEMA_AND_MIX
from pg_sync_bench.generate import delivered_state, new_order_state
from pg_sync_bench.ids import assert_capacity, probe_delivery_bounds, probe_new_order_id, writer_insert_base, writer_seed_span
from pg_sync_bench.model import Observation, OrderState, PollRecord
from pg_sync_bench.postgres import connect, ensure_schema, iter_seed_states, load_seed, seed_counts, server_facts, truncate, wal_snapshot
from pg_sync_bench.stats import Histogram, percentile

INSERT_SQL = """
WITH new_order AS (
    INSERT INTO orders (
        id, writer_id, version, status, customer_id, amount, order_ts, delivered_ts, payload
    ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
), new_items AS (
    INSERT INTO order_items (
        order_id, item_no, version, sku, quantity, price, delivery_ts, payload
    ) VALUES
        (%s, %s, %s, %s, %s, %s, %s, %s),
        (%s, %s, %s, %s, %s, %s, %s, %s),
        (%s, %s, %s, %s, %s, %s, %s, %s)
)
INSERT INTO pending_orders (order_id, writer_id, enqueued_ts, payload)
VALUES (%s, %s, %s, %s)
"""

DELIVER_SQL = """
WITH upd_order AS (
    UPDATE orders
    SET version = %s, status = %s, delivered_ts = %s
    WHERE id = %s AND version = 1 AND status = 0
    RETURNING id
), upd_items AS (
    UPDATE order_items
    SET version = %s, delivery_ts = %s
    WHERE order_id = %s AND version = 1
    RETURNING item_no
), del_pending AS (
    DELETE FROM pending_orders WHERE order_id = %s RETURNING order_id
)
SELECT
    (SELECT count(*) FROM upd_order),
    (SELECT count(*) FROM upd_items),
    (SELECT count(*) FROM del_pending)
"""

WAL_ABORT_BYTES = 40 * 1024 * 1024 * 1024
SEED_WAIT_S = 600
PAYLOAD_WIDTH = 64


@dataclass
class RunOptions:
    mode: str
    tx_per_s: float
    duration_s: float
    writers: int
    seed: int = 1
    seed_orders: int = 100_000
    probe_reserve: int = 5_000
    probe_each_per_s: float = 2.0
    poll_cadence_s: float = 0.1
    timeout_s: float = 30.0
    results: Path = Path("results")
    processes: int = 1


@dataclass
class Inflight:
    order_id: int
    operation: str
    old: OrderState | None
    new: OrderState
    commit_ack: float
    commit_s: float
    polls: list[PollRecord] = field(default_factory=list)


class Pacer:
    def __init__(self, rate: float):
        self.interval = 1.0 / rate if rate > 0 else 0.0
        self._next = time.perf_counter()

    def wait(self) -> None:
        if self.interval <= 0:
            return
        now = time.perf_counter()
        delay = self._next - now
        if delay > 0:
            time.sleep(delay)
            now = time.perf_counter()
        self._next += self.interval
        if self._next < now:
            self._next = now


class Halt(threading.Event):
    def __init__(self):
        super().__init__()
        self.reason: str | None = None
        self._lock = threading.Lock()

    def stop(self, reason: str) -> None:
        with self._lock:
            if self.reason is None:
                self.reason = reason
        self.set()


@dataclass
class WriterStats:
    hist: Histogram
    new_orders: int
    deliveries: int


def _writer_groups(writers: int, processes: int) -> list[list[int]]:
    if processes < 1:
        raise SystemExit("processes must be positive")
    if processes > writers:
        raise SystemExit(f"{processes} processes is more than {writers} writers")
    groups: list[list[int]] = [[] for _ in range(processes)]
    for writer_id in range(writers):
        groups[writer_id % processes].append(writer_id)
    return groups


def _publish_counts(writers: list[Writer], orders, deliveries) -> None:
    with orders.get_lock():
        orders.value = sum(writer.new_orders for writer in writers)
    with deliveries.get_lock():
        deliveries.value = sum(writer.deliveries for writer in writers)


def run_writer_group(
    writer_ids: list[int],
    settings: Settings,
    options: RunOptions,
    stop: MpEvent,
    orders,
    deliveries,
    stats_queue,
    reason_queue,
) -> None:
    """Writer threads for one process. A separate interpreter, so a separate GIL."""

    halt = Halt()

    def _watch_parent() -> None:
        stop.wait()
        halt.stop("stopped")

    threading.Thread(target=_watch_parent, name="halt-watch", daemon=True).start()
    writers = [Writer(writer_id, settings, options, halt, options.seed) for writer_id in writer_ids]
    for writer in writers:
        writer.start()
    try:
        while any(writer.is_alive() for writer in writers):
            if halt.is_set() and halt.reason not in (None, "stopped"):
                reason_queue.put(halt.reason)
                stop.set()
                break
            _publish_counts(writers, orders, deliveries)
            time.sleep(0.2)
        for writer in writers:
            writer.join(timeout=60)
    finally:
        _publish_counts(writers, orders, deliveries)
        merged = Histogram()
        for writer in writers:
            merged.merge(writer.hist)
        stats_queue.put(
            {
                "new_orders": sum(writer.new_orders for writer in writers),
                "deliveries": sum(writer.deliveries for writer in writers),
                "histogram": merged.to_json(),
                "reason": halt.reason,
            }
        )


def _insert_params(state: OrderState) -> tuple:
    params = [
        state.order_id,
        state.writer_id,
        state.version,
        state.status,
        state.customer_id,
        state.amount,
        state.order_ts,
        state.delivered_ts,
        state.payload,
    ]
    for item in state.items:
        params.extend(
            [
                state.order_id,
                item.item_no,
                item.version,
                item.sku,
                item.quantity,
                item.price,
                item.delivery_ts,
                item.payload,
            ]
        )
    params.extend([state.order_id, state.writer_id, state.enqueued_ts, state.pending_payload])
    return tuple(params)


def _deliver_params(state: OrderState) -> tuple:
    delivered = delivered_state(state)
    item = delivered.items[0]
    return (
        delivered.version,
        delivered.status,
        delivered.delivered_ts,
        delivered.order_id,
        item.version,
        item.delivery_ts,
        delivered.order_id,
        delivered.order_id,
    )


def _open_pg(settings: Settings):
    conn = connect(
        settings.pg_host,
        settings.pg_port,
        settings.pg_user,
        settings.pg_password,
        settings.pg_database,
        settings.pg_sslmode,
    )
    conn.execute("SET statement_timeout = '30s'")
    return conn


def _log(message: str) -> None:
    stamp = datetime.now(timezone.utc).strftime("%H:%M:%S")
    print(f"{stamp} {message}", flush=True)


class Writer(threading.Thread):
    def __init__(self, writer_id: int, settings: Settings, options: RunOptions, halt: Halt, seed_value: int):
        super().__init__(name=f"writer-{writer_id}", daemon=True)
        self.writer_id = writer_id
        self.settings = settings
        self.options = options
        self.halt = halt
        self.seed_value = seed_value
        self.hist = Histogram()
        self.new_orders = 0
        self.deliveries = 0
        self.errors = 0
        self.seed_cursor, self.seed_end = writer_seed_span(writer_id, options.writers, options.seed_orders)
        self.inserted: deque[int] = deque()
        self.next_seq = 0
        self.error: str | None = None

    def run(self) -> None:
        try:
            conn = _open_pg(self.settings)
        except Exception as exc:
            self.error = str(exc).splitlines()[0]
            self.halt.stop(f"writer {self.writer_id} failed to connect: {self.error}")
            return
        rate = self.options.tx_per_s / self.options.writers
        pacer = Pacer(rate)
        slot = 0
        try:
            while not self.halt.is_set():
                pacer.wait()
                if self.halt.is_set():
                    break
                slot = (slot + 1) % 11
                try:
                    if self.options.mode == "mixed" and slot == 0 and self._has_pending():
                        self._deliver(conn)
                    else:
                        self._insert(conn)
                except Exception as exc:
                    self.errors += 1
                    self.error = str(exc).splitlines()[0]
                    self.halt.stop(f"writer {self.writer_id} failed: {self.error}")
                    return
        finally:
            conn.close()

    def _has_pending(self) -> bool:
        return self.seed_cursor < self.seed_end or bool(self.inserted)

    def _insert(self, conn) -> None:
        self.next_seq += 1
        order_id = writer_insert_base(self.writer_id) + self.next_seq
        state = new_order_state(self.seed_value, order_id, self.writer_id, PAYLOAD_WIDTH)
        started = time.perf_counter()
        conn.execute(INSERT_SQL, _insert_params(state))
        self.hist.add(time.perf_counter() - started)
        self.new_orders += 1
        if self.options.mode == "mixed":
            self.inserted.append(order_id)

    def _deliver(self, conn) -> None:
        if self.seed_cursor < self.seed_end:
            order_id = self.seed_cursor
            self.seed_cursor += 1
        else:
            order_id = self.inserted.popleft()
        state = new_order_state(self.seed_value, order_id, self.writer_id, PAYLOAD_WIDTH)
        started = time.perf_counter()
        counts = conn.execute(DELIVER_SQL, _deliver_params(state)).fetchone()
        self.hist.add(time.perf_counter() - started)
        changed = tuple(int(value) for value in counts)
        if changed != (1, 3, 1):
            raise RuntimeError(f"delivery of {order_id} changed {changed}, expected (1, 3, 1)")
        self.deliveries += 1


class Poller(threading.Thread):
    def __init__(self, surface: ClickHouseSurface, options: RunOptions, halt: Halt, probe_path: Path):
        super().__init__(name="poller", daemon=True)
        self.surface = surface
        self.options = options
        self.halt = halt
        self.inflight: dict[int, Inflight] = {}
        self.lock = threading.Lock()
        self.probe_path = probe_path
        self.file = probe_path.open("a", encoding="utf-8")
        self.file_lock = threading.Lock()
        self.spacing: list[float] = []
        self.query_errors = 0
        self.finished = 0

    def add(self, probe: Inflight) -> None:
        with self.lock:
            self.inflight[probe.order_id] = probe

    def pending(self) -> int:
        with self.lock:
            return len(self.inflight)

    def run(self) -> None:
        last = None
        try:
            while True:
                with self.lock:
                    items = list(self.inflight.values())
                if not items:
                    if self.halt.is_set():
                        break
                    time.sleep(self.options.poll_cadence_s)
                    continue
                now = time.perf_counter()
                if last is not None:
                    self.spacing.append(now - last)
                last = now
                self._poll(items)
                time.sleep(max(0.0, self.options.poll_cadence_s - (time.perf_counter() - now)))
        finally:
            self.file.close()

    def _poll(self, items: list[Inflight]) -> None:
        started = time.perf_counter()
        try:
            views = self.surface.fetch([item.order_id for item in items])
            error = None
        except Exception as exc:
            views = {}
            error = str(exc).splitlines()[0]
            self.query_errors += 1
        ended = time.perf_counter()
        done: list[tuple[Inflight, str]] = []
        for item in items:
            if error:
                kind = "error"
                update = False
                delete = False
            else:
                obs = views.get(item.order_id) or Observation()
                classified = (
                    classify_new_order(obs, item.new)
                    if item.operation == "new_order"
                    else classify_delivery(obs, item.old, item.new)
                )
                kind = classified.kind
                update = classified.update_visible
                delete = classified.delete_visible
            item.polls.append(
                PollRecord(started, ended, kind, update, delete, error)
            )
            want = qualifying_kind(item.operation)
            timed_out = ended - item.commit_ack >= self.options.timeout_s
            if kind == want or timed_out:
                done.append((item, kind))
        if not done:
            return
        with self.lock:
            for item, _kind in done:
                self.inflight.pop(item.order_id, None)
        for item, kind in done:
            self._finish(item, kind)

    def _finish(self, item: Inflight, kind: str) -> None:
        want = qualifying_kind(item.operation)
        visibility = visibility_from_polls(
            item.commit_ack,
            item.polls,
            item.operation,
            timed_out=kind != want,
            timeout_s=self.options.timeout_s,
        )
        record = {
            "order_id": item.order_id,
            "operation": item.operation,
            "commit_s": item.commit_s,
            "visibility_s": visibility.latency_s,
            "interval_low_s": visibility.interval_low_s,
            "interval_high_s": visibility.interval_high_s,
            "interval_kind": visibility.interval_kind,
            "partial_seen": visibility.partial_seen,
            "timeout": visibility.timeout,
            "unexpected": visibility.unexpected,
            "errors": visibility.errors,
            "update_latency_s": visibility.update_latency_s,
            "delete_latency_s": visibility.delete_latency_s,
            "polls": len(item.polls),
            "final_kind": kind,
        }
        line = json.dumps(record) + "\n"
        with self.file_lock:
            self.file.write(line)
            self.file.flush()
        self.finished += 1


class Prober(threading.Thread):
    def __init__(self, settings: Settings, options: RunOptions, halt: Halt, poller: Poller, seed_value: int):
        super().__init__(name="prober", daemon=True)
        self.settings = settings
        self.options = options
        self.halt = halt
        self.poller = poller
        self.seed_value = seed_value
        self.new_orders = 0
        self.deliveries = 0
        self.skipped = 0
        self.hist = Histogram()
        start, end = probe_delivery_bounds(options.seed_orders, options.probe_reserve)
        self._delivery_ids = iter(range(start, end))

    def run(self) -> None:
        conn = _open_pg(self.settings)
        client = connect_client(
            self.settings.ch_host,
            self.settings.ch_port,
            self.settings.ch_user,
            self.settings.ch_password,
            self.settings.ch_database,
            self.settings.ch_secure,
        )
        surface = ClickHouseSurface(
            client,
            self.settings.ch_database,
            self.settings.ch_orders,
            self.settings.ch_items,
            self.settings.ch_pending,
        )
        interval = 1.0 / self.options.probe_each_per_s if self.options.probe_each_per_s else 0
        next_new = time.perf_counter()
        next_delivery = next_new
        new_index = 0
        try:
            while not self.halt.is_set():
                now = time.perf_counter()
                if interval and now >= next_new:
                    self._new_order(conn, new_index)
                    new_index += 1
                    next_new += interval
                if interval and now >= next_delivery:
                    self._delivery(conn, surface)
                    next_delivery += interval
                time.sleep(0.01)
        except Exception as exc:
            self.halt.stop(f"prober failed: {str(exc).splitlines()[0]}")
        finally:
            conn.close()
            client.close()

    def _new_order(self, conn, index: int) -> None:
        state = new_order_state(self.seed_value, probe_new_order_id(index), -1, PAYLOAD_WIDTH)
        started = time.perf_counter()
        conn.execute(INSERT_SQL, _insert_params(state))
        elapsed = time.perf_counter() - started
        ack = time.perf_counter()
        self.hist.add(elapsed)
        self.new_orders += 1
        self.poller.add(Inflight(state.order_id, "new_order", None, state, ack, elapsed))

    def _delivery(self, conn, surface: ClickHouseSurface) -> None:
        try:
            order_id = next(self._delivery_ids)
        except StopIteration:
            self.skipped += 1
            return
        old = new_order_state(self.seed_value, order_id, -1, PAYLOAD_WIDTH)
        new = delivered_state(old)
        deadline = time.perf_counter() + self.options.timeout_s
        ready = False
        while time.perf_counter() < deadline and not self.halt.is_set():
            obs = surface.fetch([order_id]).get(order_id) or Observation()
            if classify_delivery(obs, old, new).kind == "old":
                ready = True
                break
            time.sleep(self.options.poll_cadence_s)
        if not ready:
            self.skipped += 1
            return
        started = time.perf_counter()
        counts = tuple(int(value) for value in conn.execute(DELIVER_SQL, _deliver_params(old)).fetchone())
        elapsed = time.perf_counter() - started
        if counts != (1, 3, 1):
            raise RuntimeError(f"probe delivery of {order_id} changed {counts}")
        self.hist.add(elapsed)
        self.deliveries += 1
        self.poller.add(Inflight(order_id, "delivery", old, new, time.perf_counter(), elapsed))


def _seed(conn, options: RunOptions) -> tuple[int, int]:
    ensure_schema(conn)
    _log("truncating source tables")
    truncate(conn)
    _log(f"seeding {options.seed_orders} background orders and {options.probe_reserve} probe orders")

    def factory():
        return iter_seed_states(
            options.seed,
            options.seed_orders,
            options.probe_reserve,
            options.writers,
            PAYLOAD_WIDTH,
        )

    count = load_seed(conn, factory)
    start = 1
    end = options.seed_orders + options.probe_reserve + 1
    counts = seed_counts(conn, start, end)
    expected = (options.seed_orders + options.probe_reserve, (options.seed_orders + options.probe_reserve) * 3, options.seed_orders + options.probe_reserve)
    if counts != expected:
        raise RuntimeError(f"seed counts {counts} != {expected}")
    return start, end


def _wait_for_destination(conn, surface: ClickHouseSurface, start: int, end: int, expected: tuple[int, int, int]) -> None:
    deadline = time.perf_counter() + SEED_WAIT_S
    stable = 0
    while time.perf_counter() < deadline:
        remote = surface.counts(start, end)
        local = seed_counts(conn, start, end)
        _log(f"seed catch-up postgres={local} clickhouse={remote}")
        if remote == local == expected:
            stable += 1
            if stable >= 2:
                return
        else:
            stable = 0
        time.sleep(5)
    raise RuntimeError("seed was not queryable on ClickHouse before the timed window")


def _wal_bytes(conn) -> int | None:
    try:
        row = conn.execute("SELECT coalesce(sum(size), 0) FROM pg_ls_waldir()").fetchone()
    except Exception:
        return None
    return int(row[0])


def _replication(conn) -> list[dict]:
    try:
        rows = conn.execute(
            "SELECT application_name, state, sync_state, "
            "pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) "
            "FROM pg_stat_replication"
        ).fetchall()
    except Exception as exc:
        return [{"error": str(exc).splitlines()[0]}]
    return [
        {
            "application_name": row[0],
            "state": row[1],
            "sync_state": row[2],
            "replay_lag_bytes": None if row[3] is None else int(row[3]),
        }
        for row in rows
    ]


def _queue_reason(reason_queue) -> str | None:
    reason = None
    while True:
        try:
            reason = reason_queue.get_nowait()
        except Empty:
            return reason


def _summarize(path: Path, options: RunOptions, started: float, halted: str | None, writers: list[Writer] | list[WriterStats], prober: Prober, poller: Poller, wal_before, wal_after) -> dict:
    probes = []
    if path.joinpath("probes.jsonl").exists():
        for line in path.joinpath("probes.jsonl").read_text().splitlines():
            if line.strip():
                probes.append(json.loads(line))
    by_op = {}
    for operation in ("new_order", "delivery"):
        rows = [row for row in probes if row["operation"] == operation]
        latencies = [row["visibility_s"] for row in rows if row["visibility_s"] is not None]
        by_op[operation] = {
            "samples": len(rows),
            "timeouts": sum(1 for row in rows if row["timeout"]),
            "partial": sum(1 for row in rows if row["partial_seen"]),
            "unexpected": sum(row["unexpected"] for row in rows),
            "p50_s": percentile(latencies, 0.50),
            "p95_s": percentile(latencies, 0.95),
            "p99_s": percentile(latencies, 0.99),
        }
    commits = Histogram()
    new_orders = prober.new_orders
    deliveries = prober.deliveries
    for writer in writers:
        commits.merge(writer.hist)
        new_orders += writer.new_orders
        deliveries += writer.deliveries
    commits.merge(prober.hist)
    elapsed = max(time.perf_counter() - started, 1e-9)
    total = new_orders + deliveries
    summary = {
        "mode": options.mode,
        "processes": options.processes,
        "writers": options.writers,
        "offered_tx_per_s": options.tx_per_s,
        "offered_changed_rows_per_s": options.tx_per_s * 5,
        "elapsed_s": elapsed,
        "halted": halted,
        "commits": total,
        "new_orders": new_orders,
        "deliveries": deliveries,
        "achieved_tx_per_s": total / elapsed,
        "achieved_changed_rows_per_s": total * 5 / elapsed,
        "commit_latency": commits.to_json(),
        "visibility": by_op,
        "probe_skips": prober.skipped,
        "poll_query_errors": poller.query_errors,
        "poll_spacing_p50_s": percentile(poller.spacing, 0.50),
        "wal_before": wal_before,
        "wal_after": wal_after,
    }
    path.joinpath("summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    return summary


def run_load(settings: Settings, options: RunOptions) -> dict:
    if options.mode not in {"insert-only", "mixed"}:
        raise SystemExit(f"unknown mode {options.mode}")
    if options.tx_per_s <= 0 or options.duration_s <= 0 or options.writers < 1 or options.processes < 1:
        raise SystemExit("tx rate, duration, writers, and processes must be positive")
    needed = int(options.probe_each_per_s * options.duration_s) + 10
    if options.probe_reserve < needed:
        raise SystemExit(f"probe reserve {options.probe_reserve} is below the {needed} delivery probes this run can emit")
    assert_capacity(options.writers, int(options.tx_per_s * options.duration_s / options.writers) + 10)

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    out = options.results / f"run-{stamp}"
    out.mkdir(parents=True, exist_ok=True)
    _log(f"writing {out}")

    conn = _open_pg(settings)
    halt = Halt()
    writers: list[Writer] | list[WriterStats] = []
    procs: list[multiprocessing.Process] = []
    try:
        facts = server_facts(conn)
        wal_before = wal_snapshot(conn)
        start_id, end_id = _seed(conn, options)
        seeded = options.seed_orders + options.probe_reserve
        expected = (seeded, seeded * 3, seeded)
        client = connect_client(
            settings.ch_host,
            settings.ch_port,
            settings.ch_user,
            settings.ch_password,
            settings.ch_database,
            settings.ch_secure,
        )
        surface = ClickHouseSurface(
            client,
            settings.ch_database,
            settings.ch_orders,
            settings.ch_items,
            settings.ch_pending,
        )
        surface.require_walshadow_tables()
        received = surface.ensure_received_at()
        hostname = str(client.query("SELECT hostName(), version()").result_rows[0])
        _log(f"clickhouse {hostname} received_at={received}")
        _wait_for_destination(conn, surface, start_id, end_id, expected)

        poller = Poller(surface, options, halt, out / "probes.jsonl")
        prober = Prober(settings, options, halt, poller, options.seed)
        groups = _writer_groups(options.writers, options.processes)
        ctx = multiprocessing.get_context("spawn")
        stop = ctx.Event()
        reason_queue = ctx.Queue()
        stats_queue = ctx.Queue()
        counters = [(ctx.Value("Q", 0), ctx.Value("Q", 0)) for _ in groups]

        def _forward_stop() -> None:
            halt.wait()
            stop.set()

        threading.Thread(target=_forward_stop, name="stop-forward", daemon=True).start()
        if options.processes == 1:
            writers = [
                Writer(writer_id, settings, options, halt, options.seed) for writer_id in range(options.writers)
            ]
        else:
            for writer_ids, (orders, deliveries) in zip(groups, counters):
                proc = ctx.Process(
                    target=run_writer_group,
                    name=f"writers-{writer_ids[0]}",
                    args=(writer_ids, settings, options, stop, orders, deliveries, stats_queue, reason_queue),
                )
                procs.append(proc)

        def _writer_commits() -> int:
            if procs:
                return sum(int(orders.value) + int(deliveries.value) for orders, deliveries in counters)
            return sum(writer.new_orders + writer.deliveries for writer in writers)

        manifest = {
            "client_host": socket.gethostname(),
            "postgres": facts,
            "clickhouse": hostname,
            "received_at": received,
            "mode": options.mode,
            "offered_tx_per_s": options.tx_per_s,
            "duration_s": options.duration_s,
            "writers": options.writers,
            "processes": options.processes,
            "seed_orders": options.seed_orders,
            "probe_reserve": options.probe_reserve,
            "probe_each_per_s": options.probe_each_per_s,
            "poll_cadence_s": options.poll_cadence_s,
            "timeout_s": options.timeout_s,
            "mix": "10 new-order commits per delivery" if options.mode == "mixed" else "new-order only",
            "schema_and_mix": SCHEMA_AND_MIX,
        }
        (out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
        _log(
            f"starting {options.mode} at {options.tx_per_s:.0f} tx/s "
            f"({options.tx_per_s * 5:.0f} changed rows/s) for {options.duration_s:.0f}s "
            f"with {options.writers} writers in {options.processes} processes"
        )
        poller.start()
        if procs:
            for proc in procs:
                proc.start()
        else:
            for writer in writers:
                writer.start()
        prober.start()
        started = time.perf_counter()
        next_report = started + 10
        while time.perf_counter() - started < options.duration_s and not halt.is_set():
            time.sleep(1)
            now = time.perf_counter()
            failed = [proc.exitcode for proc in procs if proc.exitcode not in (None, 0)]
            if failed and not halt.is_set():
                halt.stop(_queue_reason(reason_queue) or f"writer process exited {failed}")
            elif stop.is_set() and not halt.is_set():
                halt.stop(_queue_reason(reason_queue) or "writer process stopped")
            wal_bytes = _wal_bytes(conn)
            if wal_bytes is not None and wal_bytes > WAL_ABORT_BYTES:
                halt.stop(f"postgres WAL directory grew to {wal_bytes} bytes")
            if now >= next_report:
                commits = _writer_commits() + prober.new_orders + prober.deliveries
                elapsed = now - started
                _log(
                    f"t={elapsed:.0f}s tx/s={commits / elapsed:.0f} "
                    f"commits={commits} probes_done={poller.finished} inflight={poller.pending()} "
                    f"skips={prober.skipped} wal_bytes={wal_bytes} repl={_replication(conn)}"
                )
                next_report = now + 10
            if now - started > 15 and _writer_commits() == 0:
                halt.stop("writers produced no commits in the first 15s")
        else:
            if not halt.is_set():
                halt.stop("duration elapsed")
        _log(f"stopping: {halt.reason}")
        stop.set()
        if procs:
            for proc in procs:
                proc.join(timeout=90)
                if proc.is_alive():
                    proc.terminate()
                    proc.join(timeout=10)
            collected = []
            deadline = time.perf_counter() + 15
            while len(collected) < len(procs) and time.perf_counter() < deadline:
                try:
                    collected.append(stats_queue.get(timeout=1))
                except Empty:
                    continue
            if len(collected) == len(procs):
                writers = [
                    WriterStats(
                        hist=Histogram.from_snapshot(payload["histogram"]),
                        new_orders=int(payload["new_orders"]),
                        deliveries=int(payload["deliveries"]),
                    )
                    for payload in collected
                ]
            else:
                _log(f"writer stats missing for {len(procs) - len(collected)} processes; using live counters")
                writers = [
                    WriterStats(
                        hist=Histogram(),
                        new_orders=sum(int(orders.value) for orders, _deliveries in counters),
                        deliveries=sum(int(deliveries.value) for _orders, deliveries in counters),
                    )
                ]
        else:
            for writer in writers:
                writer.join(timeout=60)
        prober.join(timeout=options.timeout_s + 30)
        drain_deadline = time.perf_counter() + options.timeout_s + 15
        while poller.pending() and time.perf_counter() < drain_deadline:
            time.sleep(0.5)
        poller.join(timeout=30)
        wal_after = wal_snapshot(conn)
        summary = _summarize(out, options, started, halt.reason, writers, prober, poller, wal_before, wal_after)
        summary["result_dir"] = str(out)
        _log(
            f"achieved {summary['achieved_tx_per_s']:.0f} tx/s "
            f"({summary['achieved_changed_rows_per_s']:.0f} changed rows/s) "
            f"commit p99={summary['commit_latency']['p99_s']}"
        )
        for operation, stats in summary["visibility"].items():
            _log(
                f"{operation} samples={stats['samples']} p50={stats['p50_s']} "
                f"p95={stats['p95_s']} p99={stats['p99_s']} "
                f"partial={stats['partial']} timeouts={stats['timeouts']}"
            )
        return summary
    finally:
        for proc in procs:
            if proc.is_alive():
                proc.terminate()
                proc.join(timeout=5)
        conn.close()
