# pg-sync-bench

`pg-sync-bench` measures how quickly committed PostgreSQL transactions become queryable with accurate multi-table results in ClickHouse under sustained OLTP write load, alongside the commit latency observed by PostgreSQL clients.

It was built to benchmark [WalShadow](https://github.com/ClickHouse/walshadow) replicating from [ClickHouse Managed Postgres](https://clickhouse.com/docs/products/managed-postgres/overview) into [ClickHouse Cloud](https://clickhouse.com/docs/get-started/setup/cloud), and works against any PostgreSQL 16+ source and ClickHouse destination using WalShadow's `ReplacingMergeTree(_lsn, _is_deleted)` (or `SharedReplacingMergeTree`) table layout.

## What it measures

The benchmark separates three timings that are often conflated:

1. **End-to-end correct-row visibility (headline metric).** Timed on a single monotonic clock (`time.perf_counter()`) on an in-region client, from the moment PostgreSQL acknowledges `COMMIT` to the completion of the first `SELECT ... FINAL` query where all 5 changed rows across `orders`, `order_items`, and `pending_orders` match the expected post-commit state. This number includes poll wait, network round-trip time, and `FINAL` query execution, without subtracting half the poll interval.
2. **ClickHouse block ingest lag (`_received_at - _commit_ts`).** Before the timed window begins, the runner adds a ClickHouse-only materialized column (`_received_at DateTime64(6, 'UTC') MATERIALIZED nowInBlock64(6, 'UTC')`) to each mirrored table. Comparing `_received_at` against WalShadow's `_commit_ts` isolates server-side pipeline delivery into ClickHouse prior to object-storage part commit, cross-table completion, and client polling (subject to clock offset between the two services).
3. **PostgreSQL commit latency.** Client-side round-trip duration of each single-statement CTE transaction (`New-Order` or `Delivery` in autocommit mode), aggregated across all writer processes and recorded per probe.

```text
Postgres COMMIT ack ──► WalShadow encodes & sends block ──► ClickHouse commits part ──► Next poll runs SELECT ... FINAL across 3 tables
                    │                                   │                                                                               │
                    └────── Ingest lag (server) ────────┘                                                                               │
                    └─────────────────────────────────────── End-to-end correct-row visibility (client monotonic clock) ────────────────┘
```

### Conservative visibility intervals

Every visibility probe records raw `start` and `end` monotonic timestamps for each ClickHouse poll:

- **`bounded`:** At least one earlier poll returned a valid pre-commit (`old` / `absent`) or `partial` state. The true moment the transaction became completely queryable lies inside `[last_stale_poll_start - commit_ack, first_correct_poll_end - commit_ack]`.
- **`upper`:** The first poll already returned the complete post-commit state, so only the upper bound `first_correct_poll_end - commit_ack` is known.
- **`timeout`:** No qualifying response arrived within `--timeout` seconds. Query errors are counted separately and never treated as stale reads.

## Workload and schema

The workload models an e-commerce order lifecycle across three logged PostgreSQL tables without foreign keys:

```sql
CREATE TABLE orders (
    id BIGINT PRIMARY KEY,
    writer_id INTEGER NOT NULL,
    version INTEGER NOT NULL,
    status SMALLINT NOT NULL,
    customer_id INTEGER NOT NULL,
    amount INTEGER NOT NULL,
    order_ts TIMESTAMPTZ NOT NULL,
    delivered_ts TIMESTAMPTZ,
    payload TEXT NOT NULL
);

CREATE TABLE order_items (
    order_id BIGINT NOT NULL,
    item_no SMALLINT NOT NULL,
    version INTEGER NOT NULL,
    sku INTEGER NOT NULL,
    quantity SMALLINT NOT NULL,
    price INTEGER NOT NULL,
    delivery_ts TIMESTAMPTZ,
    payload TEXT NOT NULL,
    PRIMARY KEY (order_id, item_no)
);

CREATE TABLE pending_orders (
    order_id BIGINT PRIMARY KEY,
    writer_id INTEGER NOT NULL,
    enqueued_ts TIMESTAMPTZ NOT NULL,
    payload TEXT NOT NULL
);
```

Every column value (including 64-character hexadecimal payloads) is a deterministic function of `(seed, order_id, item_no)`. The prober computes the exact expected row state locally without reading rows back from PostgreSQL.

### Transactions and modes

Both transaction types modify **5 rows** in a single autocommit CTE statement (one network round trip per commit):

- **`New-Order` (5 inserts):** Inserts 1 row into `orders` (`version = 1, status = 0, delivered_ts = NULL`), 3 rows (`item_no` 1, 2, 3) into `order_items` (`version = 1, delivery_ts = NULL`), and 1 row into `pending_orders`.
- **`Delivery` (4 updates + 1 delete):** Updates the `orders` row to `version = 2, status = 1, delivered_ts = order_ts + 1 day`, updates all 3 `order_items` rows to `version = 2` with the same `delivery_ts`, and deletes the `pending_orders` row. Verifies affected counts `(1, 3, 1)` on return.

Two workload modes are supported via `--mode`:

- **`mixed` (default):** 10 `New-Order` commits per `Delivery` commit. Each writer delivers the oldest undelivered order in its own seed slice first, then drains a FIFO queue of orders it inserted during the run.
- **`insert-only`:** `New-Order` transactions only.

### Disjoint key layout

Background writers, visibility probes, and smoke checks operate on non-overlapping `order_id` ranges so writers never lock or mutate an order under observation:

| Range | Purpose |
| --- | --- |
| `1 .. seed_orders` | Initial undelivered orders partitioned evenly across `--writers` for background `Delivery` work |
| `seed_orders + 1 .. seed_orders + probe_reserve` | Initial undelivered orders reserved exclusively for `Delivery` visibility probes |
| `1_000_000_000 * (writer_id + 1) + seq` | `New-Order` rows inserted by background `writer_id` (`0 .. writers - 1`) |
| `7_000_000_000_001`, `7_000_000_000_002` | `smoke` command test keys (`New-Order` / `Delivery` and `ROLLBACK`) |
| `8_000_000_000_000 + index` | `New-Order` visibility probes |

### Destination polling and classification

Pending probe IDs are batched into a single ClickHouse query per poll cycle (default `100 ms` cadence) joining all three mirrored tables via `UNION ALL` with `FINAL` and `_is_deleted = 0`:

| Operation | Classification | Meaning |
| --- | --- | --- |
| `New-Order` | `absent` | None of the 5 rows are visible yet |
| `New-Order` | `partial` | Some, but not all, of the order, 3 items, and pending row are visible |
| `New-Order` | `visible` | **Qualifying state:** order, all 3 items, and pending row match expected values |
| `Delivery` | `old` | Undelivered version 1 state (order + 3 items + pending row) is still intact |
| `Delivery` | `partial` | Mix of version 1 and version 2 rows, or delete visible before updates (or vice versa) |
| `Delivery` | `complete` | **Qualifying state:** order + 3 items show version 2 and `pending_orders` row is absent in the same response |
| Either | `unexpected` | Duplicate keys after `FINAL` or column values matching neither pre- nor post-commit state |

For `Delivery` probes, the prober first confirms ClickHouse shows the `old` undelivered state before issuing the timed PostgreSQL `Delivery` commit, and records `update_latency_s`, `delete_latency_s`, and `visibility_s` (`complete`) separately.

## Requirements and client placement

- **Python:** 3.11 or newer.
- **PostgreSQL:** 16+ with `wal_level = logical`.
- **ClickHouse + WalShadow:** Replicating `public.orders`, `public.order_items`, and `public.pending_orders` into ClickHouse (`public_orders`, `public_order_items`, `public_pending_orders` by default). The ClickHouse user needs `SELECT` and `ALTER TABLE ... ADD COLUMN` privileges on the three destination tables so the runner can ensure `_received_at` exists.
- **In-region client VM:** Run `pg-sync-bench run` from a compute instance in the **same cloud region** as PostgreSQL and ClickHouse. Both end-to-end visibility and PostgreSQL commit latency include client network round-trip time; running from a remote laptop inflates every poll and commit by WAN latency (use laptop runs only for functional `smoke` checks).
- **Multi-process writers (`--processes`):** A single Python interpreter saturates its GIL at roughly 4,500 `psycopg` commits/s. For higher offered rates, split `--writers` across multiple worker processes (around 2,500 to 4,000 commits/s per process, such as `--processes 4 --writers 320` for 10,000 commits/s).

> **Warning:** `pg-sync-bench run` executes `TRUNCATE orders, order_items, pending_orders` on the target PostgreSQL database before loading fresh seed data via `COPY`. Run it only against dedicated benchmark tables/databases. The runner also monitors `pg_ls_waldir()` every second and halts automatically if on-disk PostgreSQL WAL exceeds 40 GiB.

## Quickstart

### 1. Install

```bash
git clone https://github.com/ClickHouse/pg-sync-bench.git
cd pg-sync-bench
python3.12 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
pytest
```

### 2. Configure endpoints

Copy `.env.example` to `.env` (gitignored) and fill in your PostgreSQL and ClickHouse connection details:

```bash
cp .env.example .env
chmod 600 .env
```

Alternatively, copy `config.example.toml` to `config.toml` and pass `--config config.toml`. Shell environment variables take precedence over `.env`, which takes precedence over `config.toml`.

### 3. Validate with `smoke`

Before starting a sustained load, verify source schema creation, `New-Order`, `Delivery`, `ROLLBACK`, WalShadow replication, and `_received_at` column setup:

```bash
# If tables do not exist yet, run smoke once to create the Postgres schema,
# enable/add public.orders, public.order_items, public.pending_orders in WalShadow,
# then re-run smoke to verify end-to-end visibility.
pg-sync-bench smoke
```

A healthy smoke report prints `source_ok: true`, `destination.ready: true`, `destination.new_order.final_kind: "visible"`, and `destination.delivery.final_kind: "complete"`.

### 4. Run a sustained benchmark

Offer 10,000 committed transactions/s (50,000 changed rows/s) in `mixed` mode for 30 minutes across 4 worker processes and 320 persistent PostgreSQL connections:

```bash
pg-sync-bench run \
  --mode mixed \
  --tx-per-s 10000 \
  --duration 1800 \
  --writers 320 \
  --processes 4
```

At startup, `run` truncates the three source tables, loads `seed_orders + probe_reserve` rows via `COPY`, and waits until ClickHouse `FINAL` row counts match PostgreSQL on two consecutive checks before starting the timed load.

## CLI reference

### `pg-sync-bench smoke`

| Flag | Default | Description |
| --- | --- | --- |
| `--env PATH` | `.env` | Path to dotenv file |
| `--config PATH` | `config.toml` | Optional path to TOML config file |
| `--results DIR` | `results` | Directory where `smoke-<UTC>.json` is written |

### `pg-sync-bench run`

| Flag | Default | Description |
| --- | --- | --- |
| `--mode {mixed,insert-only}` | `mixed` | `10:1` `New-Order` to `Delivery` mix, or `New-Order` only |
| `--tx-per-s FLOAT` | *(required)* | Total offered transactions/s (`changed_rows_per_s = 5 * tx_per_s`) |
| `--duration FLOAT` | `1800` | Timed steady-state duration in seconds |
| `--writers INT` | `80` | Total persistent PostgreSQL writer connections |
| `--processes INT` | `1` | Separate worker processes splitting `--writers` |
| `--seed INT` | `1` | Deterministic row generator seed |
| `--seed-orders INT` | `100000` | Initial background orders (`1 .. seed_orders`) |
| `--probe-reserve INT` | `5000` | Initial orders reserved for `Delivery` probes (must exceed `probe_each_per_s * duration`) |
| `--probe-each-per-s FLOAT` | `2.0` | Visibility probes/s per operation (`New-Order` and `Delivery`) |
| `--poll-cadence FLOAT` | `0.1` | ClickHouse batched poll interval in seconds |
| `--timeout FLOAT` | `30.0` | Per-probe visibility timeout in seconds |
| `--results DIR` | `results` | Output parent directory |
| `--env PATH` | `.env` | Path to dotenv file |
| `--config PATH` | `config.toml` | Optional path to TOML config file |

## Output artifacts

Each run writes a timestamped directory `results/run-<YYYYMMDDTHHMMSSZ>/`:

- **`manifest.json`:** Client hostname, PostgreSQL version and `wal_level`, ClickHouse replica hostname and version, `_received_at` column status, all CLI parameters, and the textual schema/workload description.
- **`probes.jsonl`:** One JSON object per completed probe containing `order_id`, `operation` (`new_order` or `delivery`), `commit_s`, `visibility_s`, `interval_low_s`, `interval_high_s`, `interval_kind` (`upper`, `bounded`, `timeout`), `partial_seen`, `update_latency_s`, `delete_latency_s`, `polls`, and `final_kind`.
- **`summary.json`:** Offered vs achieved `tx_per_s` and `changed_rows_per_s`, total `new_orders` and `deliveries`, merged writer + prober `commit_latency` histogram (`mean_s`, `p50_s`, `p95_s`, `p99_s`), `visibility` percentiles (`p50_s`, `p95_s`, `p99_s`, `partial`, `timeouts`, `unexpected`) by operation, `poll_spacing_p50_s`, and `pg_stat_wal` byte/record counters before and after the run.

### Querying per-minute ClickHouse ingest lag

To inspect server-side ingest lag (`_received_at - _commit_ts`) by minute and operation kind in ClickHouse after a run, adjust the UTC timestamps to match your run window:

```sql
SELECT
    kind,
    toStartOfMinute(_commit_ts) AS bucket,
    round(quantileExact(0.50)(lag_ms), 1) AS p50_ms,
    round(quantileExact(0.95)(lag_ms), 1) AS p95_ms,
    round(quantileExact(0.99)(lag_ms), 1) AS p99_ms,
    count() AS rows
FROM (
    SELECT
        _commit_ts,
        multiIf(version = 1, 'insert', version = 2, 'update', 'other') AS kind,
        dateDiff('millisecond', _commit_ts, _received_at) AS lag_ms
    FROM public_orders
    WHERE _commit_ts >= toDateTime64('2026-11-25 15:55:00', 6, 'UTC')
      AND _commit_ts <  toDateTime64('2026-11-25 16:25:00', 6, 'UTC')
      AND _is_deleted = 0
    UNION ALL
    SELECT
        _commit_ts,
        'delete' AS kind,
        dateDiff('millisecond', _commit_ts, _received_at) AS lag_ms
    FROM public_pending_orders
    WHERE _commit_ts >= toDateTime64('2026-11-25 15:55:00', 6, 'UTC')
      AND _commit_ts <  toDateTime64('2026-11-25 16:25:00', 6, 'UTC')
      AND _is_deleted = 1
)
GROUP BY kind, bucket
ORDER BY kind, bucket;
```

## Reference 30-minute run

Reference numbers from an AWS `us-east-2` run (`--mode mixed --tx-per-s 10000 --duration 1800 --writers 320 --processes 4`):

- **PostgreSQL source:** ClickHouse Managed Postgres `r8id.xlarge` (4 vCPUs, local NVMe SSD, PostgreSQL 18.7), synchronous multi-AZ HA (`synchronous_commit = on`, 2 quorum standbys).
- **Replication:** WalShadow v0.2.0.
- **ClickHouse destination:** ClickHouse Cloud (3 replicas, `SharedReplacingMergeTree`).
- **Sustained throughput:** **9,877 commits/s** (**49,387 changed rows/s**) over 1,801 s; 17,789,485 total commits (16,169,476 `New-Order` + 1,620,009 `Delivery`), 23.77 GB WAL generated, 0 errors, 0 probe timeouts.

| Metric | p50 | p95 | p99 |
| --- | --- | --- | --- |
| PostgreSQL commit latency (320 writers, sync HA) | 4.2 ms | 15.9 ms | 41.9 ms |
| PostgreSQL commit latency (probe connection, per-minute range) | 2.5–3.0 ms | 5.2–13.8 ms | 8.5–32.7 ms |
| ClickHouse block ingest lag (`_received_at - _commit_ts`) | 308 ms | 538 ms | 561 ms |
| End-to-end `New-Order` visibility (`FINAL`, 100 ms poll) | 597 ms | 837 ms | 894 ms |
| End-to-end `Delivery` visibility (`FINAL`, 100 ms poll) | 592 ms | 842 ms | 892 ms |

## License

Apache License 2.0. See [LICENSE](LICENSE).
