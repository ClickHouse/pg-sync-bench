"""Command line for the WalShadow visibility benchmark."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from pg_sync_bench.config import load_settings
from pg_sync_bench.smoke import run_smoke


def _add_connection_flags(parser: argparse.ArgumentParser, *, suppress_default: bool) -> None:
    default = argparse.SUPPRESS if suppress_default else None
    parser.add_argument(
        "--env",
        type=Path,
        default=default,
        help="dotenv file with POSTGRES_* and CLICKHOUSE_* settings (default: .env)",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=default,
        help="optional TOML file with [postgres] and [clickhouse] settings (default: config.toml)",
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="pg-sync-bench",
        description="Measure commit-to-correct-result latency from Postgres into ClickHouse.",
    )
    _add_connection_flags(parser, suppress_default=False)
    sub = parser.add_subparsers(dest="command", required=True)

    smoke = sub.add_parser(
        "smoke",
        help="validate New-Order, Delivery, rollback, and destination visibility",
    )
    _add_connection_flags(smoke, suppress_default=True)
    smoke.add_argument("--results", type=Path, default=Path("results"))

    run = sub.add_parser("run", help="sustained load and ClickHouse visibility probes")
    _add_connection_flags(run, suppress_default=True)
    run.add_argument("--mode", choices=("insert-only", "mixed"), default="mixed")
    run.add_argument("--tx-per-s", type=float, required=True, help="offered committed transactions/s (5 rows/tx)")
    run.add_argument("--duration", type=float, default=1800, help="steady-state window in seconds")
    run.add_argument("--writers", type=int, default=80, help="total Postgres writer connections")
    run.add_argument("--processes", type=int, default=1, help="worker processes splitting --writers")
    run.add_argument("--seed", type=int, default=1, help="deterministic data generator seed")
    run.add_argument("--seed-orders", type=int, default=100_000, help="initial background orders")
    run.add_argument("--probe-reserve", type=int, default=5_000, help="initial orders reserved for delivery probes")
    run.add_argument("--probe-each-per-s", type=float, default=2.0, help="probes/s per transaction type")
    run.add_argument("--poll-cadence", type=float, default=0.1, help="ClickHouse poll interval in seconds")
    run.add_argument("--timeout", type=float, default=30.0, help="per-probe visibility timeout in seconds")
    run.add_argument("--results", type=Path, default=Path("results"))

    args = parser.parse_args(argv)
    env_path = args.env if args.env is not None else Path(".env")
    cfg_path = args.config if args.config is not None else Path("config.toml")
    settings = load_settings(
        dotenv=env_path if env_path.exists() else None,
        toml_path=cfg_path if cfg_path.exists() else None,
    )
    if args.command == "smoke":
        report = run_smoke(settings, args.results)
        printable = {key: value for key, value in report.items() if key != "settings"}
        print(json.dumps(printable, indent=2, default=str))
    elif args.command == "run":
        from pg_sync_bench.runner import RunOptions, run_load

        summary = run_load(
            settings,
            RunOptions(
                mode=args.mode,
                tx_per_s=args.tx_per_s,
                duration_s=args.duration,
                writers=args.writers,
                seed=args.seed,
                seed_orders=args.seed_orders,
                probe_reserve=args.probe_reserve,
                probe_each_per_s=args.probe_each_per_s,
                poll_cadence_s=args.poll_cadence,
                timeout_s=args.timeout,
                results=args.results,
                processes=args.processes,
            ),
        )
        print(json.dumps(summary, indent=2, default=str))


if __name__ == "__main__":
    main()
