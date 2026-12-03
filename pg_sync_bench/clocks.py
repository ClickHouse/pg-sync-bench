"""Clock-offset estimate used only for ingest-stage diagnostics."""

from __future__ import annotations


def clickhouse_minus_postgres(
    local_pg_mid: float,
    pg_epoch: float,
    local_ch_mid: float,
    ch_epoch: float,
) -> float:
    """Return ClickHouse clock minus Postgres clock, in seconds.

    local_*_mid are the local epoch times at the midpoint of each round trip.
    pg_epoch and ch_epoch are the server clocks as Unix seconds.
    """

    return (ch_epoch - local_ch_mid) - (pg_epoch - local_pg_mid)
