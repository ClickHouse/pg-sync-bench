"""Exact percentiles for probe samples and a histogram for commit latency."""

from __future__ import annotations

import bisect
import threading
from dataclasses import dataclass, field


def percentile(values: list[float], p: float) -> float | None:
    if not values:
        return None
    if not 0 <= p <= 1:
        raise ValueError("p must be between 0 and 1")
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = p * (len(ordered) - 1)
    lo = int(rank)
    hi = min(lo + 1, len(ordered) - 1)
    frac = rank - lo
    return ordered[lo] * (1 - frac) + ordered[hi] * frac


# Upper edges in seconds. The last bucket is unbounded.
_EDGES = (
    0.0002,
    0.0005,
    0.001,
    0.002,
    0.005,
    0.01,
    0.02,
    0.05,
    0.1,
    0.2,
    0.5,
    1,
    2,
    5,
    10,
    30,
    60,
    120,
)


@dataclass
class Histogram:
    edges: tuple[float, ...] = _EDGES
    counts: list[int] = field(default_factory=list)
    n: int = 0
    total: float = 0.0
    min_s: float | None = None
    max_s: float | None = None
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def __post_init__(self) -> None:
        if not self.counts:
            self.counts = [0] * (len(self.edges) + 1)

    def add(self, seconds: float) -> None:
        if seconds < 0:
            raise ValueError("latency must be >= 0")
        idx = bisect.bisect_left(self.edges, seconds)
        with self._lock:
            self.counts[idx] += 1
            self.n += 1
            self.total += seconds
            self.min_s = seconds if self.min_s is None else min(self.min_s, seconds)
            self.max_s = seconds if self.max_s is None else max(self.max_s, seconds)

    def merge(self, other: "Histogram") -> None:
        if other.edges != self.edges:
            raise ValueError("histogram edges differ")
        with self._lock:
            for idx, count in enumerate(other.counts):
                self.counts[idx] += count
            self.n += other.n
            self.total += other.total
            if other.min_s is not None:
                self.min_s = other.min_s if self.min_s is None else min(self.min_s, other.min_s)
            if other.max_s is not None:
                self.max_s = other.max_s if self.max_s is None else max(self.max_s, other.max_s)

    def mean(self) -> float | None:
        if self.n == 0:
            return None
        return self.total / self.n

    def percentile(self, p: float) -> float | None:
        """Linear interpolation inside the bucket that holds rank p*(n-1)."""

        if self.n == 0:
            return None
        if not 0 <= p <= 1:
            raise ValueError("p must be between 0 and 1")
        if self.n == 1:
            return self.min_s
        target = p * (self.n - 1)
        seen = 0
        lower = 0.0
        for idx, count in enumerate(self.counts):
            if count == 0:
                if idx < len(self.edges):
                    lower = self.edges[idx]
                continue
            upper = self.edges[idx] if idx < len(self.edges) else max(self.max_s or lower, lower)
            if seen + count - 1 >= target:
                frac = (target - seen) / count
                return lower + (upper - lower) * frac
            seen += count
            lower = upper
        return self.max_s

    def to_json(self) -> dict:
        return {
            "edges_s": list(self.edges),
            "counts": list(self.counts),
            "n": self.n,
            "total_s": self.total,
            "min_s": self.min_s,
            "max_s": self.max_s,
            "mean_s": self.mean(),
            "p50_s": self.percentile(0.50),
            "p95_s": self.percentile(0.95),
            "p99_s": self.percentile(0.99),
        }

    @classmethod
    def from_snapshot(cls, payload: dict) -> "Histogram":
        hist = cls(edges=tuple(payload["edges_s"]))
        counts = list(payload["counts"])
        if len(counts) != len(hist.counts):
            raise ValueError("histogram snapshot length does not match its edges")
        hist.counts = counts
        hist.n = int(payload["n"])
        hist.total = float(payload["total_s"])
        hist.min_s = payload["min_s"]
        hist.max_s = payload["max_s"]
        return hist


def writer_tx_rate(rows_per_s: float, writers: int, probe_each_per_s: float) -> float:
    """Per-writer transaction rate after reserving probe transactions.

    Each commit changes five rows. Probe new-order and delivery samples are part
    of the offered rate, so writer pacing is reduced by that amount.
    """

    if rows_per_s <= 0:
        raise ValueError("rows_per_s must be > 0")
    if writers < 1:
        raise ValueError("writers must be >= 1")
    if probe_each_per_s < 0:
        raise ValueError("probe_each_per_s must be >= 0")
    total_tx = rows_per_s / 5
    probe_tx = probe_each_per_s * 2
    if probe_tx >= total_tx:
        raise ValueError(
            f"probe rate {probe_tx:.3f} tx/s is not below the offered {total_tx:.3f} tx/s"
        )
    return (total_tx - probe_tx) / writers
