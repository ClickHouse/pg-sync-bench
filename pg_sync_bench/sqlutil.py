"""Identifier checks for SQL that cannot use bound parameters."""

from __future__ import annotations

import re

_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def clickhouse_table(name: str) -> str:
    parts = name.split(".")
    if not parts or any(_IDENT.fullmatch(part) is None for part in parts):
        raise ValueError(f"unsafe ClickHouse table name: {name!r}")
    return ".".join(f"`{part}`" for part in parts)


def id_list(ids: list[int]) -> str:
    if not ids:
        raise ValueError("id list is empty")
    for value in ids:
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise ValueError(f"unsafe order id: {value!r}")
    return "(" + ",".join(str(value) for value in ids) + ")"
