"""Load connection settings from environment variables, .env, and optional TOML."""

from __future__ import annotations

import os
import tomllib
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse


@dataclass(frozen=True)
class Settings:
    pg_host: str
    pg_port: int
    pg_user: str
    pg_password: str
    pg_database: str
    pg_sslmode: str
    ch_host: str
    ch_port: int
    ch_user: str
    ch_password: str
    ch_database: str
    ch_secure: bool
    ch_orders: str
    ch_items: str
    ch_pending: str

    def redacted(self) -> dict:
        return {
            "pg_host": self.pg_host,
            "pg_port": self.pg_port,
            "pg_user": self.pg_user,
            "pg_database": self.pg_database,
            "pg_sslmode": self.pg_sslmode,
            "ch_host": self.ch_host,
            "ch_port": self.ch_port,
            "ch_user": self.ch_user,
            "ch_database": self.ch_database,
            "ch_secure": self.ch_secure,
            "ch_orders": self.ch_orders,
            "ch_items": self.ch_items,
            "ch_pending": self.ch_pending,
        }


def load_dotenv(path: Path, target: dict[str, str] | None = None) -> None:
    if not path.exists():
        return
    store = os.environ if target is None else target
    for raw in path.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        store.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def load_toml(path: Path) -> dict[str, dict]:
    if not path.exists():
        return {}
    data = tomllib.loads(path.read_text())
    return data if isinstance(data, dict) else {}


def parse_clickhouse_endpoint(value: str) -> tuple[str, int | None, bool | None]:
    text = value.strip()
    if not text:
        return "", None, None
    if "://" not in text:
        return text, None, None
    parsed = urlparse(text)
    host = parsed.hostname or ""
    secure = parsed.scheme == "https"
    return host, parsed.port, secure


def _pick(env: dict[str, str], env_name: str, toml_value, default: str = "") -> str:
    raw = env.get(env_name, "").strip()
    if raw:
        return raw
    if toml_value is not None and str(toml_value).strip():
        return str(toml_value).strip()
    return default


def load_settings(dotenv: Path | None = None, toml_path: Path | None = None) -> Settings:
    env = dict(os.environ)
    if dotenv is not None:
        load_dotenv(dotenv, target=env)
    cfg = load_toml(toml_path) if toml_path is not None else {}
    pg = cfg.get("postgres") if isinstance(cfg.get("postgres"), dict) else {}
    ch = cfg.get("clickhouse") if isinstance(cfg.get("clickhouse"), dict) else {}

    raw_ch_host = _pick(env, "CLICKHOUSE_HOST", ch.get("host"))
    host, port, secure = parse_clickhouse_endpoint(raw_ch_host)
    if secure is None:
        raw_secure = env.get("CLICKHOUSE_SECURE", "").strip().lower()
        if raw_secure in {"0", "false", "no"}:
            secure = False
        elif raw_secure in {"1", "true", "yes"}:
            secure = True
        elif isinstance(ch.get("secure"), bool):
            secure = ch["secure"]
        else:
            secure = True

    return Settings(
        pg_host=_pick(env, "POSTGRES_HOST", pg.get("host")),
        pg_port=int(_pick(env, "POSTGRES_PORT", pg.get("port"), "5432")),
        pg_user=_pick(env, "POSTGRES_USER", pg.get("user"), "postgres"),
        pg_password=_pick(env, "POSTGRES_PASSWORD", pg.get("password")),
        pg_database=_pick(env, "POSTGRES_DB", pg.get("database"), "postgres"),
        pg_sslmode=_pick(env, "POSTGRES_SSLMODE", pg.get("sslmode"), "require"),
        ch_host=host,
        ch_port=port or int(_pick(env, "CLICKHOUSE_PORT", ch.get("port"), "8443")),
        ch_user=_pick(env, "CLICKHOUSE_USERNAME", ch.get("user"), "default"),
        ch_password=_pick(env, "CLICKHOUSE_PASSWORD", ch.get("password")),
        ch_database=_pick(env, "CLICKHOUSE_DATABASE", ch.get("database"), "default"),
        ch_secure=secure,
        ch_orders=_pick(env, "CLICKHOUSE_ORDERS_TABLE", ch.get("orders_table"), "public_orders"),
        ch_items=_pick(env, "CLICKHOUSE_ITEMS_TABLE", ch.get("order_items_table"), "public_order_items"),
        ch_pending=_pick(env, "CLICKHOUSE_PENDING_TABLE", ch.get("pending_orders_table"), "public_pending_orders"),
    )
