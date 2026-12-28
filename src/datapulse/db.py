"""DuckDB and Parquet view helpers shared by ingest, transform and quality."""

from __future__ import annotations

import datetime as dt
import decimal
import math
import re
from pathlib import Path
from typing import Any

import duckdb

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_RELATION_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$")

GOLD_MODELS: tuple[str, ...] = (
    "daily_metrics",
    "funnel_daily",
    "retention_cohort",
    "hourly_metrics",
)


def quote_ident(name: str) -> str:
    if not _IDENT_RE.match(name):
        raise ValueError(f"unsafe SQL identifier: {name!r}")
    return f'"{name}"'


def quote_relation(relation: str) -> str:
    if not _RELATION_RE.match(relation):
        raise ValueError(f"unsafe SQL relation: {relation!r}")
    return ".".join(quote_ident(part) for part in relation.split("."))


def sql_literal(value: Any) -> str:
    """Render a Python scalar as a SQL literal (only for trusted config/paths)."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("non-finite float cannot be rendered as a SQL literal")
        return repr(value)
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, (dt.datetime, dt.date)):
        return "'" + value.isoformat() + "'"
    if isinstance(value, str):
        return "'" + value.replace("'", "''") + "'"
    raise TypeError(f"unsupported SQL literal type: {type(value)!r}")


def connect(db_path: Path) -> duckdb.DuckDBPyConnection:
    """Open the warehouse database with the project timezone applied."""
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = duckdb.connect(str(path))
    conn.execute("SET TimeZone = 'Asia/Shanghai'")
    return conn


def create_parquet_view(
    conn: duckdb.DuckDBPyConnection, relation: str, parquet_source: str
) -> None:
    """Create a persistent view over a Parquet file or glob."""
    parts = relation.split(".")
    if len(parts) > 1:
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {quote_ident(parts[0])}")
    source = parquet_source.replace("\\", "/")
    conn.execute(
        f"CREATE OR REPLACE VIEW {quote_relation(relation)} AS "
        f"SELECT * FROM read_parquet({sql_literal(source)}, union_by_name = true)"
    )


def _resolved(path: Path) -> str:
    return path.resolve().as_posix()


def register_bronze_views(conn: duckdb.DuckDBPyConnection, store_dir: Path) -> None:
    """(Re)create bronze views over the Parquet files under store_dir."""
    bronze = Path(store_dir) / "bronze"
    required = {
        "bronze.users": bronze / "users" / "users.parquet",
        "bronze.products": bronze / "products" / "products.parquet",
        "bronze.parse_errors": bronze / "parse_errors.parquet",
    }
    for relation, path in required.items():
        if not path.exists():
            raise FileNotFoundError(
                f"missing Bronze file for {relation}: {path}. Run `datapulse ingest` first."
            )
        create_parquet_view(conn, relation, _resolved(path))

    for relation, folder in (
        ("bronze.events", bronze / "events"),
        ("bronze.orders", bronze / "orders"),
    ):
        if not any(folder.glob("dt=*/part-00000.parquet")):
            raise FileNotFoundError(
                f"missing Bronze partitions for {relation} under {folder}. "
                "Run `datapulse ingest` first."
            )
        glob = f"{_resolved(folder)}/dt=*/part-00000.parquet"
        create_parquet_view(conn, relation, glob)


def register_silver_views(conn: duckdb.DuckDBPyConnection, store_dir: Path) -> None:
    """(Re)create silver views over the Parquet files under store_dir.

    Facts and quarantine tables use date-partitioned files
    (``<table>/<YYYY-MM-DD>/part-00000.parquet``); legacy single-file layouts
    are still readable for warehouses built by older versions.
    """
    silver = Path(store_dir) / "silver"
    required_files = {
        "silver.users": silver / "users.parquet",
        "silver.products": silver / "products.parquet",
    }
    for relation, path in required_files.items():
        if not path.exists():
            raise FileNotFoundError(
                f"missing Silver file for {relation}: {path}. Run `datapulse transform` first."
            )
        create_parquet_view(conn, relation, _resolved(path))

    required_tables = {
        "silver.orders": (silver / "orders", silver / "orders.parquet"),
        "silver.events": (silver / "events", silver / "events.parquet"),
        "silver.quarantine_orders": (
            silver / "quarantine" / "orders",
            silver / "quarantine" / "orders.parquet",
        ),
        "silver.quarantine_events": (
            silver / "quarantine" / "events",
            silver / "quarantine" / "events.parquet",
        ),
    }
    for relation, (partition_dir, legacy_file) in required_tables.items():
        source = _parquet_source(partition_dir, legacy_file)
        if source is None:
            raise FileNotFoundError(
                f"missing Silver file for {relation}: {partition_dir}. "
                "Run `datapulse transform` first."
            )
        create_parquet_view(conn, relation, source)


def register_gold_views(conn: duckdb.DuckDBPyConnection, store_dir: Path) -> None:
    """(Re)create gold views over partitioned or legacy Gold Parquet files."""
    gold = Path(store_dir) / "gold"
    for name in GOLD_MODELS:
        source = _parquet_source(gold / name, gold / f"{name}.parquet")
        if source is None:
            raise FileNotFoundError(
                f"missing Gold file for gold.{name}: {gold / name}. "
                "Run `datapulse gold` first."
            )
        create_parquet_view(conn, f"gold.{name}", source)


def _parquet_source(partition_dir: Path, legacy_file: Path) -> str | None:
    if partition_dir.is_dir() and any(
        partition_dir.glob("*/part-00000.parquet")
    ):
        return f"{_resolved(partition_dir)}/*/part-00000.parquet"
    if legacy_file.is_file():
        return _resolved(legacy_file)
    return None
