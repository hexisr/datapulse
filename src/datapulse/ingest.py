"""Landing -> Bronze ingestion with tolerant event parsing.

This is a deliberately simple, full-rebuild ingest for the MVP:

* JSONL events are parsed line by line; malformed lines or non-object JSON values
  are written to a parse-error side output instead of aborting the batch.
* CSV orders/dimensions are read as strings. Type casting and business-rule
  validation happen in the Silver layer.
* Bronze Parquet files carry ingestion metadata (source file, line number,
  landing date, ingest timestamp) so downstream layers stay traceable.
"""

from __future__ import annotations

import csv
import json
import shutil
from collections import Counter
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from datapulse.db import connect, register_bronze_views
from datapulse.generate import (
    EVENT_FIELDS,
    ORDER_FIELDS,
    PRODUCT_FIELDS,
    USER_FIELDS,
)

_META_FIELDS = [
    pa.field("landing_date", pa.date32(), nullable=False),
    pa.field("source_file", pa.string(), nullable=False),
    pa.field("line_no", pa.int32(), nullable=False),
    pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
]

EVENTS_BRONZE_SCHEMA = pa.schema(
    [pa.field(name, pa.string()) for name in EVENT_FIELDS] + _META_FIELDS
)
ORDERS_BRONZE_SCHEMA = pa.schema(
    [pa.field(name, pa.string()) for name in ORDER_FIELDS] + _META_FIELDS
)
USERS_BRONZE_SCHEMA = pa.schema(
    [pa.field(name, pa.string()) for name in USER_FIELDS]
    + [
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("line_no", pa.int32(), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)
PRODUCTS_BRONZE_SCHEMA = pa.schema(
    [pa.field(name, pa.string()) for name in PRODUCT_FIELDS]
    + [
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("line_no", pa.int32(), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)
PARSE_ERROR_SCHEMA = pa.schema(
    [
        pa.field("source", pa.string(), nullable=False),
        pa.field("source_file", pa.string(), nullable=False),
        pa.field("landing_date", pa.date32(), nullable=False),
        pa.field("line_no", pa.int32(), nullable=False),
        pa.field("raw_line", pa.string()),
        pa.field("error", pa.string(), nullable=False),
        pa.field("ingested_at", pa.timestamp("us", tz="UTC"), nullable=False),
    ]
)


def _as_string(value: Any) -> str | None:
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, (bool, int, float)):
        return str(value)
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def _table(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.Table:
    return pa.Table.from_pylist(rows, schema=schema)


def _write_parquet(table: pa.Table, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, str(path), compression="zstd")


def _landing_date_from_path(path: Path) -> date:
    parent = path.parent.name
    if not parent.startswith("dt="):
        raise ValueError(f"expected a dt=YYYY-MM-DD partition directory, got: {path}")
    return date.fromisoformat(parent[3:])


def _read_dimension(
    path: Path,
    fieldnames: tuple[str, ...],
    raw_dir: Path,
    ingested_at: datetime,
) -> list[dict[str, Any]]:
    if not path.exists():
        raise FileNotFoundError(f"missing raw dimension file: {path}")
    source_file = path.relative_to(raw_dir).as_posix()
    records: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            raise ValueError(f"empty CSV file: {path}")
        missing = [name for name in fieldnames if name not in reader.fieldnames]
        if missing:
            raise ValueError(f"{path} is missing required columns: {missing}")
        for line_no, row in enumerate(reader, start=2):
            record: dict[str, Any] = {}
            for name in fieldnames:
                value = row.get(name)
                record[name] = None if value in (None, "") else value
            record["source_file"] = source_file
            record["line_no"] = line_no
            record["ingested_at"] = ingested_at
            records.append(record)
    return records


def _read_orders_file(
    path: Path,
    raw_dir: Path,
    ingested_at: datetime,
    parse_errors: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    landing_date = _landing_date_from_path(path)
    source_file = path.relative_to(raw_dir).as_posix()
    records: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader, None)
        if header is None:
            parse_errors.append(
                _parse_error("orders", source_file, landing_date, 1, "", "empty_file",
                             ingested_at)
            )
            return records
        missing = [name for name in ORDER_FIELDS if name not in header]
        if missing:
            raise ValueError(f"{path} is missing required columns: {missing}")
        for line_no, cells in enumerate(reader, start=2):
            if len(cells) != len(header):
                parse_errors.append(
                    _parse_error(
                        "orders", source_file, landing_date, line_no, ",".join(cells),
                        f"column_count_mismatch: expected {len(header)}, got {len(cells)}",
                        ingested_at,
                    )
                )
                continue
            row = dict(zip(header, cells, strict=True))
            record: dict[str, Any] = {
                name: (None if row.get(name) in (None, "") else row.get(name))
                for name in ORDER_FIELDS
            }
            record.update(
                landing_date=landing_date,
                source_file=source_file,
                line_no=line_no,
                ingested_at=ingested_at,
            )
            records.append(record)
    return records


def _parse_error(
    source: str,
    source_file: str,
    landing_date: date,
    line_no: int,
    raw_line: str,
    error: str,
    ingested_at: datetime,
) -> dict[str, Any]:
    return {
        "source": source,
        "source_file": source_file,
        "landing_date": landing_date,
        "line_no": line_no,
        "raw_line": raw_line,
        "error": error,
        "ingested_at": ingested_at,
    }


def _event_partitions(raw_dir: Path) -> list[Path]:
    files = sorted((raw_dir / "events").glob("dt=*/part-*.jsonl"))
    if not files:
        raise FileNotFoundError(f"no raw event files found under {raw_dir / 'events'}")
    return files


def _order_partitions(raw_dir: Path) -> list[Path]:
    files = sorted((raw_dir / "orders").glob("dt=*/part-*.csv"))
    if not files:
        raise FileNotFoundError(f"no raw order files found under {raw_dir / 'orders'}")
    return files


def ingest_landing(raw_dir: Path, store_dir: Path, db_path: Path) -> dict[str, Any]:
    """Read Landing files, rebuild Bronze Parquet files and register views."""
    raw = Path(raw_dir)
    store = Path(store_dir)
    if not raw.is_dir():
        raise FileNotFoundError(f"raw directory does not exist: {raw}. Run generate first.")

    ingested_at = datetime.now(UTC)
    bronze = store / "bronze"
    if bronze.exists():
        shutil.rmtree(bronze)
    bronze.mkdir(parents=True, exist_ok=True)

    parse_errors: list[dict[str, Any]] = []
    partitions: list[dict[str, Any]] = []

    users = _read_dimension(
        raw / "users" / "users.csv",
        USER_FIELDS,
        raw,
        ingested_at,
    )
    products = _read_dimension(
        raw / "products" / "products.csv",
        PRODUCT_FIELDS,
        raw,
        ingested_at,
    )
    _write_parquet(_table(users, USERS_BRONZE_SCHEMA), bronze / "users" / "users.parquet")
    _write_parquet(
        _table(products, PRODUCTS_BRONZE_SCHEMA), bronze / "products" / "products.parquet"
    )

    event_raw_rows = 0
    for path in _event_partitions(raw):
        landing_date = _landing_date_from_path(path)
        source_file = path.relative_to(raw).as_posix()
        rows: list[dict[str, Any]] = []
        with path.open("r", encoding="utf-8") as handle:
            for line_no, line in enumerate(handle, start=1):
                raw_line = line.rstrip("\r\n")
                try:
                    payload = json.loads(raw_line)
                except json.JSONDecodeError as exc:
                    parse_errors.append(
                        _parse_error(
                            "events", source_file, landing_date, line_no, raw_line,
                            f"invalid_json: {exc.msg}", ingested_at,
                        )
                    )
                    continue
                if not isinstance(payload, dict):
                    parse_errors.append(
                        _parse_error(
                            "events", source_file, landing_date, line_no, raw_line,
                            "not_a_json_object", ingested_at,
                        )
                    )
                    continue
                record: dict[str, Any] = {
                    name: _as_string(payload.get(name)) for name in EVENT_FIELDS
                }
                record.update(
                    landing_date=landing_date,
                    source_file=source_file,
                    line_no=line_no,
                    ingested_at=ingested_at,
                )
                rows.append(record)
        event_raw_rows += len(rows)
        _write_parquet(
            _table(rows, EVENTS_BRONZE_SCHEMA),
            bronze / "events" / f"dt={landing_date.isoformat()}" / "part-00000.parquet",
        )
        partitions.append(
            {"date": landing_date.isoformat(), "event_json_rows": len(rows)}
        )

    order_raw_rows = 0
    for path in _order_partitions(raw):
        rows = _read_orders_file(path, raw, ingested_at, parse_errors)
        order_raw_rows += len(rows)
        landing_date = _landing_date_from_path(path)
        _write_parquet(
            _table(rows, ORDERS_BRONZE_SCHEMA),
            bronze / "orders" / f"dt={landing_date.isoformat()}" / "part-00000.parquet",
        )
        for partition in partitions:
            if partition["date"] == landing_date.isoformat():
                partition["order_rows"] = len(rows)
                break

    _write_parquet(
        _table(parse_errors, PARSE_ERROR_SCHEMA), bronze / "parse_errors.parquet"
    )

    conn = connect(db_path)
    try:
        register_bronze_views(conn, store)
    finally:
        conn.close()

    error_counts = Counter(row["source"] for row in parse_errors)
    return {
        "users": len(users),
        "products": len(products),
        "event_raw_rows": event_raw_rows,
        "order_raw_rows": order_raw_rows,
        "parse_errors": len(parse_errors),
        "parse_error_sources": dict(error_counts),
        "partitions": partitions,
    }
