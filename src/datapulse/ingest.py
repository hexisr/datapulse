"""Landing -> Bronze ingestion with full, incremental, and backfill modes.

Supports three ingestion modes controlled via ``ingest_landing``:

* Full rebuild (default): rebuilds all Bronze Parquet files and sets both
  ``events`` and ``orders`` watermarks in ``ops.ingest_watermarks``.
* Incremental (``incremental=True``): processes only Landing ``dt=`` partitions
  strictly newer than each source's stored watermark, keeps existing Bronze
  partitions, maintains ``parse_errors.parquet`` per ``(source, landing_date)``,
  and becomes an idempotent no-op when no new partitions exist.
* Backfill (``start_date`` and ``end_date``): processes Landing partitions in
  ``[start_date, end_date]`` regardless of watermark, replaces only those
  Bronze partitions and matching parse errors, preserves all other partitions,
  and advances watermarks monotonically without ever moving them backward.

Successful runs also write ``ops.pending_changes`` so ``transform`` can
refresh only the affected Silver landing partitions (and, through it, only
the affected Gold business-date partitions).  Full rebuilds mark the whole
downstream stage as pending instead of listing every partition.
"""

from __future__ import annotations

import csv
import json
import os
import shutil
import uuid
from collections import Counter
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from datapulse.changes import (
    STAGE_TRANSFORM,
    record_full_rebuild_pending,
    record_pending_changes,
    record_stage_mode,
)
from datapulse.db import connect, register_bronze_views
from datapulse.generate import (
    EVENT_FIELDS,
    ORDER_FIELDS,
    PRODUCT_FIELDS,
    USER_FIELDS,
)

IngestMode = Literal["full", "incremental", "backfill"]
WatermarkSource = Literal["events", "orders"]

WATERMARK_SOURCES: tuple[WatermarkSource, ...] = ("events", "orders")

_INGEST_WATERMARKS_DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.ingest_watermarks (
    source VARCHAR PRIMARY KEY CHECK (source IN ('events', 'orders')),
    watermark_date DATE NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
"""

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


def _parse_date_arg(value: date | str, name: str) -> date:
    if isinstance(value, datetime):
        raise ValueError(f"{name} must be a date (YYYY-MM-DD), not datetime")
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        text = value.strip()
        try:
            return date.fromisoformat(text)
        except ValueError as exc:
            raise ValueError(
                f"invalid {name} {value!r}: expected YYYY-MM-DD"
            ) from exc
    raise ValueError(f"{name} must be a date or YYYY-MM-DD string")


def resolve_ingest_options(
    *,
    incremental: bool = False,
    start_date: date | str | None = None,
    end_date: date | str | None = None,
) -> tuple[IngestMode, date | None, date | None]:
    """Validate ingest mode arguments and return normalized mode and bounds."""
    has_start = start_date is not None
    has_end = end_date is not None
    if incremental and (has_start or has_end):
        raise ValueError(
            "incremental mode cannot be combined with start_date or end_date"
        )
    if has_start != has_end:
        raise ValueError("start_date and end_date must be provided together")
    if incremental:
        return "incremental", None, None
    if has_start and has_end:
        assert start_date is not None and end_date is not None
        parsed_start = _parse_date_arg(start_date, "start_date")
        parsed_end = _parse_date_arg(end_date, "end_date")
        if parsed_start > parsed_end:
            raise ValueError(
                f"start_date ({parsed_start.isoformat()}) must not be after "
                f"end_date ({parsed_end.isoformat()})"
            )
        return "backfill", parsed_start, parsed_end
    return "full", None, None


def ensure_watermarks_table(conn: duckdb.DuckDBPyConnection) -> None:
    """Create ``ops.ingest_watermarks`` in the warehouse database if missing."""
    conn.execute(_INGEST_WATERMARKS_DDL)


def read_ingest_watermarks(db_path: Path) -> dict[WatermarkSource, date | None]:
    """Read current per-source watermarks without creating or mutating the DB."""
    watermarks: dict[WatermarkSource, date | None] = {
        source: None for source in WATERMARK_SOURCES
    }
    path = Path(db_path)
    if not path.is_file():
        return watermarks
    conn = connect(path)
    try:
        exists = int(
            conn.execute(
                """
                SELECT COUNT(*)
                FROM information_schema.tables
                WHERE table_schema = 'ops' AND table_name = 'ingest_watermarks'
                """
            ).fetchone()[0]
        )
        if exists == 0:
            return watermarks
        for source, wm_date in conn.execute(
            "SELECT source, watermark_date FROM ops.ingest_watermarks"
        ).fetchall():
            if source in watermarks:
                watermarks[source] = wm_date
        return watermarks
    finally:
        conn.close()


def _upsert_watermarks(
    conn: duckdb.DuckDBPyConnection,
    updates: dict[WatermarkSource, date],
    updated_at: datetime,
) -> None:
    ensure_watermarks_table(conn)
    if not updates:
        return
    utc_now = updated_at.astimezone(UTC)
    for source, wm_date in updates.items():
        conn.execute(
            """
            INSERT INTO ops.ingest_watermarks (source, watermark_date, updated_at)
            VALUES (?, ?, ?)
            ON CONFLICT (source) DO UPDATE SET
                watermark_date = EXCLUDED.watermark_date,
                updated_at = EXCLUDED.updated_at
            """,
            [source, wm_date, utc_now],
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


def _read_events_file(
    path: Path,
    raw_dir: Path,
    ingested_at: datetime,
    parse_errors: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    landing_date = _landing_date_from_path(path)
    source_file = path.relative_to(raw_dir).as_posix()
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as handle:
        for line_no, line in enumerate(handle, start=1):
            raw_line = line.rstrip("\r\n")
            try:
                payload = json.loads(raw_line)
            except json.JSONDecodeError as exc:
                parse_errors.append(
                    _parse_error(
                        "events",
                        source_file,
                        landing_date,
                        line_no,
                        raw_line,
                        f"invalid_json: {exc.msg}",
                        ingested_at,
                    )
                )
                continue
            if not isinstance(payload, dict):
                parse_errors.append(
                    _parse_error(
                        "events",
                        source_file,
                        landing_date,
                        line_no,
                        raw_line,
                        "not_a_json_object",
                        ingested_at,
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
    return rows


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
                _parse_error(
                    "orders",
                    source_file,
                    landing_date,
                    1,
                    "",
                    "empty_file",
                    ingested_at,
                )
            )
            return records
        missing = [name for name in ORDER_FIELDS if name not in header]
        if missing:
            raise ValueError(f"{path} is missing required columns: {missing}")
        for line_no, cells in enumerate(reader, start=2):
            if len(cells) != len(header):
                parse_errors.append(
                    _parse_error(
                        "orders",
                        source_file,
                        landing_date,
                        line_no,
                        ",".join(cells),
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


def _discover_partitions(
    raw_dir: Path, source: WatermarkSource
) -> dict[date, list[Path]]:
    pattern = "dt=*/part-*.jsonl" if source == "events" else "dt=*/part-*.csv"
    noun = "event" if source == "events" else "order"
    files = sorted((raw_dir / source).glob(pattern))
    if not files:
        raise FileNotFoundError(
            f"no raw {noun} files found under {raw_dir / source}"
        )
    grouped: dict[date, list[Path]] = {}
    for path in files:
        landing_date = _landing_date_from_path(path)
        grouped.setdefault(landing_date, []).append(path)
    return dict(sorted(grouped.items()))


def _select_partitions(
    all_dates: list[date],
    mode: IngestMode,
    watermark: date | None,
    start_date: date | None,
    end_date: date | None,
) -> tuple[list[date], list[date]]:
    if mode == "full":
        return list(all_dates), []
    if mode == "incremental":
        if watermark is None:
            return list(all_dates), []
        selected = [dt for dt in all_dates if dt > watermark]
        skipped = [dt for dt in all_dates if dt <= watermark]
        return selected, skipped
    assert start_date is not None and end_date is not None
    selected = [dt for dt in all_dates if start_date <= dt <= end_date]
    skipped = [dt for dt in all_dates if not (start_date <= dt <= end_date)]
    return selected, skipped


def _bronze_has_partitions(bronze_dir: Path, source: WatermarkSource) -> bool:
    return any((bronze_dir / source).glob("dt=*/part-00000.parquet"))


def _bronze_is_ready(bronze_dir: Path) -> bool:
    return (
        (bronze_dir / "users" / "users.parquet").is_file()
        and (bronze_dir / "products" / "products.parquet").is_file()
        and (bronze_dir / "parse_errors.parquet").is_file()
        and _bronze_has_partitions(bronze_dir, "events")
        and _bronze_has_partitions(bronze_dir, "orders")
    )


def _bronze_views_ready(db_path: Path) -> bool:
    if not db_path.is_file():
        return False
    conn = connect(db_path)
    try:
        for relation in (
            "bronze.users",
            "bronze.products",
            "bronze.parse_errors",
            "bronze.events",
            "bronze.orders",
        ):
            conn.execute(f"SELECT 1 FROM {relation} LIMIT 0")
        return True
    except duckdb.Error:
        return False
    finally:
        conn.close()


def _dimension_counts_from_bronze(bronze_dir: Path) -> tuple[int, int]:
    users_count = int(
        pq.read_metadata(str(bronze_dir / "users" / "users.parquet")).num_rows
    )
    products_count = int(
        pq.read_metadata(str(bronze_dir / "products" / "products.parquet")).num_rows
    )
    return users_count, products_count


def _parse_errors_count_from_bronze(bronze_dir: Path) -> int:
    return int(pq.read_metadata(str(bronze_dir / "parse_errors.parquet")).num_rows)


def _sort_parse_errors(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(
        rows,
        key=lambda row: (
            str(row["source"]),
            row["landing_date"],
            str(row["source_file"]),
            int(row["line_no"]),
        ),
    )


def _merge_parse_errors(
    bronze_dir: Path,
    new_parse_errors: list[dict[str, Any]],
    processed_event_dates: set[date],
    processed_order_dates: set[date],
    *,
    preserve_existing: bool,
) -> list[dict[str, Any]]:
    kept: list[dict[str, Any]] = []
    existing_path = bronze_dir / "parse_errors.parquet"
    if preserve_existing and existing_path.is_file():
        existing_rows = pq.read_table(str(existing_path)).to_pylist()
        for row in existing_rows:
            source = row["source"]
            landing_date = row["landing_date"]
            if source == "events" and landing_date in processed_event_dates:
                continue
            if source == "orders" and landing_date in processed_order_dates:
                continue
            kept.append(row)
    return _sort_parse_errors([*kept, *new_parse_errors])


def _compute_watermarks(
    mode: IngestMode,
    current: dict[WatermarkSource, date | None],
    selected: dict[WatermarkSource, list[date]],
) -> tuple[dict[WatermarkSource, date | None], dict[WatermarkSource, date]]:
    resulting: dict[WatermarkSource, date | None] = dict(current)
    updates: dict[WatermarkSource, date] = {}
    for source in WATERMARK_SOURCES:
        dates = selected[source]
        if not dates:
            continue
        candidate = max(dates)
        prev = current[source]
        if mode == "full" or prev is None or candidate > prev:
            resulting[source] = candidate
            updates[source] = candidate
    return resulting, updates


def _commit_staged_bronze(
    store_dir: Path,
    staging_dir: Path,
    *,
    full_rebuild: bool,
) -> None:
    bronze = store_dir / "bronze"
    if full_rebuild:
        backup: Path | None = None
        if bronze.exists():
            backup = store_dir / f".bronze_backup_{uuid.uuid4().hex[:8]}"
            bronze.rename(backup)
        try:
            staging_dir.rename(bronze)
        except Exception:
            if backup is not None and backup.exists() and not bronze.exists():
                backup.rename(bronze)
            raise
        if backup is not None and backup.exists():
            shutil.rmtree(backup)
        return

    bronze.mkdir(parents=True, exist_ok=True)
    for staged_file in sorted(staging_dir.rglob("*.parquet")):
        rel = staged_file.relative_to(staging_dir)
        target = bronze / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        os.replace(staged_file, target)
    shutil.rmtree(staging_dir, ignore_errors=True)


def _build_summary(
    *,
    mode: IngestMode,
    start_date: date | None,
    end_date: date | None,
    noop: bool,
    users_count: int,
    products_count: int,
    event_raw_rows: int,
    order_raw_rows: int,
    run_parse_errors: list[dict[str, Any]],
    total_bronze_parse_errors: int,
    partitions: list[dict[str, Any]],
    new_event_dates: list[date],
    new_order_dates: list[date],
    skipped_event_dates: list[date],
    skipped_order_dates: list[date],
    watermarks: dict[WatermarkSource, date | None],
) -> dict[str, Any]:
    error_counts = Counter(row["source"] for row in run_parse_errors)
    return {
        "mode": mode,
        "start_date": start_date.isoformat() if start_date is not None else None,
        "end_date": end_date.isoformat() if end_date is not None else None,
        "noop": noop,
        "users": users_count,
        "products": products_count,
        "event_raw_rows": event_raw_rows,
        "order_raw_rows": order_raw_rows,
        "parse_errors": len(run_parse_errors),
        "parse_error_sources": dict(error_counts),
        "total_bronze_parse_errors": total_bronze_parse_errors,
        "partitions": partitions,
        "new_event_partitions": [dt.isoformat() for dt in new_event_dates],
        "new_order_partitions": [dt.isoformat() for dt in new_order_dates],
        "skipped_event_partitions": [dt.isoformat() for dt in skipped_event_dates],
        "skipped_order_partitions": [dt.isoformat() for dt in skipped_order_dates],
        "watermarks": {
            source: (wm.isoformat() if wm is not None else None)
            for source, wm in watermarks.items()
        },
    }


def ingest_landing(
    raw_dir: Path,
    store_dir: Path,
    db_path: Path,
    *,
    incremental: bool = False,
    start_date: date | str | None = None,
    end_date: date | str | None = None,
) -> dict[str, Any]:
    """Read Landing files into Bronze Parquet, register views, and update watermarks."""
    mode, parsed_start, parsed_end = resolve_ingest_options(
        incremental=incremental,
        start_date=start_date,
        end_date=end_date,
    )

    raw = Path(raw_dir)
    store = Path(store_dir)
    db = Path(db_path)
    if not raw.is_dir():
        raise FileNotFoundError(
            f"raw directory does not exist: {raw}. Run generate first."
        )

    event_groups = _discover_partitions(raw, "events")
    order_groups = _discover_partitions(raw, "orders")
    current_watermarks = (
        {source: None for source in WATERMARK_SOURCES}
        if mode == "full"
        else read_ingest_watermarks(db)
    )

    new_event_dates, skipped_event_dates = _select_partitions(
        list(event_groups),
        mode,
        current_watermarks["events"],
        parsed_start,
        parsed_end,
    )
    new_order_dates, skipped_order_dates = _select_partitions(
        list(order_groups),
        mode,
        current_watermarks["orders"],
        parsed_start,
        parsed_end,
    )

    bronze = store / "bronze"
    if mode != "full" and not new_event_dates and not new_order_dates:
        if not _bronze_is_ready(bronze):
            raise FileNotFoundError(
                "no Landing partitions selected and Bronze store is not initialized under "
                f"{bronze}. Run full `datapulse ingest` first."
            )
        views_ready = _bronze_views_ready(db)
        conn = connect(db)
        try:
            if not views_ready:
                register_bronze_views(conn, store)
            record_stage_mode(conn, "ingest", mode)
        finally:
            conn.close()
        users_count, products_count = _dimension_counts_from_bronze(bronze)
        total_errors = _parse_errors_count_from_bronze(bronze)
        return _build_summary(
            mode=mode,
            start_date=parsed_start,
            end_date=parsed_end,
            noop=True,
            users_count=users_count,
            products_count=products_count,
            event_raw_rows=0,
            order_raw_rows=0,
            run_parse_errors=[],
            total_bronze_parse_errors=total_errors,
            partitions=[],
            new_event_dates=[],
            new_order_dates=[],
            skipped_event_dates=skipped_event_dates,
            skipped_order_dates=skipped_order_dates,
            watermarks=current_watermarks,
        )

    if mode != "full":
        if not new_event_dates and not _bronze_has_partitions(bronze, "events"):
            raise FileNotFoundError(
                f"no event partitions selected and no existing Bronze events under {bronze}"
            )
        if not new_order_dates and not _bronze_has_partitions(bronze, "orders"):
            raise FileNotFoundError(
                f"no order partitions selected and no existing Bronze orders under {bronze}"
            )

    ingested_at = datetime.now(UTC)
    store.mkdir(parents=True, exist_ok=True)
    staging = store / f".bronze_staging_{uuid.uuid4().hex[:8]}"
    staging.mkdir(parents=True, exist_ok=True)

    try:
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
        _write_parquet(
            _table(users, USERS_BRONZE_SCHEMA), staging / "users" / "users.parquet"
        )
        _write_parquet(
            _table(products, PRODUCTS_BRONZE_SCHEMA),
            staging / "products" / "products.parquet",
        )

        run_parse_errors: list[dict[str, Any]] = []
        partitions_by_date: dict[date, dict[str, Any]] = {}

        event_raw_rows = 0
        for landing_date in new_event_dates:
            rows: list[dict[str, Any]] = []
            for path in event_groups[landing_date]:
                rows.extend(
                    _read_events_file(path, raw, ingested_at, run_parse_errors)
                )
            event_raw_rows += len(rows)
            _write_parquet(
                _table(rows, EVENTS_BRONZE_SCHEMA),
                staging / "events" / f"dt={landing_date.isoformat()}" / "part-00000.parquet",
            )
            entry = partitions_by_date.setdefault(
                landing_date,
                {
                    "date": landing_date.isoformat(),
                    "event_json_rows": 0,
                    "order_rows": 0,
                },
            )
            entry["event_json_rows"] = len(rows)

        order_raw_rows = 0
        for landing_date in new_order_dates:
            rows = []
            for path in order_groups[landing_date]:
                rows.extend(
                    _read_orders_file(path, raw, ingested_at, run_parse_errors)
                )
            order_raw_rows += len(rows)
            _write_parquet(
                _table(rows, ORDERS_BRONZE_SCHEMA),
                staging / "orders" / f"dt={landing_date.isoformat()}" / "part-00000.parquet",
            )
            entry = partitions_by_date.setdefault(
                landing_date,
                {
                    "date": landing_date.isoformat(),
                    "event_json_rows": 0,
                    "order_rows": 0,
                },
            )
            entry["order_rows"] = len(rows)

        merged_parse_errors = _merge_parse_errors(
            bronze,
            run_parse_errors,
            set(new_event_dates),
            set(new_order_dates),
            preserve_existing=(mode != "full"),
        )
        _write_parquet(
            _table(merged_parse_errors, PARSE_ERROR_SCHEMA),
            staging / "parse_errors.parquet",
        )

        resulting_watermarks, watermark_updates = _compute_watermarks(
            mode,
            current_watermarks,
            {"events": new_event_dates, "orders": new_order_dates},
        )
        _commit_staged_bronze(store, staging, full_rebuild=(mode == "full"))
    finally:
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)

    conn = connect(db)
    try:
        register_bronze_views(conn, store)
        _upsert_watermarks(conn, watermark_updates, ingested_at)
        if mode == "full":
            record_full_rebuild_pending(conn, STAGE_TRANSFORM, ingested_at)
        else:
            record_pending_changes(
                conn,
                STAGE_TRANSFORM,
                {
                    "events": [dt.isoformat() for dt in new_event_dates],
                    "orders": [dt.isoformat() for dt in new_order_dates],
                },
                recorded_at=ingested_at,
            )
        record_stage_mode(conn, "ingest", mode, recorded_at=ingested_at)
    finally:
        conn.close()

    partitions = [partitions_by_date[dt] for dt in sorted(partitions_by_date)]
    return _build_summary(
        mode=mode,
        start_date=parsed_start,
        end_date=parsed_end,
        noop=False,
        users_count=len(users),
        products_count=len(products),
        event_raw_rows=event_raw_rows,
        order_raw_rows=order_raw_rows,
        run_parse_errors=run_parse_errors,
        total_bronze_parse_errors=len(merged_parse_errors),
        partitions=partitions,
        new_event_dates=new_event_dates,
        new_order_dates=new_order_dates,
        skipped_event_dates=skipped_event_dates,
        skipped_order_dates=skipped_order_dates,
        watermarks=resulting_watermarks,
    )
