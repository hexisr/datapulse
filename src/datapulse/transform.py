"""Bronze -> Silver transformation with contract-driven validation.

For each fact table the pipeline:

1. Casts Bronze strings into typed staging columns with ``TRY_CAST``.
2. Evaluates row-level contract checks and records all failing check names.
3. Quarantines invalid rows; deterministically deduplicates valid rows by
   primary key; quarantines later duplicates separately.
4. Writes typed Silver and quarantine Parquet files and registers views.

Deduplication keeps the row with the smallest
``(landing_date, source_file, line_no)`` so earlier arrivals win.

Silver facts and quarantine tables are materialised as one Parquet file per
landing date.  The default full rebuild replaces the whole Silver directory.
Incremental refresh consumes ``ops.pending_changes`` written by ingest, expands
the dirty landing partitions through dependencies (dimension membership and
valid order references for events) and through cross-partition duplicate keys,
then rewrites only those landing partitions while still validating global
primary-key deduplication against all rows of the affected keys.
"""

from __future__ import annotations

import os
import shutil
import uuid
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb

from datapulse.changes import (
    FULL_REBUILD_MARKER,
    STAGE_GOLD,
    STAGE_TRANSFORM,
    clear_pending_changes,
    has_full_rebuild,
    read_pending_changes,
    record_full_rebuild_pending,
    record_pending_changes,
    record_stage_mode,
)
from datapulse.db import (
    connect,
    create_parquet_view,
    quote_ident,
    quote_relation,
    register_bronze_views,
    register_silver_views,
    sql_literal,
)
from datapulse.quality.loader import load_contracts
from datapulse.quality.models import Contract
from datapulse.quality.sql import build_scoring_sql

_TZ = "Asia/Shanghai"

_USERS_STAGING = """
SELECT
    NULLIF(TRIM(user_id), '') AS user_id,
    TRY_CAST(NULLIF(TRIM(signup_date), '') AS DATE) AS signup_date,
    NULLIF(TRIM(city), '') AS city,
    NULLIF(TRIM(age_group), '') AS age_group,
    NULLIF(TRIM(acquisition_channel), '') AS acquisition_channel,
    source_file,
    line_no
FROM bronze.users
"""

_PRODUCTS_STAGING = """
SELECT
    NULLIF(TRIM(product_id), '') AS product_id,
    NULLIF(TRIM(product_name), '') AS product_name,
    NULLIF(TRIM(category), '') AS category,
    TRY_CAST(NULLIF(TRIM(list_price_cents), '') AS BIGINT) AS list_price_cents,
    TRY_CAST(NULLIF(TRIM(cost_cents), '') AS BIGINT) AS cost_cents,
    TRY_CAST(NULLIF(TRIM(is_active), '') AS BOOLEAN) AS is_active,
    source_file,
    line_no
FROM bronze.products
"""

_ORDERS_STAGING = """
SELECT
    NULLIF(TRIM(order_id), '') AS order_id,
    NULLIF(TRIM(user_id), '') AS user_id,
    NULLIF(TRIM(session_id), '') AS session_id,
    NULLIF(TRIM(product_id), '') AS product_id,
    TRY_CAST(NULLIF(TRIM(quantity), '') AS INTEGER) AS quantity,
    TRY_CAST(NULLIF(TRIM(unit_price_cents), '') AS BIGINT) AS unit_price_cents,
    TRY_CAST(NULLIF(TRIM(discount_cents), '') AS BIGINT) AS discount_cents,
    TRY_CAST(NULLIF(TRIM(order_amount_cents), '') AS BIGINT) AS order_amount_cents,
    NULLIF(TRIM(status), '') AS status,
    TRY_CAST(NULLIF(TRIM(created_at), '') AS TIMESTAMPTZ) AS created_at,
    TRY_CAST(NULLIF(TRIM(paid_at), '') AS TIMESTAMPTZ) AS paid_at,
    NULLIF(TRIM(payment_method), '') AS payment_method,
    landing_date,
    source_file,
    line_no,
    ingested_at
FROM bronze.orders
"""

_EVENTS_STAGING = """
SELECT
    NULLIF(TRIM(event_id), '') AS event_id,
    NULLIF(TRIM(event_type), '') AS event_type,
    TRY_CAST(NULLIF(TRIM(event_time), '') AS TIMESTAMPTZ) AS event_time,
    NULLIF(TRIM(user_id), '') AS user_id,
    NULLIF(TRIM(session_id), '') AS session_id,
    NULLIF(TRIM(device), '') AS device,
    NULLIF(TRIM(channel), '') AS channel,
    NULLIF(TRIM(page), '') AS page,
    NULLIF(TRIM(product_id), '') AS product_id,
    NULLIF(TRIM(order_id), '') AS order_id,
    landing_date,
    source_file,
    line_no,
    ingested_at
FROM bronze.events
"""


@dataclass(frozen=True)
class _FactLayout:
    """SQL layout for one Silver fact table."""

    dataset: str
    primary_key: str
    duplicate_reason: str
    staging_sql: str
    stage_columns: tuple[str, ...]
    quarantine_business_columns: tuple[str, ...]
    derived_select: tuple[str, ...]
    parse_error_source: str
    parse_error_reason: str
    parse_error_select: str


_ORDERS_PARSE_ERROR_SELECT = """
SELECT
    NULL::VARCHAR AS order_id,
    NULL::VARCHAR AS user_id,
    NULL::VARCHAR AS session_id,
    NULL::VARCHAR AS product_id,
    NULL::INTEGER AS quantity,
    NULL::BIGINT AS unit_price_cents,
    NULL::BIGINT AS discount_cents,
    NULL::BIGINT AS order_amount_cents,
    NULL::VARCHAR AS status,
    NULL::TIMESTAMPTZ AS created_at,
    NULL::TIMESTAMPTZ AS paid_at,
    NULL::VARCHAR AS payment_method,
    landing_date,
    NULL::DATE AS order_date,
    NULL::DATE AS paid_date,
    source_file,
    line_no,
    'malformed_csv' AS reasons,
    raw_line
FROM bronze.parse_errors
WHERE source = 'orders'
"""

_EVENTS_PARSE_ERROR_SELECT = """
SELECT
    NULL::VARCHAR AS event_id,
    NULL::VARCHAR AS event_type,
    NULL::TIMESTAMPTZ AS event_time,
    NULL::VARCHAR AS user_id,
    NULL::VARCHAR AS session_id,
    NULL::VARCHAR AS device,
    NULL::VARCHAR AS channel,
    NULL::VARCHAR AS page,
    NULL::VARCHAR AS product_id,
    NULL::VARCHAR AS order_id,
    landing_date,
    NULL::DATE AS event_date,
    FALSE AS is_late,
    source_file,
    line_no,
    'malformed_json' AS reasons,
    raw_line
FROM bronze.parse_errors
WHERE source = 'events'
"""

_ORDER_LAYOUT = _FactLayout(
    dataset="silver.orders",
    primary_key="order_id",
    duplicate_reason="duplicate_order_id",
    staging_sql=_ORDERS_STAGING,
    stage_columns=(
        "order_id",
        "user_id",
        "session_id",
        "product_id",
        "quantity",
        "unit_price_cents",
        "discount_cents",
        "order_amount_cents",
        "status",
        "created_at",
        "paid_at",
        "payment_method",
        "landing_date",
        "source_file",
        "line_no",
        "ingested_at",
    ),
    quarantine_business_columns=(
        "order_id",
        "user_id",
        "session_id",
        "product_id",
        "quantity",
        "unit_price_cents",
        "discount_cents",
        "order_amount_cents",
        "status",
        "created_at",
        "paid_at",
        "payment_method",
    ),
    derived_select=(
        f"CAST(created_at AT TIME ZONE '{_TZ}' AS DATE) AS order_date",
        f"CAST(paid_at AT TIME ZONE '{_TZ}' AS DATE) AS paid_date",
    ),
    parse_error_source="orders",
    parse_error_reason="malformed_csv",
    parse_error_select=_ORDERS_PARSE_ERROR_SELECT,
)

_EVENT_LAYOUT = _FactLayout(
    dataset="silver.events",
    primary_key="event_id",
    duplicate_reason="duplicate_event_id",
    staging_sql=_EVENTS_STAGING,
    stage_columns=(
        "event_id",
        "event_type",
        "event_time",
        "user_id",
        "session_id",
        "device",
        "channel",
        "page",
        "product_id",
        "order_id",
        "landing_date",
        "source_file",
        "line_no",
        "ingested_at",
    ),
    quarantine_business_columns=(
        "event_id",
        "event_type",
        "event_time",
        "user_id",
        "session_id",
        "device",
        "channel",
        "page",
        "product_id",
        "order_id",
    ),
    derived_select=(
        (
            f"CAST(event_time AT TIME ZONE '{_TZ}' AS DATE) AS event_date, "
            f"COALESCE(CAST(event_time AT TIME ZONE '{_TZ}' AS DATE) "
            "< landing_date, FALSE) AS is_late"
        ),
    ),
    parse_error_source="events",
    parse_error_reason="malformed_json",
    parse_error_select=_EVENTS_PARSE_ERROR_SELECT,
)


def _parquet_path(path: Path) -> str:
    return path.resolve().as_posix()


def _copy_to_parquet(
    conn: duckdb.DuckDBPyConnection, select_sql: str, target: Path
) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    conn.execute(
        f"COPY ({select_sql}) TO '{_parquet_path(target)}' "
        "(FORMAT PARQUET, COMPRESSION ZSTD)"
    )


def _parquet_count(conn: duckdb.DuckDBPyConnection, path: Path) -> int:
    source = sql_literal(_parquet_path(path))
    return int(
        conn.execute(f"SELECT COUNT(*) FROM read_parquet({source})").fetchone()[0]
    )


def _write_dimensions(
    conn: duckdb.DuckDBPyConnection, target_dir: Path
) -> tuple[int, int]:
    users_sql = f"""
WITH typed AS ({_USERS_STAGING}),
ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY source_file, line_no) AS _rn
    FROM typed
)
SELECT user_id, signup_date, city, age_group, acquisition_channel
FROM ranked
WHERE _rn = 1
"""
    products_sql = f"""
WITH typed AS ({_PRODUCTS_STAGING}),
ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (
               PARTITION BY product_id ORDER BY source_file, line_no
           ) AS _rn
    FROM typed
)
SELECT product_id, product_name, category, list_price_cents, cost_cents, is_active
FROM ranked
WHERE _rn = 1
"""
    users_file = target_dir / "users.parquet"
    products_file = target_dir / "products.parquet"
    _copy_to_parquet(conn, users_sql, users_file)
    _copy_to_parquet(conn, products_sql, products_file)
    return _parquet_count(conn, users_file), _parquet_count(conn, products_file)


def _register_dimension_views(
    conn: duckdb.DuckDBPyConnection, silver_dir: Path
) -> None:
    create_parquet_view(conn, "silver.users", _parquet_path(silver_dir / "users.parquet"))
    create_parquet_view(
        conn, "silver.products", _parquet_path(silver_dir / "products.parquet")
    )


def _build_dimensions(
    conn: duckdb.DuckDBPyConnection, silver_dir: Path
) -> tuple[int, int]:
    counts = _write_dimensions(conn, silver_dir)
    _register_dimension_views(conn, silver_dir)
    return counts


def _load_contracts(contracts_dir: Path) -> dict[str, Contract]:
    contracts = {contract.dataset: contract for contract in load_contracts(contracts_dir)}
    required = ("silver.users", "silver.products", "silver.orders", "silver.events")
    missing = [name for name in required if name not in contracts]
    if missing:
        raise ValueError(f"missing required contracts: {missing}")
    return contracts


def _date_literal(value: date) -> str:
    return f"DATE '{value.isoformat()}'"


def _date_list_sql(dates: set[date] | list[date]) -> str:
    return ", ".join(_date_literal(value) for value in sorted(set(dates)))


def _bronze_partition_dates(store: Path, source: str) -> set[date]:
    dates: set[date] = set()
    for path in (store / "bronze" / source).glob("dt=*/part-*.parquet"):
        parent = path.parent.name
        if parent.startswith("dt="):
            try:
                dates.add(date.fromisoformat(parent[3:]))
            except ValueError:
                continue
    return dates


def _parse_error_dates(
    conn: duckdb.DuckDBPyConnection, source: str
) -> set[date]:
    rows = conn.execute(
        "SELECT DISTINCT landing_date FROM bronze.parse_errors WHERE source = ?",
        [source],
    ).fetchall()
    return {row[0] for row in rows if row[0] is not None}


def _source_landing_dates(
    conn: duckdb.DuckDBPyConnection, store: Path, source: str
) -> set[date]:
    return _bronze_partition_dates(store, source) | _parse_error_dates(conn, source)


def _register_fact_views(
    conn: duckdb.DuckDBPyConnection, layout: _FactLayout, silver_root: Path
) -> None:
    suffix = layout.parse_error_source
    create_parquet_view(
        conn,
        layout.dataset,
        f"{_parquet_path(silver_root / suffix)}/*/part-00000.parquet",
    )
    create_parquet_view(
        conn,
        f"silver.quarantine_{suffix}",
        f"{_parquet_path(silver_root / 'quarantine' / suffix)}/*/part-00000.parquet",
    )


def _materialize_fact(
    conn: duckdb.DuckDBPyConnection,
    layout: _FactLayout,
    contract: Contract,
    *,
    landing_dates: set[date],
    target_dir: Path,
    register_view: bool,
    write_sentinel: bool,
) -> None:
    """Materialise exactly ``landing_dates`` for one fact table.

    Contract scoring and dedupe ranking are evaluated for all Bronze rows that
    share a primary key with the target landing partitions, so the result is
    identical to the corresponding rows of a full rebuild.  Only the target
    landing partitions are written.
    """
    if not landing_dates:
        return
    suffix = layout.parse_error_source
    dates_sql = _date_list_sql(landing_dates)
    raw_view = f"_inc_raw_{suffix}"
    scoped_view = f"_inc_scoped_{suffix}"
    flagged = f"_dq_{suffix}_flagged"
    ranked = f"_dq_{suffix}_ranked"
    pk = quote_ident(layout.primary_key)
    conn.execute(f"CREATE OR REPLACE TEMP VIEW {raw_view} AS {layout.staging_sql}")
    conn.execute(
        f"""
CREATE OR REPLACE TEMP VIEW {scoped_view} AS
SELECT * FROM {raw_view}
WHERE landing_date IN ({dates_sql})
   OR ({pk} IS NOT NULL AND {pk} IN (
        SELECT {pk} FROM {raw_view}
        WHERE landing_date IN ({dates_sql}) AND {pk} IS NOT NULL
   ))
"""
    )
    scored_sql = build_scoring_sql(contract, f"SELECT * FROM {scoped_view}")
    conn.execute(f"CREATE OR REPLACE TEMP VIEW {flagged} AS {scored_sql}")

    business_columns = ", ".join(
        quote_ident(column) for column in layout.stage_columns
    )
    conn.execute(
        f"""
CREATE OR REPLACE TEMP VIEW {ranked} AS
SELECT *,
       ROW_NUMBER() OVER (
           PARTITION BY {pk}
           ORDER BY landing_date, source_file, line_no
       ) AS _rn
FROM {flagged}
WHERE NOT _dq_is_invalid
"""
    )
    derived = ", ".join(layout.derived_select)
    silver_table = f"_inc_silver_{suffix}"
    conn.execute(
        f"""
CREATE OR REPLACE TEMP TABLE {silver_table} AS
SELECT {business_columns}, {derived}
FROM {ranked}
WHERE _rn = 1
  AND landing_date IN ({dates_sql})
"""
    )

    derived_exprs = ",\n    ".join(layout.derived_select)
    quarantine_business = ", ".join(
        quote_ident(column) for column in layout.quarantine_business_columns
    )
    quarantine_select = f"""
SELECT
    {quarantine_business},
    landing_date,
    {derived_exprs},
    source_file,
    line_no,
    _dq_reasons AS reasons,
    NULL::VARCHAR AS raw_line
FROM {flagged}
WHERE _dq_is_invalid AND landing_date IN ({dates_sql})
UNION ALL
SELECT
    {quarantine_business},
    landing_date,
    {derived_exprs},
    source_file,
    line_no,
    '{layout.duplicate_reason}' AS reasons,
    NULL::VARCHAR AS raw_line
FROM {ranked}
WHERE _rn > 1 AND landing_date IN ({dates_sql})
UNION ALL
SELECT * FROM ({layout.parse_error_select}) AS _parse_errors
WHERE landing_date IN ({dates_sql})
"""
    quarantine_table = f"_inc_quarantine_{suffix}"
    conn.execute(
        f"CREATE OR REPLACE TEMP TABLE {quarantine_table} AS {quarantine_select}"
    )

    for landing_date in sorted(landing_dates):
        day = _date_literal(landing_date)
        _copy_to_parquet(
            conn,
            f"SELECT * FROM {silver_table} WHERE landing_date = {day}",
            target_dir / suffix / landing_date.isoformat() / "part-00000.parquet",
        )
        _copy_to_parquet(
            conn,
            f"SELECT * FROM {quarantine_table} WHERE landing_date = {day}",
            target_dir
            / "quarantine"
            / suffix
            / landing_date.isoformat()
            / "part-00000.parquet",
        )

    if write_sentinel:
        _copy_to_parquet(
            conn,
            f"SELECT * FROM {silver_table} WHERE FALSE",
            target_dir / suffix / "_empty" / "part-00000.parquet",
        )
        _copy_to_parquet(
            conn,
            f"SELECT * FROM {quarantine_table} WHERE FALSE",
            target_dir / "quarantine" / suffix / "_empty" / "part-00000.parquet",
        )

    if register_view:
        _register_fact_views(conn, layout, target_dir)


def _scalar(conn: duckdb.DuckDBPyConnection, sql: str) -> int:
    return int(conn.execute(sql).fetchone()[0])


def _summarize_silver(
    conn: duckdb.DuckDBPyConnection,
    *,
    mode: str,
    noop: bool,
    rewritten_event_partitions: list[str],
    rewritten_order_partitions: list[str],
    dimensions_rebuilt: bool,
) -> dict[str, Any]:
    summary: dict[str, Any] = {
        "users": _scalar(conn, "SELECT COUNT(*) FROM silver.users"),
        "products": _scalar(conn, "SELECT COUNT(*) FROM silver.products"),
        "events": _scalar(conn, "SELECT COUNT(*) FROM silver.events"),
        "events_late": _scalar(
            conn, "SELECT COUNT(*) FROM silver.events WHERE is_late"
        ),
        "orders": _scalar(conn, "SELECT COUNT(*) FROM silver.orders"),
        "quarantine_events": _scalar(
            conn, "SELECT COUNT(*) FROM silver.quarantine_events"
        ),
        "quarantine_orders": _scalar(
            conn, "SELECT COUNT(*) FROM silver.quarantine_orders"
        ),
    }
    for suffix, layout in (("events", _EVENT_LAYOUT), ("orders", _ORDER_LAYOUT)):
        quarantine = f"silver.quarantine_{suffix}"
        summary[f"{suffix}_quarantine_duplicates"] = _scalar(
            conn,
            f"SELECT COUNT(*) FROM {quarantine} "
            f"WHERE reasons = '{layout.duplicate_reason}'",
        )
        summary[f"{suffix}_quarantine_parse_errors"] = _scalar(
            conn,
            f"SELECT COUNT(*) FROM {quarantine} "
            f"WHERE reasons = '{layout.parse_error_reason}'",
        )
        summary[f"{suffix}_quarantine_invalid"] = (
            summary[f"quarantine_{suffix}"]
            - summary[f"{suffix}_quarantine_duplicates"]
            - summary[f"{suffix}_quarantine_parse_errors"]
        )
    summary.update(
        {
            "mode": mode,
            "noop": noop,
            "dimensions_rebuilt": dimensions_rebuilt,
            "rewritten_event_partitions": sorted(rewritten_event_partitions),
            "rewritten_order_partitions": sorted(rewritten_order_partitions),
        }
    )
    return summary


def _partitioned_silver_ready(store: Path) -> bool:
    silver = store / "silver"
    if not (silver / "users.parquet").is_file() or not (
        silver / "products.parquet"
    ).is_file():
        return False
    for path in (silver / "events", silver / "orders"):
        if not any(path.glob("*/part-00000.parquet")):
            return False
    for path in (
        silver / "quarantine" / "events",
        silver / "quarantine" / "orders",
    ):
        if not any(path.glob("*/part-00000.parquet")):
            return False
    return True


def _legacy_silver_ready(store: Path) -> bool:
    silver = store / "silver"
    return all(
        path.is_file()
        for path in (
            silver / "users.parquet",
            silver / "products.parquet",
            silver / "events.parquet",
            silver / "orders.parquet",
            silver / "quarantine" / "events.parquet",
            silver / "quarantine" / "orders.parquet",
        )
    )


def _transform_full(
    store_dir: Path, db_path: Path, contracts_dir: Path
) -> dict[str, Any]:
    contracts = _load_contracts(contracts_dir)
    store = Path(store_dir)
    silver_dir = store / "silver"
    if silver_dir.exists():
        shutil.rmtree(silver_dir)
    (silver_dir / "quarantine").mkdir(parents=True, exist_ok=True)

    conn = connect(db_path)
    try:
        register_bronze_views(conn, store)
        _build_dimensions(conn, silver_dir)
        order_dates = _source_landing_dates(conn, store, "orders")
        _materialize_fact(
            conn,
            _ORDER_LAYOUT,
            contracts["silver.orders"],
            landing_dates=order_dates,
            target_dir=silver_dir,
            register_view=True,
            write_sentinel=True,
        )
        event_dates = _source_landing_dates(conn, store, "events")
        _materialize_fact(
            conn,
            _EVENT_LAYOUT,
            contracts["silver.events"],
            landing_dates=event_dates,
            target_dir=silver_dir,
            register_view=True,
            write_sentinel=True,
        )
        register_silver_views(conn, store)
        summary = _summarize_silver(
            conn,
            mode="full",
            noop=False,
            rewritten_event_partitions=[d.isoformat() for d in sorted(event_dates)],
            rewritten_order_partitions=[d.isoformat() for d in sorted(order_dates)],
            dimensions_rebuilt=True,
        )
        clear_pending_changes(conn, STAGE_TRANSFORM)
        record_full_rebuild_pending(conn, STAGE_GOLD, datetime.now(UTC))
        record_stage_mode(conn, "transform", "full")
        return summary
    finally:
        conn.close()


def _create_view_from_files(
    conn: duckdb.DuckDBPyConnection, relation: str, files: list[Path]
) -> None:
    if not files:
        raise ValueError(f"cannot create {relation} without Parquet files")
    sources = ", ".join(sql_literal(_parquet_path(path)) for path in files)
    conn.execute(
        f"CREATE OR REPLACE VIEW {quote_relation(relation)} AS "
        f"SELECT * FROM read_parquet([{sources}], union_by_name = true)"
    )


def _relation_keys(
    conn: duckdb.DuckDBPyConnection, relation: str, column: str
) -> set[str]:
    rows = conn.execute(
        f"SELECT DISTINCT {quote_ident(column)} FROM {relation} "
        f"WHERE {quote_ident(column)} IS NOT NULL"
    ).fetchall()
    return {str(row[0]) for row in rows}


def _parquet_keys(
    conn: duckdb.DuckDBPyConnection, path: Path, column: str
) -> set[str]:
    rows = conn.execute(
        f"SELECT DISTINCT {quote_ident(column)} FROM read_parquet("
        f"{sql_literal(_parquet_path(path))}) "
        f"WHERE {quote_ident(column)} IS NOT NULL"
    ).fetchall()
    return {str(row[0]) for row in rows}


def _temp_values(
    conn: duckdb.DuckDBPyConnection, name: str, values: set[str]
) -> str:
    conn.execute(f"CREATE OR REPLACE TEMP TABLE {name} (value VARCHAR)")
    if values:
        conn.executemany(
            f"INSERT INTO {name} VALUES (?)", [(value,) for value in sorted(values)]
        )
    return name


def _landing_dates_referencing(
    conn: duckdb.DuckDBPyConnection,
    table: str,
    references: list[tuple[str, str]],
) -> set[date]:
    predicates = [
        f"{quote_ident(column)} IN (SELECT value FROM {temp_table})"
        for column, temp_table in references
    ]
    if not predicates:
        return set()
    rows = conn.execute(
        f"SELECT DISTINCT landing_date FROM {table} WHERE "
        + " OR ".join(predicates)
    ).fetchall()
    return {row[0] for row in rows if row[0] is not None}


def _expand_dirty_landing_dates(
    conn: duckdb.DuckDBPyConnection, source: str, seeds: set[date]
) -> set[date]:
    dirty = set(seeds)
    if not dirty:
        return dirty
    pk = quote_ident("order_id" if source == "orders" else "event_id")
    while True:
        dates_sql = _date_list_sql(dirty)
        rows = conn.execute(
            f"""
WITH dirty_rows AS (
    SELECT DISTINCT {pk} AS pk, landing_date
    FROM bronze.{source}
    WHERE landing_date IN ({dates_sql}) AND {pk} IS NOT NULL
)
SELECT DISTINCT b.landing_date
FROM bronze.{source} AS b
JOIN dirty_rows AS d ON b.{pk} = d.pk
WHERE b.landing_date > d.landing_date
"""
        ).fetchall()
        new_dates = {row[0] for row in rows if row[0] is not None} - dirty
        if not new_dates:
            break
        dirty |= new_dates
    return dirty


def _distinct_business_dates(
    conn: duckdb.DuckDBPyConnection,
    relation: str,
    column: str,
    landing_dates: set[date],
) -> set[date]:
    if not landing_dates:
        return set()
    dates_sql = _date_list_sql(landing_dates)
    rows = conn.execute(
        f"SELECT DISTINCT {quote_ident(column)} FROM {relation} "
        f"WHERE landing_date IN ({dates_sql}) "
        f"AND {quote_ident(column)} IS NOT NULL"
    ).fetchall()
    return {row[0] for row in rows if row[0] is not None}


def _order_ids_after_update(
    conn: duckdb.DuckDBPyConnection, dirty_orders: set[date]
) -> set[str]:
    dates_sql = _date_list_sql(dirty_orders)
    rows = conn.execute(
        f"""
SELECT DISTINCT order_id FROM silver.orders
WHERE landing_date NOT IN ({dates_sql})
UNION
SELECT DISTINCT order_id FROM _inc_silver_orders
WHERE landing_date IN ({dates_sql})
"""
    ).fetchall()
    return {str(row[0]) for row in rows if row[0] is not None}


def _overlay_fact_view(
    conn: duckdb.DuckDBPyConnection,
    store: Path,
    source: str,
    dirty_dates: set[date],
    staging_root: Path,
) -> None:
    dirty_names = {value.isoformat() for value in dirty_dates}
    old_files = [
        path
        for path in sorted((store / "silver" / source).glob("*/part-00000.parquet"))
        if path.parent.name not in dirty_names
    ]
    new_files = [
        staging_root / source / value.isoformat() / "part-00000.parquet"
        for value in sorted(dirty_dates)
    ]
    _create_view_from_files(conn, f"silver.{source}", [*old_files, *new_files])


def _commit_silver_staging(
    store_dir: Path, staging_dir: Path, backup_dir: Path
) -> None:
    silver = store_dir / "silver"
    moved_out: list[tuple[Path, Path]] = []
    moved_in: list[Path] = []
    try:
        for staged in sorted(staging_dir.rglob("*.parquet")):
            rel = staged.relative_to(staging_dir)
            target = silver / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.exists():
                backup = backup_dir / rel
                backup.parent.mkdir(parents=True, exist_ok=True)
                os.replace(target, backup)
                moved_out.append((target, backup))
            os.replace(staged, target)
            moved_in.append(target)
    except Exception:
        for target in reversed(moved_in):
            if target.exists():
                target.unlink()
        for target, backup in reversed(moved_out):
            if backup.exists():
                target.parent.mkdir(parents=True, exist_ok=True)
                os.replace(backup, target)
        raise
    finally:
        if backup_dir.exists():
            shutil.rmtree(backup_dir, ignore_errors=True)


def _transform_incremental_changes(
    store: Path,
    db_path: Path,
    contracts: dict[str, Contract],
    pending_events: set[date],
    pending_orders: set[date],
) -> dict[str, Any]:
    stage = store / f".silver_staging_{uuid.uuid4().hex[:8]}"
    backup = store / f".silver_backup_{uuid.uuid4().hex[:8]}"
    (stage / "quarantine").mkdir(parents=True, exist_ok=True)
    conn = connect(db_path)
    try:
        register_bronze_views(conn, store)
        register_silver_views(conn, store)
        old_users = _relation_keys(conn, "silver.users", "user_id")
        old_products = _relation_keys(conn, "silver.products", "product_id")

        _write_dimensions(conn, stage)
        new_users = _parquet_keys(conn, stage / "users.parquet", "user_id")
        new_products = _parquet_keys(
            conn, stage / "products.parquet", "product_id"
        )
        changed_users = old_users ^ new_users
        changed_products = old_products ^ new_products
        _create_view_from_files(conn, "silver.users", [stage / "users.parquet"])
        _create_view_from_files(conn, "silver.products", [stage / "products.parquet"])
        changed_users_table = _temp_values(conn, "_changed_users", changed_users)
        changed_products_table = _temp_values(
            conn, "_changed_products", changed_products
        )

        order_seeds = set(pending_orders)
        order_seeds |= _landing_dates_referencing(
            conn,
            "bronze.orders",
            [
                ("user_id", changed_users_table),
                ("product_id", changed_products_table),
            ],
        )
        dirty_orders = _expand_dirty_landing_dates(conn, "orders", order_seeds)
        old_order_dates: set[date] = set()
        old_paid_dates: set[date] = set()
        new_order_dates: set[date] = set()
        new_paid_dates: set[date] = set()
        if dirty_orders:
            old_order_dates = _distinct_business_dates(
                conn, "silver.orders", "order_date", dirty_orders
            )
            old_paid_dates = _distinct_business_dates(
                conn, "silver.orders", "paid_date", dirty_orders
            )
            _materialize_fact(
                conn,
                _ORDER_LAYOUT,
                contracts["silver.orders"],
                landing_dates=dirty_orders,
                target_dir=stage,
                register_view=False,
                write_sentinel=False,
            )
            new_order_dates = _distinct_business_dates(
                conn, "_inc_silver_orders", "order_date", dirty_orders
            )
            new_paid_dates = _distinct_business_dates(
                conn, "_inc_silver_orders", "paid_date", dirty_orders
            )

        changed_order_ids: set[str] = set()
        if dirty_orders:
            old_order_ids = _relation_keys(conn, "silver.orders", "order_id")
            new_order_ids = _order_ids_after_update(conn, dirty_orders)
            changed_order_ids = old_order_ids ^ new_order_ids
            _overlay_fact_view(conn, store, "orders", dirty_orders, stage)
        changed_orders_table = _temp_values(
            conn, "_changed_order_ids", changed_order_ids
        )

        event_seeds = set(pending_events)
        event_seeds |= _landing_dates_referencing(
            conn,
            "bronze.events",
            [
                ("user_id", changed_users_table),
                ("product_id", changed_products_table),
                ("order_id", changed_orders_table),
            ],
        )
        dirty_events = _expand_dirty_landing_dates(conn, "events", event_seeds)
        old_event_dates: set[date] = set()
        new_event_dates: set[date] = set()
        if dirty_events:
            old_event_dates = _distinct_business_dates(
                conn, "silver.events", "event_date", dirty_events
            )
            _materialize_fact(
                conn,
                _EVENT_LAYOUT,
                contracts["silver.events"],
                landing_dates=dirty_events,
                target_dir=stage,
                register_view=False,
                write_sentinel=False,
            )
            new_event_dates = _distinct_business_dates(
                conn, "_inc_silver_events", "event_date", dirty_events
            )

        _commit_silver_staging(store, stage, backup)
        register_silver_views(conn, store)
        clear_pending_changes(conn, STAGE_TRANSFORM)

        affected_event_dates = old_event_dates | new_event_dates
        affected_order_dates = old_order_dates | new_order_dates
        affected_paid_dates = old_paid_dates | new_paid_dates
        daily_dates = (
            affected_event_dates | affected_order_dates | affected_paid_dates
        )
        hourly_dates = affected_event_dates | affected_paid_dates
        gold_changes: dict[str, list[str]] = {}
        if daily_dates:
            gold_changes["daily_metrics"] = [
                value.isoformat() for value in sorted(daily_dates)
            ]
        if affected_event_dates:
            gold_changes["funnel_daily"] = [
                value.isoformat() for value in sorted(affected_event_dates)
            ]
        if hourly_dates:
            gold_changes["hourly_metrics"] = [
                value.isoformat() for value in sorted(hourly_dates)
            ]
        if dirty_orders:
            # First-purchase cohorts and the observable D0-D7 window depend on
            # all paid orders; Gold recomputes the model and diffs by cohort.
            gold_changes["retention_cohort"] = [FULL_REBUILD_MARKER]
        record_pending_changes(
            conn, STAGE_GOLD, gold_changes, recorded_at=datetime.now(UTC)
        )
        record_stage_mode(conn, "transform", "incremental")

        return _summarize_silver(
            conn,
            mode="incremental",
            noop=False,
            rewritten_event_partitions=[
                value.isoformat() for value in sorted(dirty_events)
            ],
            rewritten_order_partitions=[
                value.isoformat() for value in sorted(dirty_orders)
            ],
            dimensions_rebuilt=True,
        )
    except Exception:
        try:
            register_silver_views(conn, store)
        except Exception:
            pass
        raise
    finally:
        if stage.exists():
            shutil.rmtree(stage, ignore_errors=True)
        if backup.exists():
            shutil.rmtree(backup, ignore_errors=True)
        conn.close()


def _transform_incremental(
    store_dir: Path, db_path: Path, contracts_dir: Path
) -> dict[str, Any]:
    store = Path(store_dir)
    db = Path(db_path)
    contracts = _load_contracts(contracts_dir)
    conn = connect(db)
    try:
        pending = read_pending_changes(conn, STAGE_TRANSFORM)
        if not pending:
            if not (
                _partitioned_silver_ready(store) or _legacy_silver_ready(store)
            ):
                raise FileNotFoundError(
                    "no pending Silver changes and Silver store is not initialized under "
                    f"{store / 'silver'}. Run `datapulse transform` first."
                )
            register_silver_views(conn, store)
            record_stage_mode(conn, "transform", "incremental")
            return _summarize_silver(
                conn,
                mode="incremental",
                noop=True,
                rewritten_event_partitions=[],
                rewritten_order_partitions=[],
                dimensions_rebuilt=False,
            )
    finally:
        conn.close()

    if (
        has_full_rebuild(pending)
        or any(value == FULL_REBUILD_MARKER for _, value in pending)
        or not _partitioned_silver_ready(store)
    ):
        return _transform_full(store_dir, db_path, contracts_dir)

    pending_events: set[date] = set()
    pending_orders: set[date] = set()
    for dataset, value in pending:
        if dataset == "events":
            pending_events.add(date.fromisoformat(value))
        elif dataset == "orders":
            pending_orders.add(date.fromisoformat(value))
        else:
            return _transform_full(store_dir, db_path, contracts_dir)
    if not pending_events and not pending_orders:
        return _transform_full(store_dir, db_path, contracts_dir)

    return _transform_incremental_changes(
        store, db, contracts, pending_events, pending_orders
    )


def transform_warehouse(
    store_dir: Path,
    db_path: Path,
    contracts_dir: Path,
    *,
    incremental: bool = False,
) -> dict[str, Any]:
    """Rebuild Silver from Bronze using the YAML contracts.

    ``incremental=False`` (the default) performs the original full rebuild.
    ``incremental=True`` consumes pending Landing changes and refreshes only
    the affected Silver landing partitions, or is a no-op when nothing is
    pending.
    """
    if incremental:
        return _transform_incremental(store_dir, db_path, contracts_dir)
    return _transform_full(store_dir, db_path, contracts_dir)
