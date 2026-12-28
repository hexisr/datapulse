"""Bronze -> Silver transformation with contract-driven validation.

For each fact table the pipeline:

1. Casts Bronze strings into typed staging columns with ``TRY_CAST``.
2. Evaluates row-level contract checks and records all failing check names.
3. Quarantines invalid rows; deterministically deduplicates valid rows by
   primary key; quarantines later duplicates separately.
4. Writes typed Silver and quarantine Parquet files and registers views.

Deduplication keeps the row with the smallest
``(landing_date, source_file, line_no)`` so earlier arrivals win.
"""

from __future__ import annotations

import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb

from datapulse.db import (
    connect,
    create_parquet_view,
    quote_ident,
    register_bronze_views,
    register_silver_views,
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


def _build_dimension_view(
    conn: duckdb.DuckDBPyConnection,
    relation: str,
    select_sql: str,
    target: Path,
) -> None:
    _copy_to_parquet(conn, select_sql, target)
    create_parquet_view(conn, relation, _parquet_path(target))


def _build_dimensions(
    conn: duckdb.DuckDBPyConnection, silver_dir: Path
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
    _build_dimension_view(conn, "silver.users", users_sql, silver_dir / "users.parquet")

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
    _build_dimension_view(
        conn, "silver.products", products_sql, silver_dir / "products.parquet"
    )
    users_count = int(conn.execute("SELECT COUNT(*) FROM silver.users").fetchone()[0])
    products_count = int(
        conn.execute("SELECT COUNT(*) FROM silver.products").fetchone()[0]
    )
    return users_count, products_count


def _stage_and_score(
    conn: duckdb.DuckDBPyConnection, layout: _FactLayout, contract: Contract
) -> None:
    staging_view = f"_stg_{layout.parse_error_source}"
    flagged_view = f"_dq_{layout.parse_error_source}_flagged"
    conn.execute(f"CREATE OR REPLACE TEMP VIEW {staging_view} AS {layout.staging_sql}")
    scored_sql = build_scoring_sql(contract, f"SELECT * FROM {staging_view}")
    conn.execute(f"CREATE OR REPLACE TEMP VIEW {flagged_view} AS {scored_sql}")


def _build_fact(
    conn: duckdb.DuckDBPyConnection,
    layout: _FactLayout,
    contract: Contract,
    silver_dir: Path,
) -> None:
    suffix = layout.parse_error_source
    _stage_and_score(conn, layout, contract)
    flagged = f"_dq_{suffix}_flagged"
    ranked = f"_dq_{suffix}_ranked"
    business_columns = ", ".join(quote_ident(column) for column in layout.stage_columns)

    conn.execute(
        f"""
CREATE OR REPLACE TEMP VIEW {ranked} AS
SELECT *,
       ROW_NUMBER() OVER (
           PARTITION BY {quote_ident(layout.primary_key)}
           ORDER BY landing_date, source_file, line_no
       ) AS _rn
FROM {flagged}
WHERE NOT _dq_is_invalid
"""
    )
    derived = ", ".join(layout.derived_select)
    silver_select = f"""
SELECT {business_columns}, {derived}
FROM {ranked}
WHERE _rn = 1
"""
    silver_file = silver_dir / f"{suffix}.parquet"
    _copy_to_parquet(conn, silver_select, silver_file)
    create_parquet_view(conn, layout.dataset, _parquet_path(silver_file))

    quarantine_view = f"_dq_{suffix}_quarantine"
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
WHERE _dq_is_invalid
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
WHERE _rn > 1
UNION ALL
{layout.parse_error_select}
"""
    conn.execute(f"CREATE OR REPLACE TEMP VIEW {quarantine_view} AS {quarantine_select}")
    quarantine_file = silver_dir / "quarantine" / f"{suffix}.parquet"
    _copy_to_parquet(
        conn, f"SELECT * FROM {quarantine_view}", quarantine_file
    )


def _scalar(conn: duckdb.DuckDBPyConnection, sql: str) -> int:
    return int(conn.execute(sql).fetchone()[0])


def transform_warehouse(
    store_dir: Path,
    db_path: Path,
    contracts_dir: Path,
) -> dict[str, Any]:
    """Rebuild Silver from Bronze using the YAML contracts."""
    contracts = {contract.dataset: contract for contract in load_contracts(contracts_dir)}
    required = ("silver.users", "silver.products", "silver.orders", "silver.events")
    missing = [name for name in required if name not in contracts]
    if missing:
        raise ValueError(f"missing required contracts: {missing}")

    store = Path(store_dir)
    silver_dir = store / "silver"
    if silver_dir.exists():
        shutil.rmtree(silver_dir)
    (silver_dir / "quarantine").mkdir(parents=True, exist_ok=True)

    conn = connect(db_path)
    try:
        register_bronze_views(conn, store)
        users_count, products_count = _build_dimensions(conn, silver_dir)
        _build_fact(conn, _ORDER_LAYOUT, contracts["silver.orders"], silver_dir)
        _build_fact(conn, _EVENT_LAYOUT, contracts["silver.events"], silver_dir)
        register_silver_views(conn, store)

        summary: dict[str, Any] = {
            "users": users_count,
            "products": products_count,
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
        return summary
    finally:
        conn.close()
