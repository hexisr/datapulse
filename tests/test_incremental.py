from __future__ import annotations

import csv
import json
import shutil
import time
from datetime import UTC, date
from pathlib import Path

import pytest
from typer.testing import CliRunner

from datapulse.cli import app
from datapulse.db import connect
from datapulse.generate import GeneratorConfig, generate_dataset
from datapulse.gold import build_gold
from datapulse.ingest import ingest_landing, read_ingest_watermarks
from datapulse.runs import PIPELINE_STAGES
from datapulse.transform import transform_warehouse

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACTS_DIR = REPO_ROOT / "contracts"
GOLD_SQL_DIR = REPO_ROOT / "sql" / "gold"


def _generate_raw(
    out_dir: Path,
    *,
    days: int = 4,
    end_date: date = date(2026, 12, 22),
    seed: int = 61,
) -> dict[str, object]:
    config = GeneratorConfig(
        out_dir=out_dir,
        days=days,
        sessions_per_day=200,
        users=120,
        products=30,
        seed=seed,
        duplicate_rate=0.04,
        late_rate=0.05,
        bad_rate=0.04,
        end_date=end_date,
    )
    return generate_dataset(config)


def _copy_partitions(
    src_raw: Path,
    dst_raw: Path,
    dates: list[str],
    *,
    sources: tuple[str, ...] = ("events", "orders"),
    copy_dimensions: bool = True,
) -> None:
    if copy_dimensions:
        for rel in ("users/users.csv", "products/products.csv"):
            target = dst_raw / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(src_raw / rel, target)
    for dt_str in dates:
        for source in sources:
            src_dir = src_raw / source / f"dt={dt_str}"
            if src_dir.is_dir():
                dst_dir = dst_raw / source / f"dt={dt_str}"
                dst_dir.parent.mkdir(parents=True, exist_ok=True)
                shutil.copytree(src_dir, dst_dir, dirs_exist_ok=True)


def _bronze_mtimes(store_dir: Path) -> dict[str, int]:
    bronze = store_dir / "bronze"
    return {
        path.relative_to(bronze).as_posix(): path.stat().st_mtime_ns
        for path in sorted(bronze.rglob("*.parquet"))
    }


def _fetch_watermark_rows(db_path: Path) -> dict[str, tuple[date, object]]:
    conn = connect(db_path)
    try:
        rows = conn.execute(
            "SELECT source, watermark_date, updated_at FROM ops.ingest_watermarks"
        ).fetchall()
        return {str(source): (wm_date, updated_at) for source, wm_date, updated_at in rows}
    finally:
        conn.close()


def _fetch_pipeline_runs(db_path: Path) -> list[tuple[object, ...]]:
    conn = connect(db_path)
    try:
        return conn.execute(
            """
            SELECT run_id, stage, status, summary_json, error
            FROM ops.pipeline_runs
            ORDER BY started_at, stage
            """
        ).fetchall()
    finally:
        conn.close()


def test_watermark_table_schema_and_survives_directory_rebuild(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    _generate_raw(raw, days=2, end_date=date(2026, 12, 20))

    summary = ingest_landing(raw, store, db_path)
    assert summary["mode"] == "full"
    assert summary["new_event_partitions"] == ["2026-12-19", "2026-12-20"]
    assert summary["new_order_partitions"] == ["2026-12-19", "2026-12-20"]
    assert summary["skipped_event_partitions"] == []
    assert summary["skipped_order_partitions"] == []
    assert summary["watermarks"] == {"events": "2026-12-20", "orders": "2026-12-20"}

    conn = connect(db_path)
    try:
        columns = conn.execute("DESCRIBE ops.ingest_watermarks").fetchall()
        assert [(col[0], col[1]) for col in columns] == [
            ("source", "VARCHAR"),
            ("watermark_date", "DATE"),
            ("updated_at", "TIMESTAMP WITH TIME ZONE"),
        ]
        constraints = conn.execute(
            """
            SELECT constraint_type, constraint_column_names
            FROM duckdb_constraints()
            WHERE schema_name = 'ops' AND table_name = 'ingest_watermarks'
            """
        ).fetchall()
        assert ("PRIMARY KEY", ["source"]) in constraints
    finally:
        conn.close()

    rows = _fetch_watermark_rows(db_path)
    assert set(rows) == {"events", "orders"}
    assert rows["events"][0] == date(2026, 12, 20)
    assert rows["orders"][0] == date(2026, 12, 20)
    assert rows["events"][1].tzinfo is not None  # type: ignore[union-attr]

    # Deleting parquet warehouse directory must not wipe ops.ingest_watermarks.
    shutil.rmtree(store)
    assert read_ingest_watermarks(db_path) == {
        "events": date(2026, 12, 20),
        "orders": date(2026, 12, 20),
    }


def test_incremental_ingest_processes_new_partitions_and_noop_is_idempotent(
    tmp_path: Path,
) -> None:
    full_raw = tmp_path / "full_raw"
    inc_raw = tmp_path / "inc_raw"
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    _generate_raw(full_raw, days=4, end_date=date(2026, 12, 22))
    _copy_partitions(full_raw, inc_raw, ["2026-12-19", "2026-12-20"])

    first = ingest_landing(inc_raw, store, db_path)
    assert first["mode"] == "full"
    assert first["watermarks"] == {"events": "2026-12-20", "orders": "2026-12-20"}

    mtimes_before_inc = _bronze_mtimes(store)
    wms_before_inc = _fetch_watermark_rows(db_path)
    time.sleep(0.02)

    _copy_partitions(full_raw, inc_raw, ["2026-12-21"], copy_dimensions=False)
    second = ingest_landing(inc_raw, store, db_path, incremental=True)
    assert second["mode"] == "incremental"
    assert second["noop"] is False
    assert second["new_event_partitions"] == ["2026-12-21"]
    assert second["new_order_partitions"] == ["2026-12-21"]
    assert second["skipped_event_partitions"] == ["2026-12-19", "2026-12-20"]
    assert second["skipped_order_partitions"] == ["2026-12-19", "2026-12-20"]
    assert second["watermarks"] == {"events": "2026-12-21", "orders": "2026-12-21"}

    mtimes_after_inc = _bronze_mtimes(store)
    for dt_str in ("2026-12-19", "2026-12-20"):
        assert (
            mtimes_after_inc[f"events/dt={dt_str}/part-00000.parquet"]
            == mtimes_before_inc[f"events/dt={dt_str}/part-00000.parquet"]
        )
        assert (
            mtimes_after_inc[f"orders/dt={dt_str}/part-00000.parquet"]
            == mtimes_before_inc[f"orders/dt={dt_str}/part-00000.parquet"]
        )
    assert "events/dt=2026-12-21/part-00000.parquet" in mtimes_after_inc
    assert "orders/dt=2026-12-21/part-00000.parquet" in mtimes_after_inc

    wms_after_inc = _fetch_watermark_rows(db_path)
    assert wms_after_inc["events"][0] == date(2026, 12, 21)
    assert wms_after_inc["orders"][0] == date(2026, 12, 21)
    assert wms_after_inc["events"][1].astimezone(UTC) > wms_before_inc["events"][1].astimezone(UTC)  # type: ignore[union-attr]

    # Re-running incremental with no new partitions must be a strict no-op.
    time.sleep(0.02)
    noop = ingest_landing(inc_raw, store, db_path, incremental=True)
    assert noop["mode"] == "incremental"
    assert noop["noop"] is True
    assert noop["event_raw_rows"] == 0
    assert noop["order_raw_rows"] == 0
    assert noop["parse_errors"] == 0
    assert noop["parse_error_sources"] == {}
    assert noop["partitions"] == []
    assert noop["new_event_partitions"] == []
    assert noop["new_order_partitions"] == []
    assert noop["skipped_event_partitions"] == ["2026-12-19", "2026-12-20", "2026-12-21"]
    assert noop["skipped_order_partitions"] == ["2026-12-19", "2026-12-20", "2026-12-21"]
    assert noop["watermarks"] == {"events": "2026-12-21", "orders": "2026-12-21"}
    assert _bronze_mtimes(store) == mtimes_after_inc
    assert _fetch_watermark_rows(db_path) == wms_after_inc


def test_incremental_without_watermark_and_per_source_asymmetry(
    tmp_path: Path,
) -> None:
    full_raw = tmp_path / "full_raw"
    inc_raw = tmp_path / "inc_raw"
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    _generate_raw(full_raw, days=3, end_date=date(2026, 12, 21))
    _copy_partitions(full_raw, inc_raw, ["2026-12-19", "2026-12-20"])

    # No existing watermark: incremental processes all available partitions.
    initial = ingest_landing(inc_raw, store, db_path, incremental=True)
    assert initial["mode"] == "incremental"
    assert initial["noop"] is False
    assert initial["new_event_partitions"] == ["2026-12-19", "2026-12-20"]
    assert initial["new_order_partitions"] == ["2026-12-19", "2026-12-20"]
    assert initial["watermarks"] == {"events": "2026-12-20", "orders": "2026-12-20"}

    wms_initial = _fetch_watermark_rows(db_path)
    time.sleep(0.02)

    # New partition arrives only for events; orders watermark stays untouched.
    _copy_partitions(
        full_raw, inc_raw, ["2026-12-21"], sources=("events",), copy_dimensions=False
    )
    events_only = ingest_landing(inc_raw, store, db_path, incremental=True)
    assert events_only["new_event_partitions"] == ["2026-12-21"]
    assert events_only["new_order_partitions"] == []
    assert events_only["watermarks"] == {"events": "2026-12-21", "orders": "2026-12-20"}

    wms_after_events = _fetch_watermark_rows(db_path)
    assert wms_after_events["orders"] == wms_initial["orders"]
    assert wms_after_events["events"][0] == date(2026, 12, 21)

    time.sleep(0.02)
    # Later orders partition arrives; events watermark stays untouched.
    _copy_partitions(
        full_raw, inc_raw, ["2026-12-21"], sources=("orders",), copy_dimensions=False
    )
    orders_only = ingest_landing(inc_raw, store, db_path, incremental=True)
    assert orders_only["new_event_partitions"] == []
    assert orders_only["new_order_partitions"] == ["2026-12-21"]
    assert orders_only["watermarks"] == {"events": "2026-12-21", "orders": "2026-12-21"}
    wms_final = _fetch_watermark_rows(db_path)
    assert wms_final["events"] == wms_after_events["events"]
    assert wms_final["orders"][0] == date(2026, 12, 21)


def test_incremental_bronze_matches_full_rebuild_across_directories(
    tmp_path: Path,
) -> None:
    full_raw = tmp_path / "full_raw"
    inc_raw = tmp_path / "inc_raw"
    full_store = tmp_path / "full_warehouse"
    inc_store = tmp_path / "inc_warehouse"
    full_db = tmp_path / "full.duckdb"
    inc_db = tmp_path / "inc.duckdb"

    _generate_raw(full_raw, days=4, end_date=date(2026, 12, 22), seed=77)
    full_summary = ingest_landing(full_raw, full_store, full_db)
    full_transform = transform_warehouse(full_store, full_db, CONTRACTS_DIR)
    full_gold = build_gold(full_store, full_db, GOLD_SQL_DIR)

    _copy_partitions(full_raw, inc_raw, ["2026-12-19", "2026-12-20"])
    s1 = ingest_landing(inc_raw, inc_store, inc_db)

    _copy_partitions(full_raw, inc_raw, ["2026-12-21"], copy_dimensions=False)
    s2 = ingest_landing(inc_raw, inc_store, inc_db, incremental=True)

    _copy_partitions(full_raw, inc_raw, ["2026-12-22"], copy_dimensions=False)
    s3 = ingest_landing(inc_raw, inc_store, inc_db, incremental=True)

    assert s1["event_raw_rows"] + s2["event_raw_rows"] + s3["event_raw_rows"] == (
        full_summary["event_raw_rows"]
    )
    assert s1["order_raw_rows"] + s2["order_raw_rows"] + s3["order_raw_rows"] == (
        full_summary["order_raw_rows"]
    )
    assert s1["parse_errors"] + s2["parse_errors"] + s3["parse_errors"] == (
        full_summary["parse_errors"]
    )
    assert s3["total_bronze_parse_errors"] == full_summary["parse_errors"]
    assert s3["watermarks"] == full_summary["watermarks"]

    inc_transform = transform_warehouse(inc_store, inc_db, CONTRACTS_DIR)
    inc_gold = build_gold(inc_store, inc_db, GOLD_SQL_DIR)
    assert inc_transform == full_transform
    assert inc_gold == full_gold

    c_full = connect(full_db)
    c_inc = connect(inc_db)
    try:
        assert c_inc.execute(
            "SELECT * EXCLUDE (ingested_at) FROM bronze.events "
            "ORDER BY landing_date, source_file, line_no"
        ).fetchall() == c_full.execute(
            "SELECT * EXCLUDE (ingested_at) FROM bronze.events "
            "ORDER BY landing_date, source_file, line_no"
        ).fetchall()
        assert c_inc.execute(
            "SELECT * EXCLUDE (ingested_at) FROM bronze.orders "
            "ORDER BY landing_date, source_file, line_no"
        ).fetchall() == c_full.execute(
            "SELECT * EXCLUDE (ingested_at) FROM bronze.orders "
            "ORDER BY landing_date, source_file, line_no"
        ).fetchall()
        assert c_inc.execute(
            "SELECT * EXCLUDE (ingested_at) FROM bronze.parse_errors "
            "ORDER BY source, landing_date, source_file, line_no"
        ).fetchall() == c_full.execute(
            "SELECT * EXCLUDE (ingested_at) FROM bronze.parse_errors "
            "ORDER BY source, landing_date, source_file, line_no"
        ).fetchall()
        assert c_inc.execute(
            "SELECT * FROM gold.daily_metrics ORDER BY date"
        ).fetchall() == c_full.execute(
            "SELECT * FROM gold.daily_metrics ORDER BY date"
        ).fetchall()
    finally:
        c_full.close()
        c_inc.close()


def test_backfill_replaces_range_preserves_others_and_watermark_monotonic(
    tmp_path: Path,
) -> None:
    full_raw = tmp_path / "full_raw"
    raw = tmp_path / "raw"
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    _generate_raw(full_raw, days=4, end_date=date(2026, 12, 22), seed=88)
    _copy_partitions(full_raw, raw, ["2026-12-19", "2026-12-20", "2026-12-21"])

    ingest_landing(raw, store, db_path)
    mtimes_before = _bronze_mtimes(store)
    wms_before = _fetch_watermark_rows(db_path)

    # Modify dt=2026-12-20 in landing: add 1 valid event, 1 bad JSON event, and 1 bad order row.
    event_file = raw / "events" / "dt=2026-12-20" / "part-00000.jsonl"
    existing_event_lines = event_file.read_text(encoding="utf-8").splitlines()
    extra_valid_event = json.dumps(
        {
            "event_id": "evt_backfill_extra_001",
            "event_type": "page_view",
            "event_time": "2026-12-20T10:00:00+08:00",
            "user_id": "usr_000001",
            "session_id": "ses_backfill_001",
            "device": "web",
            "channel": "organic",
            "page": "home",
            "product_id": None,
            "order_id": None,
        },
        ensure_ascii=False,
    )
    event_file.write_text(
        "\n".join([*existing_event_lines, extra_valid_event, "{broken_backfill_json"])
        + "\n",
        encoding="utf-8",
    )

    order_file = raw / "orders" / "dt=2026-12-20" / "part-00000.csv"
    with order_file.open("a", encoding="utf-8", newline="") as handle:
        handle.write("bad,too,few,columns\n")

    conn = connect(db_path)
    try:
        before_d20_errors = conn.execute(
            "SELECT COUNT(*) FROM bronze.parse_errors WHERE landing_date = DATE '2026-12-20'"
        ).fetchone()[0]
        before_other_errors = conn.execute(
            "SELECT source, landing_date, line_no, raw_line, error "
            "FROM bronze.parse_errors WHERE landing_date <> DATE '2026-12-20' "
            "ORDER BY source, landing_date, line_no"
        ).fetchall()
    finally:
        conn.close()

    time.sleep(0.02)
    bf1 = ingest_landing(
        raw,
        store,
        db_path,
        start_date=date(2026, 12, 20),
        end_date=date(2026, 12, 20),
    )
    assert bf1["mode"] == "backfill"
    assert bf1["new_event_partitions"] == ["2026-12-20"]
    assert bf1["new_order_partitions"] == ["2026-12-20"]
    assert bf1["skipped_event_partitions"] == ["2026-12-19", "2026-12-21"]
    assert bf1["skipped_order_partitions"] == ["2026-12-19", "2026-12-21"]
    assert bf1["watermarks"] == {"events": "2026-12-21", "orders": "2026-12-21"}

    # Untouched partitions retain mtimes; historical backfill must not move watermarks back.
    mtimes_after = _bronze_mtimes(store)
    for dt_str in ("2026-12-19", "2026-12-21"):
        assert (
            mtimes_after[f"events/dt={dt_str}/part-00000.parquet"]
            == mtimes_before[f"events/dt={dt_str}/part-00000.parquet"]
        )
        assert (
            mtimes_after[f"orders/dt={dt_str}/part-00000.parquet"]
            == mtimes_before[f"orders/dt={dt_str}/part-00000.parquet"]
        )
    assert _fetch_watermark_rows(db_path) == wms_before

    conn = connect(db_path)
    try:
        assert (
            conn.execute(
                "SELECT COUNT(*) FROM bronze.events WHERE event_id = 'evt_backfill_extra_001'"
            ).fetchone()[0]
            == 1
        )
        after_d20_errors = conn.execute(
            "SELECT COUNT(*) FROM bronze.parse_errors WHERE landing_date = DATE '2026-12-20'"
        ).fetchone()[0]
        assert after_d20_errors == int(before_d20_errors) + 2
        after_other_errors = conn.execute(
            "SELECT source, landing_date, line_no, raw_line, error "
            "FROM bronze.parse_errors WHERE landing_date <> DATE '2026-12-20' "
            "ORDER BY source, landing_date, line_no"
        ).fetchall()
        assert after_other_errors == before_other_errors
        total_errors_after_bf1 = int(
            conn.execute("SELECT COUNT(*) FROM bronze.parse_errors").fetchone()[0]
        )
    finally:
        conn.close()

    # Re-running the same backfill range must replace without accumulating duplicate parse_errors.
    bf2 = ingest_landing(
        raw,
        store,
        db_path,
        start_date="2026-12-20",
        end_date="2026-12-20",
    )
    assert bf2["total_bronze_parse_errors"] == total_errors_after_bf1
    conn = connect(db_path)
    try:
        assert (
            int(conn.execute("SELECT COUNT(*) FROM bronze.parse_errors").fetchone()[0])
            == total_errors_after_bf1
        )
    finally:
        conn.close()

    # Repairing dt=2026-12-20 removes the injected errors on backfill.
    event_file.write_text("\n".join(existing_event_lines) + "\n", encoding="utf-8")
    with order_file.open("r", encoding="utf-8", newline="") as handle:
        order_lines = handle.read().splitlines()
    order_file.write_text("\n".join(order_lines[:-1]) + "\n", encoding="utf-8")
    bf_repaired = ingest_landing(
        raw, store, db_path, start_date="2026-12-20", end_date="2026-12-20"
    )
    assert bf_repaired["total_bronze_parse_errors"] == total_errors_after_bf1 - 2

    # Backfilling a range matching no Landing partitions is a safe no-op when Bronze exists.
    mtimes_before_empty_bf = _bronze_mtimes(store)
    wms_before_empty_bf = _fetch_watermark_rows(db_path)
    bf_empty = ingest_landing(
        raw, store, db_path, start_date="2026-12-10", end_date="2026-12-12"
    )
    assert bf_empty["noop"] is True
    assert bf_empty["new_event_partitions"] == []
    assert bf_empty["new_order_partitions"] == []
    assert _bronze_mtimes(store) == mtimes_before_empty_bf
    assert _fetch_watermark_rows(db_path) == wms_before_empty_bf

    # Backfilling a range containing a newer partition (2026-12-22) advances the watermark.
    time.sleep(0.02)
    _copy_partitions(full_raw, raw, ["2026-12-22"], copy_dimensions=False)
    bf_advance = ingest_landing(
        raw, store, db_path, start_date="2026-12-21", end_date="2026-12-22"
    )
    assert bf_advance["new_event_partitions"] == ["2026-12-21", "2026-12-22"]
    assert bf_advance["new_order_partitions"] == ["2026-12-21", "2026-12-22"]
    assert bf_advance["watermarks"] == {"events": "2026-12-22", "orders": "2026-12-22"}
    assert read_ingest_watermarks(db_path) == {
        "events": date(2026, 12, 22),
        "orders": date(2026, 12, 22),
    }


def test_invalid_options_rejected_with_no_side_effects(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    _generate_raw(raw, days=2, end_date=date(2026, 12, 20))

    # Reject on fresh warehouse: must not even create db_path or store.
    invalid_cases = [
        {"incremental": True, "start_date": "2026-12-19", "end_date": "2026-12-20"},
        {"incremental": True, "start_date": "2026-12-19"},
        {"start_date": "2026-12-19", "end_date": None},
        {"start_date": None, "end_date": "2026-12-20"},
        {"start_date": "2026-12-21", "end_date": "2026-12-20"},
        {"start_date": "not-a-date", "end_date": "2026-12-20"},
    ]
    for kwargs in invalid_cases:
        with pytest.raises(ValueError):
            ingest_landing(raw, store, db_path, **kwargs)  # type: ignore[arg-type]
    assert not db_path.exists()
    assert not store.exists()

    # Initialize valid warehouse, then test invalid CLI options leave state untouched.
    ingest_landing(raw, store, db_path)
    mtimes_before = _bronze_mtimes(store)
    wms_before = _fetch_watermark_rows(db_path)

    runner = CliRunner()
    bad_cli_invocations = [
        [
            "ingest",
            "--incremental",
            "--start-date",
            "2026-12-19",
            "--end-date",
            "2026-12-20",
            "--raw",
            str(raw),
            "--store",
            str(store),
            "--db",
            str(db_path),
        ],
        [
            "ingest",
            "--start-date",
            "2026-12-19",
            "--raw",
            str(raw),
            "--store",
            str(store),
            "--db",
            str(db_path),
        ],
        [
            "ingest",
            "--start-date",
            "2026-12-21",
            "--end-date",
            "2026-12-20",
            "--raw",
            str(raw),
            "--store",
            str(store),
            "--db",
            str(db_path),
        ],
        [
            "backfill",
            "--start-date",
            "2026-12-19",
            "--raw",
            str(raw),
            "--store",
            str(store),
            "--db",
            str(db_path),
        ],
        [
            "backfill",
            "--start-date",
            "2026-12-21",
            "--end-date",
            "2026-12-20",
            "--raw",
            str(raw),
            "--store",
            str(store),
            "--db",
            str(db_path),
        ],
    ]
    for args in bad_cli_invocations:
        res = runner.invoke(app, args)
        assert res.exit_code == 1, res.output

    assert _bronze_mtimes(store) == mtimes_before
    assert _fetch_watermark_rows(db_path) == wms_before


def test_failed_incremental_ingest_leaves_bronze_and_watermark_intact(
    tmp_path: Path,
) -> None:
    full_raw = tmp_path / "full_raw"
    raw = tmp_path / "raw"
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    _generate_raw(full_raw, days=3, end_date=date(2026, 12, 21))
    _copy_partitions(full_raw, raw, ["2026-12-19", "2026-12-20"])

    ingest_landing(raw, store, db_path)
    mtimes_before = _bronze_mtimes(store)
    wms_before = _fetch_watermark_rows(db_path)

    # Add dt=2026-12-21 where orders CSV is missing required columns -> must fail atomically.
    _copy_partitions(full_raw, raw, ["2026-12-21"], copy_dimensions=False)
    broken_order = raw / "orders" / "dt=2026-12-21" / "part-00000.csv"
    broken_order.write_text("order_id,user_id\nord_1,usr_1\n", encoding="utf-8")

    with pytest.raises(ValueError, match="missing required columns"):
        ingest_landing(raw, store, db_path, incremental=True)

    assert _bronze_mtimes(store) == mtimes_before
    assert _fetch_watermark_rows(db_path) == wms_before
    assert not (store / "bronze" / "events" / "dt=2026-12-21").exists()


def test_cli_ingest_and_run_incremental(tmp_path: Path) -> None:
    full_raw = tmp_path / "full_raw"
    raw = tmp_path / "raw"
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    reports = tmp_path / "reports"
    _generate_raw(full_raw, days=4, end_date=date(2026, 12, 22), seed=91)
    _copy_partitions(full_raw, raw, ["2026-12-19", "2026-12-20"])

    runner = CliRunner()
    res_full = runner.invoke(
        app,
        ["ingest", "--raw", str(raw), "--store", str(store), "--db", str(db_path)],
    )
    assert res_full.exit_code == 0, res_full.output
    assert "Bronze ready" in res_full.output
    assert "mode=full" in res_full.output

    _copy_partitions(full_raw, raw, ["2026-12-21"], copy_dimensions=False)
    res_inc = runner.invoke(
        app,
        [
            "ingest",
            "--incremental",
            "--raw",
            str(raw),
            "--store",
            str(store),
            "--db",
            str(db_path),
        ],
    )
    assert res_inc.exit_code == 0, res_inc.output
    assert "Bronze ready" in res_inc.output
    assert "mode=incremental" in res_inc.output
    assert "2026-12-21" in res_inc.output
    assert read_ingest_watermarks(db_path) == {
        "events": date(2026, 12, 21),
        "orders": date(2026, 12, 21),
    }

    _copy_partitions(full_raw, raw, ["2026-12-22"], copy_dimensions=False)
    res_run_inc = runner.invoke(
        app,
        [
            "run",
            "--incremental",
            "--raw",
            str(raw),
            "--store",
            str(store),
            "--db",
            str(db_path),
            "--contracts",
            str(CONTRACTS_DIR),
            "--gold-sql",
            str(GOLD_SQL_DIR),
            "--reports-dir",
            str(reports),
        ],
    )
    assert res_run_inc.exit_code == 0, res_run_inc.output
    assert "Pipeline SUCCESS" in res_run_inc.output
    assert "mode=incremental" in res_run_inc.output
    assert "quality status: PASS" in res_run_inc.output
    assert read_ingest_watermarks(db_path) == {
        "events": date(2026, 12, 22),
        "orders": date(2026, 12, 22),
    }

    runs = _fetch_pipeline_runs(db_path)
    # 2 standalone ingests + 4 stages from `run --incremental`
    assert len(runs) == 6
    last_four = runs[-4:]
    assert len({row[0] for row in last_four}) == 1
    assert [row[1] for row in last_four] == list(PIPELINE_STAGES)
    ingest_summary = json.loads(str(last_four[0][3]))
    assert ingest_summary["mode"] == "incremental"
    assert ingest_summary["new_event_partitions"] == ["2026-12-22"]
    assert ingest_summary["new_order_partitions"] == ["2026-12-22"]


def test_cli_backfill_success_and_failure_metadata(tmp_path: Path) -> None:
    raw = tmp_path / "raw"
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    reports = tmp_path / "reports"
    _generate_raw(raw, days=3, end_date=date(2026, 12, 21), seed=95)

    runner = CliRunner()
    init_res = runner.invoke(
        app,
        [
            "run",
            "--raw",
            str(raw),
            "--store",
            str(store),
            "--db",
            str(db_path),
            "--contracts",
            str(CONTRACTS_DIR),
            "--gold-sql",
            str(GOLD_SQL_DIR),
            "--reports-dir",
            str(reports),
        ],
    )
    assert init_res.exit_code == 0, init_res.output

    conn = connect(db_path)
    try:
        gmv_before = int(
            conn.execute("SELECT SUM(gmv_cents)::BIGINT FROM gold.daily_metrics").fetchone()[0]
        )
    finally:
        conn.close()

    # Adjust one order on 2026-12-20 in landing and backfill only 2026-12-20.
    order_file = raw / "orders" / "dt=2026-12-20" / "part-00000.csv"
    with order_file.open("r", encoding="utf-8", newline="") as handle:
        order_rows = list(csv.DictReader(handle))
        fieldnames = list(order_rows[0].keys())
    for row in order_rows:
        if row["status"] == "paid":
            row["order_amount_cents"] = str(int(row["order_amount_cents"]) + 100)
            row["unit_price_cents"] = str(
                int(row["order_amount_cents"]) + int(row["discount_cents"])
            )
            row["quantity"] = "1"
            break
    with order_file.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(order_rows)

    bf_res = runner.invoke(
        app,
        [
            "backfill",
            "--start-date",
            "2026-12-20",
            "--end-date",
            "2026-12-20",
            "--raw",
            str(raw),
            "--store",
            str(store),
            "--db",
            str(db_path),
            "--contracts",
            str(CONTRACTS_DIR),
            "--gold-sql",
            str(GOLD_SQL_DIR),
            "--reports-dir",
            str(reports),
            "--sample-limit",
            "3",
        ],
    )
    assert bf_res.exit_code == 0, bf_res.output
    assert "Pipeline SUCCESS" in bf_res.output
    assert "mode=backfill (2026-12-20..2026-12-20)" in bf_res.output
    assert "quality status: PASS" in bf_res.output
    assert read_ingest_watermarks(db_path) == {
        "events": date(2026, 12, 21),
        "orders": date(2026, 12, 21),
    }

    runs = _fetch_pipeline_runs(db_path)
    assert len(runs) == 8
    bf_stages = runs[4:8]
    assert len({row[0] for row in bf_stages}) == 1
    assert [(row[1], row[2]) for row in bf_stages] == [
        (stage, "success") for stage in PIPELINE_STAGES
    ]
    bf_ingest_summary = json.loads(str(bf_stages[0][3]))
    assert bf_ingest_summary["mode"] == "backfill"
    assert bf_ingest_summary["new_event_partitions"] == ["2026-12-20"]
    assert bf_ingest_summary["new_order_partitions"] == ["2026-12-20"]

    conn = connect(db_path)
    try:
        gmv_after = int(
            conn.execute("SELECT SUM(gmv_cents)::BIGINT FROM gold.daily_metrics").fetchone()[0]
        )
        assert gmv_after == gmv_before + 100
    finally:
        conn.close()

    # Failure case 1: invalid contract causes quality gate failure and exit code 1.
    bad_contracts = tmp_path / "bad_contracts"
    shutil.copytree(CONTRACTS_DIR, bad_contracts)
    (bad_contracts / "gold_daily_metrics.yaml").write_text(
        (bad_contracts / "gold_daily_metrics.yaml")
        .read_text(encoding="utf-8")
        .replace("min: 1", "min: 999999"),
        encoding="utf-8",
    )
    bf_fail_quality = runner.invoke(
        app,
        [
            "backfill",
            "--start-date",
            "2026-12-20",
            "--end-date",
            "2026-12-20",
            "--raw",
            str(raw),
            "--store",
            str(store),
            "--db",
            str(db_path),
            "--contracts",
            str(bad_contracts),
            "--gold-sql",
            str(GOLD_SQL_DIR),
            "--reports-dir",
            str(reports),
        ],
    )
    assert bf_fail_quality.exit_code == 1, bf_fail_quality.output
    assert "Pipeline FAILED" in bf_fail_quality.output
    assert "quality status: FAIL" in bf_fail_quality.output

    runs_after_q_fail = _fetch_pipeline_runs(db_path)
    assert len(runs_after_q_fail) == 12
    q_fail_stages = runs_after_q_fail[8:12]
    assert len({row[0] for row in q_fail_stages}) == 1
    assert [(row[1], row[2]) for row in q_fail_stages] == [
        ("ingest", "success"),
        ("transform", "success"),
        ("gold", "success"),
        ("quality", "failed"),
    ]

    # Failure case 2: missing raw directory stops immediately at ingest with exit code 1.
    bf_fail_ingest = runner.invoke(
        app,
        [
            "backfill",
            "--start-date",
            "2026-12-20",
            "--end-date",
            "2026-12-20",
            "--raw",
            str(tmp_path / "missing_raw"),
            "--store",
            str(store),
            "--db",
            str(db_path),
            "--contracts",
            str(CONTRACTS_DIR),
            "--gold-sql",
            str(GOLD_SQL_DIR),
            "--reports-dir",
            str(reports),
        ],
    )
    assert bf_fail_ingest.exit_code == 1, bf_fail_ingest.output
    assert "Pipeline FAILED" in bf_fail_ingest.output
    assert "ingest: failed" in bf_fail_ingest.output

    runs_after_i_fail = _fetch_pipeline_runs(db_path)
    assert len(runs_after_i_fail) == 13
    assert runs_after_i_fail[-1][1] == "ingest"
    assert runs_after_i_fail[-1][2] == "failed"
