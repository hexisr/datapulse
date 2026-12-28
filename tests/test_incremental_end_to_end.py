from __future__ import annotations

import csv
import json
import shutil
import time
from datetime import date
from pathlib import Path

from typer.testing import CliRunner

from datapulse.changes import (
    STAGE_GOLD,
    STAGE_TRANSFORM,
    read_pending_changes_from_db,
)
from datapulse.cli import app
from datapulse.db import connect
from datapulse.generate import GeneratorConfig, generate_dataset
from datapulse.gold import build_gold
from datapulse.ingest import ingest_landing
from datapulse.runs import PIPELINE_STAGES, run_pipeline
from datapulse.transform import transform_warehouse

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACTS_DIR = REPO_ROOT / "contracts"
GOLD_SQL_DIR = REPO_ROOT / "sql" / "gold"

_GOLD_ORDER_BY = {
    "daily_metrics": "date",
    "funnel_daily": "date, stage_order",
    "retention_cohort": "cohort_date, day_number",
    "hourly_metrics": "date, hour",
}


def _generate_raw(
    out_dir: Path,
    *,
    days: int = 4,
    end_date: date = date(2026, 12, 22),
    seed: int = 61,
    late_rate: float = 0.05,
) -> dict[str, object]:
    config = GeneratorConfig(
        out_dir=out_dir,
        days=days,
        sessions_per_day=200,
        users=120,
        products=30,
        seed=seed,
        duplicate_rate=0.04,
        late_rate=late_rate,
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


def _parquet_mtimes(root: Path) -> dict[str, int]:
    return {
        path.relative_to(root).as_posix(): path.stat().st_mtime_ns
        for path in sorted(root.rglob("*.parquet"))
    }


def _fetch_runs(db_path: Path) -> list[tuple[object, ...]]:
    conn = connect(db_path)
    try:
        return conn.execute(
            """
            SELECT run_id, stage, status, summary_json
            FROM ops.pipeline_runs
            ORDER BY started_at, stage
            """
        ).fetchall()
    finally:
        conn.close()


def _rows(db_path: Path, sql: str) -> list[tuple[object, ...]]:
    conn = connect(db_path)
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


def _assert_silver_and_gold_equal(inc_db: Path, full_db: Path) -> None:
    queries = {
        "silver.events": (
            "SELECT * EXCLUDE (ingested_at) FROM silver.events "
            "ORDER BY landing_date, source_file, line_no"
        ),
        "silver.orders": (
            "SELECT * EXCLUDE (ingested_at) FROM silver.orders "
            "ORDER BY landing_date, source_file, line_no"
        ),
        "quarantine_events": (
            "SELECT * FROM silver.quarantine_events "
            "ORDER BY landing_date, source_file, line_no, reasons"
        ),
        "quarantine_orders": (
            "SELECT * FROM silver.quarantine_orders "
            "ORDER BY landing_date, source_file, line_no, reasons"
        ),
    }
    for name in _GOLD_ORDER_BY:
        queries[f"gold.{name}"] = (
            f"SELECT * FROM gold.{name} ORDER BY {_GOLD_ORDER_BY[name]}"
        )
    for name, sql in queries.items():
        assert _rows(inc_db, sql) == _rows(full_db, sql), name


def _pipeline_args(
    raw: Path, store: Path, db_path: Path, reports: Path
) -> list[str]:
    return [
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
    ]


def test_incremental_noop_skips_silver_gold_and_records_cli_metadata(
    tmp_path: Path,
) -> None:
    full_raw = tmp_path / "full_raw"
    raw = tmp_path / "raw"
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    reports = tmp_path / "reports"
    _generate_raw(full_raw, days=3, end_date=date(2026, 12, 21), seed=101)
    _copy_partitions(full_raw, raw, ["2026-12-19", "2026-12-20"])

    first = run_pipeline(
        raw_dir=raw,
        store_dir=store,
        db_path=db_path,
        contracts_dir=CONTRACTS_DIR,
        gold_sql_dir=GOLD_SQL_DIR,
        reports_dir=reports,
    )
    assert first.status == "success"
    assert first.quality_status == "pass"

    _copy_partitions(full_raw, raw, ["2026-12-21"], copy_dimensions=False)
    changed = run_pipeline(
        raw_dir=raw,
        store_dir=store,
        db_path=db_path,
        contracts_dir=CONTRACTS_DIR,
        gold_sql_dir=GOLD_SQL_DIR,
        reports_dir=reports,
        incremental=True,
    )
    assert changed.status == "success"
    assert changed.quality_status == "pass"
    by_stage = {stage.stage: stage for stage in changed.stages}
    assert by_stage["ingest"].summary is not None
    assert by_stage["ingest"].summary["new_event_partitions"] == ["2026-12-21"]
    assert by_stage["transform"].summary is not None
    assert by_stage["transform"].summary["mode"] == "incremental"
    assert by_stage["transform"].summary["rewritten_order_partitions"] == [
        "2026-12-21"
    ]
    assert by_stage["gold"].summary is not None
    assert by_stage["gold"].summary["mode"] == "incremental"

    silver_mtimes = _parquet_mtimes(store / "silver")
    gold_mtimes = _parquet_mtimes(store / "gold")
    counts_before = {
        name: _rows(db_path, f"SELECT COUNT(*) FROM {name}")[0][0]
        for name in ("silver.events", "silver.orders", "gold.daily_metrics")
    }
    runs_before = _fetch_runs(db_path)
    time.sleep(0.02)

    runner = CliRunner()
    res = runner.invoke(
        app,
        ["run", "--incremental", *_pipeline_args(raw, store, db_path, reports)],
    )
    assert res.exit_code == 0, res.output
    assert "Pipeline SUCCESS" in res.output
    assert "mode=incremental" in res.output
    assert "quality status: PASS" in res.output
    for stage in PIPELINE_STAGES:
        assert f"{stage}: success" in res.output
    assert "transform detail: mode=incremental noop=True" in res.output
    assert "gold detail: mode=incremental noop=True" in res.output

    assert _parquet_mtimes(store / "silver") == silver_mtimes
    assert _parquet_mtimes(store / "gold") == gold_mtimes
    assert counts_before == {
        name: _rows(db_path, f"SELECT COUNT(*) FROM {name}")[0][0]
        for name in counts_before
    }
    assert read_pending_changes_from_db(db_path, STAGE_TRANSFORM) == []
    assert read_pending_changes_from_db(db_path, STAGE_GOLD) == []

    runs_after = _fetch_runs(db_path)
    assert len(runs_after) == len(runs_before) + 4
    new_rows = runs_after[-4:]
    assert len({row[0] for row in new_rows}) == 1
    assert [row[1] for row in new_rows] == list(PIPELINE_STAGES)
    assert [row[2] for row in new_rows] == ["success"] * 4
    summaries = {str(row[1]): json.loads(str(row[3])) for row in new_rows}
    assert summaries["ingest"]["noop"] is True
    assert summaries["transform"]["noop"] is True
    assert summaries["gold"]["noop"] is True
    assert summaries["quality"]["status"] == "pass"

    # Manual incremental commands after `ingest --incremental`: all no-op and
    # none of the Silver/Gold files are rewritten.
    for args in (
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
        [
            "transform",
            "--store",
            str(store),
            "--db",
            str(db_path),
            "--contracts",
            str(CONTRACTS_DIR),
        ],
        [
            "gold",
            "--store",
            str(store),
            "--db",
            str(db_path),
            "--sql",
            str(GOLD_SQL_DIR),
        ],
    ):
        manual = runner.invoke(app, args)
        assert manual.exit_code == 0, manual.output
        assert "no-op" in manual.output
    assert _parquet_mtimes(store / "silver") == silver_mtimes
    assert _parquet_mtimes(store / "gold") == gold_mtimes


def test_incremental_matches_full_rebuild_with_async_events_and_orders(
    tmp_path: Path,
) -> None:
    full_raw = tmp_path / "full_raw"
    inc_raw = tmp_path / "inc_raw"
    full_store = tmp_path / "full_warehouse"
    inc_store = tmp_path / "inc_warehouse"
    full_db = tmp_path / "full.duckdb"
    inc_db = tmp_path / "inc.duckdb"
    _generate_raw(full_raw, days=4, end_date=date(2026, 12, 22), seed=203)

    full_ingest = ingest_landing(full_raw, full_store, full_db)
    full_transform = transform_warehouse(full_store, full_db, CONTRACTS_DIR)
    full_gold = build_gold(full_store, full_db, GOLD_SQL_DIR)
    assert full_ingest["mode"] == "full"

    _copy_partitions(full_raw, inc_raw, ["2026-12-19", "2026-12-20"])
    ingest_landing(inc_raw, inc_store, inc_db)
    transform_warehouse(inc_store, inc_db, CONTRACTS_DIR)
    build_gold(inc_store, inc_db, GOLD_SQL_DIR)

    # events for 2026-12-21 arrive first: order_paid events that reference the
    # not-yet-arrived orders must be quarantined at first.
    _copy_partitions(
        full_raw,
        inc_raw,
        ["2026-12-21"],
        sources=("events",),
        copy_dimensions=False,
    )
    ingest_landing(inc_raw, inc_store, inc_db, incremental=True)
    events_only_transform = transform_warehouse(
        inc_store, inc_db, CONTRACTS_DIR, incremental=True
    )
    build_gold(inc_store, inc_db, GOLD_SQL_DIR, incremental=True)
    events_before_orders = int(
        _rows(inc_db, "SELECT COUNT(*) FROM silver.events")[0][0]
    )

    # orders for 2026-12-21 arrive later: previously orphaned events must be
    # re-validated and moved out of quarantine.
    _copy_partitions(
        full_raw,
        inc_raw,
        ["2026-12-21"],
        sources=("orders",),
        copy_dimensions=False,
    )
    ingest_landing(inc_raw, inc_store, inc_db, incremental=True)
    orders_transform = transform_warehouse(
        inc_store, inc_db, CONTRACTS_DIR, incremental=True
    )
    build_gold(inc_store, inc_db, GOLD_SQL_DIR, incremental=True)
    events_after_orders = int(
        _rows(inc_db, "SELECT COUNT(*) FROM silver.events")[0][0]
    )
    assert events_after_orders > events_before_orders
    assert events_only_transform["events"] < orders_transform["events"]

    _copy_partitions(
        full_raw,
        inc_raw,
        ["2026-12-22"],
        copy_dimensions=False,
    )
    ingest_landing(inc_raw, inc_store, inc_db, incremental=True)
    inc_transform = transform_warehouse(
        inc_store, inc_db, CONTRACTS_DIR, incremental=True
    )
    inc_gold = build_gold(inc_store, inc_db, GOLD_SQL_DIR, incremental=True)

    _assert_silver_and_gold_equal(inc_db, full_db)

    count_keys = (
        "users",
        "products",
        "events",
        "events_late",
        "orders",
        "quarantine_events",
        "quarantine_orders",
        "events_quarantine_duplicates",
        "events_quarantine_parse_errors",
        "events_quarantine_invalid",
        "orders_quarantine_duplicates",
        "orders_quarantine_parse_errors",
        "orders_quarantine_invalid",
    )
    assert {key: inc_transform[key] for key in count_keys} == {
        key: full_transform[key] for key in count_keys
    }
    for key in ("row_counts", "gmv_cents", "paid_orders", "min_date", "max_date"):
        assert inc_gold[key] == full_gold[key], key


def test_backfill_refreshes_only_the_affected_window_and_is_idempotent(
    tmp_path: Path,
) -> None:
    raw = tmp_path / "raw"
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    reports = tmp_path / "reports"
    # No late events in this scenario so every business date maps 1:1 to a
    # landing date and the affected window is exactly 2026-12-20.
    _generate_raw(
        raw,
        days=4,
        end_date=date(2026, 12, 22),
        seed=207,
        late_rate=0.0,
    )
    initial = run_pipeline(
        raw_dir=raw,
        store_dir=store,
        db_path=db_path,
        contracts_dir=CONTRACTS_DIR,
        gold_sql_dir=GOLD_SQL_DIR,
        reports_dir=reports,
    )
    assert initial.status == "success"

    silver_before = _parquet_mtimes(store / "silver")
    gold_before = _parquet_mtimes(store / "gold")
    gmv_before = int(
        _rows(db_path, "SELECT SUM(gmv_cents)::BIGINT FROM gold.daily_metrics")[0][0]
    )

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

    time.sleep(0.02)
    bf = run_pipeline(
        raw_dir=raw,
        store_dir=store,
        db_path=db_path,
        contracts_dir=CONTRACTS_DIR,
        gold_sql_dir=GOLD_SQL_DIR,
        reports_dir=reports,
        start_date="2026-12-20",
        end_date="2026-12-20",
    )
    assert bf.status == "success"
    assert bf.quality_status == "pass"
    assert bf.mode == "backfill"
    bf_stages = {stage.stage: stage for stage in bf.stages}
    assert bf_stages["transform"].summary is not None
    assert bf_stages["transform"].summary["rewritten_order_partitions"] == [
        "2026-12-20"
    ]
    # Backfill replaces both Landing sources in the requested range, so the
    # event partition for the target landing date is refreshed as well.
    assert bf_stages["transform"].summary["rewritten_event_partitions"] == [
        "2026-12-20"
    ]
    assert bf_stages["gold"].summary is not None
    assert bf_stages["gold"].summary["rewritten_partitions"] == {
        "daily_metrics": ["2026-12-20"],
        "funnel_daily": ["2026-12-20"],
        "retention_cohort": [],
        "hourly_metrics": ["2026-12-20"],
    }

    gmv_after = int(
        _rows(db_path, "SELECT SUM(gmv_cents)::BIGINT FROM gold.daily_metrics")[0][0]
    )
    assert gmv_after == gmv_before + 100

    silver_after = _parquet_mtimes(store / "silver")
    gold_after = _parquet_mtimes(store / "gold")
    assert silver_after["orders/2026-12-20/part-00000.parquet"] != silver_before[
        "orders/2026-12-20/part-00000.parquet"
    ]
    assert gold_after["daily_metrics/2026-12-20/part-00000.parquet"] != gold_before[
        "daily_metrics/2026-12-20/part-00000.parquet"
    ]
    assert gold_after["funnel_daily/2026-12-20/part-00000.parquet"] != gold_before[
        "funnel_daily/2026-12-20/part-00000.parquet"
    ]
    assert gold_after["hourly_metrics/2026-12-20/part-00000.parquet"] != gold_before[
        "hourly_metrics/2026-12-20/part-00000.parquet"
    ]
    for rel, mtime in silver_before.items():
        # Ingest has always refreshed the small user/product dimensions on
        # every non-noop incremental/backfill run; facts are window-scoped.
        if rel in {"users.parquet", "products.parquet"} or "2026-12-20" in rel:
            continue
        assert silver_after[rel] == mtime, rel
    for rel, mtime in gold_before.items():
        if "2026-12-20" in rel:
            continue
        assert gold_after[rel] == mtime, rel

    snapshot = {
        "silver.events": _rows(
            db_path,
            "SELECT * EXCLUDE (ingested_at) FROM silver.events ORDER BY ALL",
        ),
        "silver.orders": _rows(
            db_path,
            "SELECT * EXCLUDE (ingested_at) FROM silver.orders ORDER BY ALL",
        ),
        "gold.daily_metrics": _rows(
            db_path, "SELECT * FROM gold.daily_metrics ORDER BY ALL"
        ),
    }
    time.sleep(0.02)
    # Repeating the same backfill must not double-count or touch other windows.
    bf_repeat = run_pipeline(
        raw_dir=raw,
        store_dir=store,
        db_path=db_path,
        contracts_dir=CONTRACTS_DIR,
        gold_sql_dir=GOLD_SQL_DIR,
        reports_dir=reports,
        start_date="2026-12-20",
        end_date="2026-12-20",
    )
    assert bf_repeat.status == "success"
    assert bf_repeat.quality_status == "pass"
    assert snapshot == {
        "silver.events": _rows(
            db_path,
            "SELECT * EXCLUDE (ingested_at) FROM silver.events ORDER BY ALL",
        ),
        "silver.orders": _rows(
            db_path,
            "SELECT * EXCLUDE (ingested_at) FROM silver.orders ORDER BY ALL",
        ),
        "gold.daily_metrics": _rows(
            db_path, "SELECT * FROM gold.daily_metrics ORDER BY ALL"
        ),
    }
    gold_repeat = _parquet_mtimes(store / "gold")
    for rel, mtime in gold_after.items():
        if "2026-12-20" in rel:
            continue
        assert gold_repeat[rel] == mtime, rel


def test_dimension_refresh_revalidates_historical_rows_like_full_rebuild(
    tmp_path: Path,
) -> None:
    full_raw = tmp_path / "full_raw"
    raw = tmp_path / "raw"
    full_store = tmp_path / "full_warehouse"
    inc_store = tmp_path / "inc_warehouse"
    full_db = tmp_path / "full.duckdb"
    inc_db = tmp_path / "inc.duckdb"
    _generate_raw(full_raw, days=4, end_date=date(2026, 12, 22), seed=211)
    _copy_partitions(full_raw, raw, ["2026-12-19", "2026-12-20", "2026-12-21"])

    ingest_landing(raw, inc_store, inc_db)
    transform_warehouse(inc_store, inc_db, CONTRACTS_DIR)
    build_gold(inc_store, inc_db, GOLD_SQL_DIR)

    # A previously orphan user now exists in the dimension file. Incremental
    # ingest refreshes dimensions; historical orders/events that reference this
    # user must be re-scored even though their landing partitions did not change.
    for users_file in (raw / "users" / "users.csv", full_raw / "users" / "users.csv"):
        text = users_file.read_text(encoding="utf-8")
        if "ghost_user_0001" not in text:
            users_file.write_text(
                text + "ghost_user_0001,2026-01-01,北京,25-34,organic\n",
                encoding="utf-8",
            )

    _copy_partitions(full_raw, raw, ["2026-12-22"], copy_dimensions=False)
    ingest_landing(raw, inc_store, inc_db, incremental=True)
    inc_transform = transform_warehouse(
        inc_store, inc_db, CONTRACTS_DIR, incremental=True
    )
    build_gold(inc_store, inc_db, GOLD_SQL_DIR, incremental=True)

    ingest_landing(full_raw, full_store, full_db)
    full_transform = transform_warehouse(full_store, full_db, CONTRACTS_DIR)
    build_gold(full_store, full_db, GOLD_SQL_DIR)

    _assert_silver_and_gold_equal(inc_db, full_db)
    assert inc_transform["orders"] == full_transform["orders"]
    assert inc_transform["events"] == full_transform["events"]
    assert inc_transform["events_quarantine_invalid"] == full_transform[
        "events_quarantine_invalid"
    ]
    assert inc_transform["orders_quarantine_invalid"] == full_transform[
        "orders_quarantine_invalid"
    ]


def test_cross_partition_duplicate_backfill_matches_full_and_keeps_earliest(
    tmp_path: Path,
) -> None:
    raw = tmp_path / "raw"
    full_store = tmp_path / "full_warehouse"
    inc_store = tmp_path / "inc_warehouse"
    full_db = tmp_path / "full.duckdb"
    inc_db = tmp_path / "inc.duckdb"
    reports = tmp_path / "reports"
    _generate_raw(
        raw,
        days=2,
        end_date=date(2026, 12, 20),
        seed=227,
        late_rate=0.0,
    )

    initial = run_pipeline(
        raw_dir=raw,
        store_dir=inc_store,
        db_path=inc_db,
        contracts_dir=CONTRACTS_DIR,
        gold_sql_dir=GOLD_SQL_DIR,
        reports_dir=reports,
    )
    assert initial.status == "success"
    initial_transform = next(
        stage.summary for stage in initial.stages if stage.stage == "transform"
    )
    assert initial_transform is not None
    day19_events = inc_store / "silver" / "events" / "2026-12-19" / "part-00000.parquet"
    day19_orders = inc_store / "silver" / "orders" / "2026-12-19" / "part-00000.parquet"
    day19_mtimes = {
        "events": day19_events.stat().st_mtime_ns,
        "orders": day19_orders.stat().st_mtime_ns,
    }

    # Redeliver one day-19 event and one day-19 order in the day-20 Landing
    # partition. The earliest landing record must keep winning and the later
    # copies must be quarantined rather than double-counted.
    event19 = raw / "events" / "dt=2026-12-19" / "part-00000.jsonl"
    event20 = raw / "events" / "dt=2026-12-20" / "part-00000.jsonl"
    duplicate_event = event19.read_text(encoding="utf-8").splitlines()[0]
    event20.write_text(
        event20.read_text(encoding="utf-8").rstrip("\n") + "\n" + duplicate_event + "\n",
        encoding="utf-8",
    )
    order19 = raw / "orders" / "dt=2026-12-19" / "part-00000.csv"
    order20 = raw / "orders" / "dt=2026-12-20" / "part-00000.csv"
    duplicate_order = order19.read_text(encoding="utf-8").splitlines()[1]
    order20.write_text(
        order20.read_text(encoding="utf-8").rstrip("\n") + "\n" + duplicate_order + "\n",
        encoding="utf-8",
    )

    time.sleep(0.02)
    bf = run_pipeline(
        raw_dir=raw,
        store_dir=inc_store,
        db_path=inc_db,
        contracts_dir=CONTRACTS_DIR,
        gold_sql_dir=GOLD_SQL_DIR,
        reports_dir=reports,
        start_date="2026-12-20",
        end_date="2026-12-20",
    )
    assert bf.status == "success"
    assert bf.quality_status == "pass"

    ingest_landing(raw, full_store, full_db)
    full_transform = transform_warehouse(full_store, full_db, CONTRACTS_DIR)
    build_gold(full_store, full_db, GOLD_SQL_DIR)

    _assert_silver_and_gold_equal(inc_db, full_db)
    bf_transform = next(
        stage.summary for stage in bf.stages if stage.stage == "transform"
    )
    assert bf_transform is not None
    assert bf_transform["events"] == initial_transform["events"]
    assert bf_transform["orders"] == initial_transform["orders"]
    assert bf_transform["events_quarantine_duplicates"] == (
        initial_transform["events_quarantine_duplicates"] + 1
    )
    assert bf_transform["orders_quarantine_duplicates"] == (
        initial_transform["orders_quarantine_duplicates"] + 1
    )
    assert bf_transform["events_quarantine_duplicates"] == full_transform[
        "events_quarantine_duplicates"
    ]
    assert bf_transform["orders_quarantine_duplicates"] == full_transform[
        "orders_quarantine_duplicates"
    ]
    assert day19_events.stat().st_mtime_ns == day19_mtimes["events"]
    assert day19_orders.stat().st_mtime_ns == day19_mtimes["orders"]
