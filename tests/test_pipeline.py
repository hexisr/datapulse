from datetime import date
from pathlib import Path

import pytest
from typer.testing import CliRunner

from datapulse.cli import app
from datapulse.db import connect, create_parquet_view
from datapulse.generate import GeneratorConfig, generate_dataset
from datapulse.gold import build_gold
from datapulse.ingest import ingest_landing
from datapulse.quality import run_quality
from datapulse.transform import transform_warehouse

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACTS_DIR = REPO_ROOT / "contracts"


def _small_config(tmp_path: Path) -> GeneratorConfig:
    return GeneratorConfig(
        out_dir=tmp_path / "raw",
        days=3,
        sessions_per_day=300,
        users=150,
        products=40,
        seed=13,
        duplicate_rate=0.04,
        late_rate=0.06,
        bad_rate=0.04,
        end_date=date(2026, 12, 20),
    )


def test_generate_ingest_transform_quality_reconciles(tmp_path: Path) -> None:
    config = _small_config(tmp_path)
    raw = config.out_dir
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    report_dir = tmp_path / "reports"

    manifest = generate_dataset(config)
    ingest_summary = ingest_landing(raw, store, db_path)
    first_transform = transform_warehouse(store, db_path, CONTRACTS_DIR)

    events = manifest["events"]
    orders = manifest["orders"]
    event_parse_errors = manifest["events"]["bad_rows"]["malformed_json"]

    # Landing -> Bronze: only malformed JSON lines are rejected at ingest time.
    assert ingest_summary["parse_errors"] == event_parse_errors
    assert ingest_summary["parse_error_sources"] == {"events": event_parse_errors}
    assert ingest_summary["event_raw_rows"] == (
        events["total_raw_rows"] - event_parse_errors
    )
    assert ingest_summary["order_raw_rows"] == orders["total_raw_rows"]

    # Bronze -> Silver: every valid source row survives exactly once; every bad
    # or duplicate row is quarantined and accounted for.
    assert first_transform["events"] == events["valid_events"]
    assert first_transform["events_late"] == events["late_events"]
    assert first_transform["events_quarantine_duplicates"] == events["duplicate_rows"]
    assert first_transform["events_quarantine_parse_errors"] == event_parse_errors
    assert first_transform["events_quarantine_invalid"] == (
        events["total_bad_rows"] - event_parse_errors
    )
    assert first_transform["quarantine_events"] == (
        events["duplicate_rows"] + events["total_bad_rows"]
    )
    assert first_transform["events"] + first_transform["quarantine_events"] == (
        events["total_raw_rows"]
    )

    assert first_transform["orders"] == orders["clean_rows"]
    assert first_transform["orders_quarantine_duplicates"] == orders["duplicate_rows"]
    assert first_transform["orders_quarantine_parse_errors"] == 0
    assert first_transform["orders_quarantine_invalid"] == orders["total_bad_rows"]
    assert first_transform["quarantine_orders"] == (
        orders["duplicate_rows"] + orders["total_bad_rows"]
    )
    assert first_transform["orders"] + first_transform["quarantine_orders"] == (
        orders["total_raw_rows"]
    )

    # Silver rebuild is deterministic/idempotent from the same Bronze input.
    second_transform = transform_warehouse(store, db_path, CONTRACTS_DIR)
    assert second_transform == first_transform
    gold_summary = build_gold(store, db_path, REPO_ROOT / "sql" / "gold")
    assert gold_summary["paid_orders"] == orders["paid_rows"]
    assert gold_summary["row_counts"]["funnel_daily"] > 0
    assert gold_summary["row_counts"]["retention_cohort"] > 0
    assert gold_summary["row_counts"]["hourly_metrics"] > 0

    conn = connect(db_path)
    try:
        report = run_quality(conn, CONTRACTS_DIR, report_dir, sample_limit=3)
        assert report.status == "pass"
        assert {dataset.dataset for dataset in report.datasets} == {
            "gold.daily_metrics",
            "gold.funnel_daily",
            "gold.hourly_metrics",
            "gold.retention_cohort",
            "silver.users",
            "silver.products",
            "silver.orders",
            "silver.events",
        }
        assert all(dataset.status == "pass" for dataset in report.datasets)
        assert all(
            check.status == "pass"
            for dataset in report.datasets
            for check in dataset.checks
        )

        scalar = lambda sql: int(conn.execute(sql).fetchone()[0])  # noqa: E731

        assert scalar(
            "SELECT COUNT(*) FROM silver.events WHERE event_date > landing_date"
        ) == 0
        assert scalar("SELECT COUNT(*) FROM silver.events WHERE is_late") == (
            events["late_events"]
        )
        assert scalar("SELECT COUNT(*) FROM silver.events WHERE event_date < landing_date") == (
            events["late_events"]
        )
        assert scalar(
            "SELECT COUNT(*) FROM silver.quarantine_events "
            "WHERE reasons IS NULL OR reasons = ''"
        ) == 0
        assert scalar(
            "SELECT COUNT(*) FROM silver.quarantine_orders "
            "WHERE reasons IS NULL OR reasons = ''"
        ) == 0
        assert scalar(
            "SELECT COUNT(DISTINCT reasons) FROM silver.quarantine_orders "
            "WHERE reasons LIKE '%malformed%'"
        ) == 0
        assert scalar(
            "SELECT COUNT(*) FROM silver.quarantine_events "
            "WHERE reasons = 'malformed_json'"
        ) == event_parse_errors
        assert scalar(
            "SELECT COUNT(*) FROM silver.events WHERE event_type = 'order_paid'"
        ) == scalar("SELECT COUNT(*) FROM silver.orders WHERE status = 'paid'")
        assert scalar("SELECT SUM(gmv_cents)::BIGINT FROM gold.daily_metrics") == scalar(
            "SELECT COALESCE(SUM(order_amount_cents), 0)::BIGINT "
            "FROM silver.orders WHERE status = 'paid'"
        )
        assert scalar(
            "SELECT SUM(sessions)::BIGINT FROM gold.funnel_daily "
            "WHERE stage = 'order_paid'"
        ) == orders["paid_rows"]
        assert scalar(
            "SELECT SUM(sessions)::BIGINT FROM gold.funnel_daily "
            "WHERE stage = 'page_view'"
        ) == scalar("SELECT COUNT(DISTINCT session_id) FROM silver.events")
        assert scalar(
            "SELECT COUNT(*) FROM ("
            "SELECT session_id FROM silver.events GROUP BY session_id "
            "HAVING COUNT(DISTINCT event_date) > 1)"
        ) == 0
        assert scalar("SELECT COUNT(*) FROM silver.orders WHERE status = 'paid'") == (
            orders["paid_rows"]
        )
        assert scalar(
            "SELECT COUNT(*) FROM silver.orders WHERE order_amount_cents != "
            "quantity * unit_price_cents - discount_cents"
        ) == 0
        assert scalar(
            "SELECT COUNT(*) FROM silver.events "
            "WHERE event_type IN ('product_view', 'add_to_cart', 'checkout_started', "
            "'order_paid') AND product_id IS NULL"
        ) == 0

        late_event = conn.execute(
            "SELECT event_date, landing_date FROM silver.events "
            "WHERE is_late LIMIT 1"
        ).fetchone()
        assert late_event is not None
        assert late_event[0] < late_event[1]
    finally:
        conn.close()

    assert (report_dir / "quality_report.json").exists()
    assert (report_dir / "quality_report.md").exists()


def test_transform_requires_bronze_files(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="ingest"):
        transform_warehouse(tmp_path / "warehouse", tmp_path / "db.duckdb", CONTRACTS_DIR)


def test_ingest_requires_raw_directory(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="generate"):
        ingest_landing(tmp_path / "missing", tmp_path / "warehouse", tmp_path / "db.duckdb")


def test_quality_gate_fails_when_silver_is_tampered(tmp_path: Path) -> None:
    config = _small_config(tmp_path)
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    manifest = generate_dataset(config)
    ingest_landing(config.out_dir, store, db_path)
    transform_warehouse(store, db_path, CONTRACTS_DIR)
    build_gold(store, db_path, REPO_ROOT / "sql" / "gold")
    assert manifest["events"]["valid_events"] > 0

    # Inject a duplicate into Silver and publish a new view; quality must fail.
    conn = connect(db_path)
    try:
        tampered = (store / "silver" / "events_tampered.parquet").resolve().as_posix()
        conn.execute(
            "COPY (SELECT * FROM silver.events UNION ALL "
            "SELECT * FROM (SELECT * FROM silver.events LIMIT 1)) "
            f"TO '{tampered}' (FORMAT PARQUET)"
        )
        create_parquet_view(conn, "silver.events", tampered)
        report = run_quality(conn, CONTRACTS_DIR, tmp_path / "reports")
    finally:
        conn.close()
    assert report.status == "fail"
    events_result = next(
        dataset for dataset in report.datasets if dataset.dataset == "silver.events"
    )
    assert events_result.status == "fail"
    failed = {check.name for check in events_result.checks if check.status == "fail"}
    assert "event_id_unique" in failed


def test_cli_runs_full_local_pipeline(tmp_path: Path) -> None:
    runner = CliRunner()
    raw = tmp_path / "raw"
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    reports = tmp_path / "reports"

    result = runner.invoke(
        app,
        [
            "generate",
            "--out",
            str(raw),
            "--days",
            "2",
            "--sessions-per-day",
            "150",
            "--users",
            "80",
            "--products",
            "20",
            "--seed",
            "3",
            "--duplicate-rate",
            "0.02",
            "--late-rate",
            "0.05",
            "--bad-rate",
            "0.03",
            "--end-date",
            "2026-12-20",
        ],
    )
    assert result.exit_code == 0, result.output
    assert "Generated" in result.output

    result = runner.invoke(
        app,
        [
            "ingest",
            "--raw",
            str(raw),
            "--store",
            str(store),
            "--db",
            str(db_path),
        ],
    )
    assert result.exit_code == 0, result.output
    assert "Bronze ready" in result.output

    result = runner.invoke(
        app,
        [
            "transform",
            "--store",
            str(store),
            "--db",
            str(db_path),
            "--contracts",
            str(CONTRACTS_DIR),
        ],
    )
    assert result.exit_code == 0, result.output
    assert "Silver ready" in result.output

    result = runner.invoke(
        app,
        [
            "gold",
            "--store",
            str(store),
            "--db",
            str(db_path),
            "--sql",
            str(REPO_ROOT / "sql" / "gold"),
        ],
    )
    assert result.exit_code == 0, result.output
    assert "Gold ready" in result.output

    result = runner.invoke(
        app,
        [
            "quality",
            "--db",
            str(db_path),
            "--contracts",
            str(CONTRACTS_DIR),
            "--out",
            str(reports),
        ],
    )
    assert result.exit_code == 0, result.output
    assert "Quality PASS" in result.output
    assert (reports / "quality_report.json").exists()
