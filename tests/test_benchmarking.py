from __future__ import annotations

import math
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from datapulse.benchmarking import (
    EXPECTED_EVENTS_PER_SESSION,
    collect_sizes,
    default_label,
    directory_size,
    extract_stage_rows,
    format_bytes,
    format_duration_ms,
    parquet_stats,
    plan_sessions_per_day,
    render_markdown,
    summarize_stage_timings,
)


def test_expected_events_per_session_matches_generator_recipe() -> None:
    page_views = 1 + 0.35
    product_views = 0.72 * (0.65 * 1 + 0.25 * 2 + 0.10 * 3)
    add_to_cart = 0.72 * 0.33
    checkout_started = 0.72 * 0.33 * 0.38
    order_paid = 0.72 * 0.33 * 0.38 * 0.62 * 0.88
    expected = page_views + product_views + add_to_cart + checkout_started + order_paid
    assert EXPECTED_EVENTS_PER_SESSION == pytest.approx(expected)


def test_plan_sessions_per_day_derives_from_target_and_respects_override() -> None:
    sessions = plan_sessions_per_day(1_000_000, 30)
    assert sessions == math.ceil(1_000_000 / (30 * EXPECTED_EVENTS_PER_SESSION))
    assert sessions * 30 * EXPECTED_EVENTS_PER_SESSION >= 1_000_000
    assert (sessions - 1) * 30 * EXPECTED_EVENTS_PER_SESSION < 1_000_000
    assert plan_sessions_per_day(1_000_000, 30, explicit_sessions_per_day=7) == 7
    assert plan_sessions_per_day(100, 3, events_per_session=10.0) == 4


def test_plan_sessions_per_day_rejects_invalid_inputs() -> None:
    with pytest.raises(ValueError, match="days"):
        plan_sessions_per_day(100, 0)
    with pytest.raises(ValueError, match="target_events"):
        plan_sessions_per_day(0, 3)
    with pytest.raises(ValueError, match="sessions_per_day"):
        plan_sessions_per_day(100, 3, explicit_sessions_per_day=0)
    with pytest.raises(ValueError, match="events_per_session"):
        plan_sessions_per_day(100, 3, events_per_session=0.0)


def test_default_label_formats_common_scales() -> None:
    assert default_label(100_000) == "100k"
    assert default_label(1_000_000) == "1m"
    assert default_label(10_000_000) == "10m"
    assert default_label(12_345) == "12345"
    assert default_label(1_500_000) == "1500k"


def test_format_helpers_handle_missing_and_units() -> None:
    assert format_bytes(None) == "n/a"
    assert format_bytes(0) == "0.00 B"
    assert format_bytes(1024) == "1.00 KiB"
    assert format_bytes(1024**3) == "1.00 GiB"
    assert format_duration_ms(None) == "n/a"
    assert format_duration_ms(1500) == "1.500"


def test_directory_size_sums_nested_files_and_missing_path(tmp_path: Path) -> None:
    (tmp_path / "nested").mkdir()
    (tmp_path / "nested" / "one.txt").write_bytes(b"1234")
    (tmp_path / "two.bin").write_bytes(b"abc")
    assert directory_size(tmp_path) == 7
    assert directory_size(tmp_path / "two.bin") == 3
    assert directory_size(tmp_path / "missing") == 0


def test_parquet_stats_counts_rows_files_and_bytes(tmp_path: Path) -> None:
    table = pa.table({"id": [1, 2, 3], "value": ["a", "b", "c"]})
    path = tmp_path / "sample.parquet"
    pq.write_table(table, path)
    assert parquet_stats(tmp_path) == {
        "files": 1,
        "rows": 3,
        "bytes": path.stat().st_size,
    }
    assert parquet_stats(tmp_path / "missing") == {"files": 0, "rows": 0, "bytes": 0}


def test_collect_sizes_handles_partitioned_and_legacy_layouts(tmp_path: Path) -> None:
    def write(path: Path, rows: int) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.table({"id": list(range(rows))}), path)

    store = tmp_path / "warehouse"
    # Partitioned Silver facts (current layout) plus a legacy single-file table.
    write(store / "silver" / "events" / "2026-01-01" / "part-00000.parquet", 3)
    write(store / "silver" / "events" / "2026-01-02" / "part-00000.parquet", 2)
    write(store / "silver" / "orders.parquet", 4)
    write(
        store / "silver" / "quarantine" / "events" / "2026-01-01" / "part-00000.parquet",
        1,
    )
    # Partitioned Gold mart (current layout).
    write(
        store / "gold" / "daily_metrics" / "2026-01-01" / "part-00000.parquet",
        5,
    )

    sizes = collect_sizes(tmp_path)
    assert sizes["silver"]["events"]["rows"] == 5
    assert sizes["silver"]["events"]["files"] == 2
    assert sizes["silver"]["orders"]["rows"] == 4
    assert sizes["silver"]["quarantine_events"]["rows"] == 1
    assert sizes["gold"]["tables"]["daily_metrics"]["rows"] == 5
    assert sizes["gold"]["parquet_rows"] == 5


def test_summarize_stage_timings_aggregates_sorted_samples() -> None:
    runs = [
        {
            "stages": [
                {"stage": "ingest", "duration_ms": 300, "peak_rss_bytes": 200},
                {"stage": "gold", "duration_ms": 50, "peak_rss_bytes": 100},
            ]
        },
        {
            "stages": [
                {"stage": "ingest", "duration_ms": 100, "peak_rss_bytes": 400},
                {"stage": "ingest", "duration_ms": None, "peak_rss_bytes": None},
            ]
        },
    ]
    summary = summarize_stage_timings(runs)
    assert summary["ingest"]["samples"] == 2
    assert summary["ingest"]["duration_ms_min"] == 100
    assert summary["ingest"]["duration_ms_median"] == 200
    assert summary["ingest"]["duration_ms_max"] == 300
    assert summary["ingest"]["peak_rss_bytes_max"] == 400
    assert summary["gold"] == {
        "samples": 1,
        "duration_ms_min": 50,
        "duration_ms_median": 50,
        "duration_ms_max": 50,
        "peak_rss_bytes_max": 100,
    }


def test_extract_stage_rows_selects_known_fields() -> None:
    assert extract_stage_rows(
        "ingest",
        {
            "event_raw_rows": 10,
            "order_raw_rows": 2,
            "parse_errors": 1,
            "users": 5,
            "products": 3,
            "unrelated": "ignored",
        },
    ) == {
        "event_raw_rows": 10,
        "order_raw_rows": 2,
        "parse_errors": 1,
        "users": 5,
        "products": 3,
    }
    quality_rows = extract_stage_rows(
        "quality", {"status": "pass", "checks": 4, "unrelated": 1}
    )
    assert quality_rows["status"] == "pass"
    assert quality_rows["checks"] == 4
    assert "unrelated" not in quality_rows
    assert extract_stage_rows("unknown", {"x": 1}) == {}
    assert extract_stage_rows("gold", None)["row_counts"] is None


def test_render_markdown_includes_core_sections() -> None:
    stages = [
        {
            "stage": "generate",
            "status": "success",
            "duration_ms": 1500,
            "peak_rss_bytes": 100 * 1024 * 1024,
            "rows": {},
        },
        {
            "stage": "ingest",
            "status": "success",
            "duration_ms": 500,
            "peak_rss_bytes": 200 * 1024 * 1024,
            "rows": {},
        },
    ]
    result = {
        "label": "tiny",
        "status": "success",
        "generated_at": "2026-01-01T00:00:00+00:00",
        "command": "python benchmarks/benchmark_pipeline.py --target-events 1000",
        "environment": {
            "os": "TestOS",
            "python": "3.12.0",
            "duckdb": "2.0.0",
            "pyarrow": "26.0.0",
            "cpu_logical": 4,
            "ram_total_bytes": 8 * 1024**3,
        },
        "parameters": {"target_events": 1000, "days": 1, "seed": 42, "repeats": 1},
        "dataset": {
            "actual_valid_events": 900,
            "actual_event_rows_raw": 910,
            "order_clean_rows": 10,
            "order_paid_rows": 9,
            "order_cancelled_rows": 1,
            "order_rows_raw": 11,
        },
        "runs": [
            {
                "repeat": 1,
                "status": "success",
                "stages": stages,
                "sizes": {
                    "raw": {"total_bytes": 1000},
                    "bronze": {"total_bytes": 2000, "all_parquet": {"rows": 910}},
                    "silver": {"total_bytes": 1500, "all_parquet": {"rows": 900}},
                    "gold": {"total_bytes": 100, "parquet_rows": 5},
                    "warehouse_duckdb_bytes": 50,
                    "reports_bytes": 20,
                    "workspace_total_bytes": 5000,
                },
            }
        ],
        "summary": summarize_stage_timings(
            [{"stages": stages}]
        ),
        "notes": ["synthetic data"],
    }
    markdown = render_markdown(result)
    assert "# DataPulse 规模基准：tiny" in markdown
    assert "## 环境" in markdown
    assert "## 输出大小" in markdown
    assert "| generate | success | 1.500 | 100.0 |" in markdown
    assert "| ingest | success | 0.500 | 200.0 |" in markdown
    assert "8.00 GiB" in markdown
    assert "synthetic data" in markdown
