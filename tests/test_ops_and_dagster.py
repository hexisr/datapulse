from __future__ import annotations

import json
import shutil
from datetime import date
from pathlib import Path
from typing import Any

import pytest
import yaml
from typer.testing import CliRunner

from datapulse.cli import app
from datapulse.db import connect
from datapulse.generate import GeneratorConfig, generate_dataset
from datapulse.history import RunHistoryError, read_pipeline_runs, read_run_stage_records
from datapulse.retry import RunRetryError, run_retry
from datapulse.runs import PIPELINE_STAGES, ensure_pipeline_runs_table, run_pipeline

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACTS_DIR = REPO_ROOT / "contracts"
GOLD_SQL_DIR = REPO_ROOT / "sql" / "gold"


def _prepare_raw(tmp_path: Path, *, seed: int = 73) -> Path:
    config = GeneratorConfig(
        out_dir=tmp_path / "raw",
        days=3,
        sessions_per_day=200,
        users=120,
        products=30,
        seed=seed,
        duplicate_rate=0.03,
        late_rate=0.05,
        bad_rate=0.03,
        end_date=date(2026, 12, 20),
    )
    generate_dataset(config)
    return config.out_dir


def _pipeline_kwargs(
    raw: Path,
    root: Path,
    *,
    contracts: Path = CONTRACTS_DIR,
    gold_sql: Path = GOLD_SQL_DIR,
) -> dict[str, Any]:
    return {
        "raw_dir": raw,
        "store_dir": root / "warehouse",
        "db_path": root / "warehouse.duckdb",
        "contracts_dir": contracts,
        "gold_sql_dir": gold_sql,
        "reports_dir": root / "reports",
        "sample_limit": 2,
    }


def _cli_path_args(
    raw: Path,
    root: Path,
    *,
    contracts: Path = CONTRACTS_DIR,
    gold_sql: Path = GOLD_SQL_DIR,
) -> list[str]:
    return [
        "--raw",
        str(raw),
        "--store",
        str(root / "warehouse"),
        "--db",
        str(root / "warehouse.duckdb"),
        "--contracts",
        str(contracts),
        "--gold-sql",
        str(gold_sql),
        "--reports-dir",
        str(root / "reports"),
        "--sample-limit",
        "2",
    ]


def _dagster_run_config(
    raw: Path,
    root: Path,
    *,
    contracts: Path = CONTRACTS_DIR,
    gold_sql: Path = GOLD_SQL_DIR,
) -> dict[str, Any]:
    return {
        "resources": {
            "settings": {
                "config": {
                    "raw_dir": str(raw),
                    "store_dir": str(root / "warehouse"),
                    "db_path": str(root / "warehouse.duckdb"),
                    "contracts_dir": str(contracts),
                    "gold_sql_dir": str(gold_sql),
                    "reports_dir": str(root / "reports"),
                    "sample_limit": 2,
                    "incremental": False,
                }
            }
        }
    }


def _fetch_runs(db_path: Path) -> list[dict[str, Any]]:
    conn = connect(db_path)
    try:
        rows = conn.execute(
            """
            SELECT
                run_id,
                stage,
                status,
                started_at,
                finished_at,
                duration_ms,
                summary_json,
                error
            FROM ops.pipeline_runs
            ORDER BY started_at,
                CASE stage
                    WHEN 'ingest' THEN 0
                    WHEN 'transform' THEN 1
                    WHEN 'gold' THEN 2
                    WHEN 'quality' THEN 3
                    ELSE 9
                END
            """
        ).fetchall()
    finally:
        conn.close()
    return [
        {
            "run_id": str(row[0]),
            "stage": row[1],
            "status": row[2],
            "started_at": row[3],
            "finished_at": row[4],
            "duration_ms": row[5],
            "summary": json.loads(row[6]) if row[6] else None,
            "error": row[7],
        }
        for row in rows
    ]


def _rows_for_run(db_path: Path, run_id: str) -> list[dict[str, Any]]:
    return [row for row in _fetch_runs(db_path) if row["run_id"] == run_id]


def _fetch_watermarks(db_path: Path) -> list[tuple[Any, ...]]:
    conn = connect(db_path)
    try:
        return conn.execute(
            "SELECT source, watermark_date, updated_at "
            "FROM ops.ingest_watermarks ORDER BY source"
        ).fetchall()
    finally:
        conn.close()


def _ops_tables(db_path: Path) -> set[str]:
    conn = connect(db_path)
    try:
        rows = conn.execute(
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = 'ops'"
        ).fetchall()
        return {str(row[0]) for row in rows}
    finally:
        conn.close()


def _fetch_retry_origins(db_path: Path) -> dict[str, tuple[str, str, str]]:
    conn = connect(db_path)
    try:
        rows = conn.execute(
            "SELECT run_id, retry_of, from_stage, source_failed_stage "
            "FROM ops.pipeline_retries ORDER BY created_at"
        ).fetchall()
    finally:
        conn.close()
    return {
        str(run_id): (str(retry_of), str(from_stage), str(source_failed_stage))
        for run_id, retry_of, from_stage, source_failed_stage in rows
    }


def _make_bad_contracts(tmp_path: Path) -> Path:
    contracts = tmp_path / "bad_contracts"
    if contracts.exists():
        shutil.rmtree(contracts)
    shutil.copytree(CONTRACTS_DIR, contracts)
    daily_path = contracts / "gold_daily_metrics.yaml"
    daily = yaml.safe_load(daily_path.read_text(encoding="utf-8"))
    for check in daily["checks"]:
        if check["name"] == "daily_rows_present":
            check["min"] = 999999
    daily_path.write_text(
        yaml.safe_dump(daily, sort_keys=False), encoding="utf-8"
    )
    return contracts


def _boom(*args: object, **kwargs: object) -> dict[str, object]:
    raise RuntimeError("stage crashed on purpose")


def test_runs_cli_rejects_missing_empty_db_and_invalid_options(tmp_path: Path) -> None:
    runner = CliRunner()
    missing = tmp_path / "missing.duckdb"
    result = runner.invoke(app, ["runs", "--db", str(missing)])
    assert result.exit_code == 1, result.output
    assert "Run history error" in result.output
    assert "not found" in result.output
    assert not missing.exists()

    empty = tmp_path / "empty.duckdb"
    empty.touch()
    empty_result = runner.invoke(app, ["runs", "--db", str(empty)])
    assert empty_result.exit_code == 1, empty_result.output
    assert "empty" in empty_result.output
    assert empty.stat().st_size == 0

    bad_invocations = [
        ["runs", "--db", str(missing), "--stage", "bogus"],
        ["runs", "--db", str(missing), "--status", "bogus"],
        ["runs", "--db", str(missing), "--limit", "0"],
        ["runs", "--db", str(missing), "--limit", "-3"],
        ["runs", "--db", str(missing), "--run-id", "   "],
    ]
    for args in bad_invocations:
        bad_result = runner.invoke(app, args)
        assert bad_result.exit_code == 1, bad_result.output
        assert "Run history error" in bad_result.output
    assert not missing.exists()


def test_runs_cli_missing_table_and_empty_history_do_not_mutate_db(
    tmp_path: Path,
) -> None:
    def normalized(text: str) -> str:
        return " ".join(text.split())

    runner = CliRunner()
    db_path = tmp_path / "warehouse.duckdb"
    conn = connect(db_path)
    conn.close()

    missing_table = runner.invoke(app, ["runs", "--db", str(db_path)])
    assert missing_table.exit_code == 1, missing_table.output
    assert "does not exist" in normalized(missing_table.output)
    assert _ops_tables(db_path) == set()

    conn = connect(db_path)
    try:
        ensure_pipeline_runs_table(conn)
    finally:
        conn.close()
    empty_table = runner.invoke(app, ["runs", "--db", str(db_path)])
    assert empty_table.exit_code == 1, empty_table.output
    assert "No pipeline runs recorded" in normalized(empty_table.output)
    assert _ops_tables(db_path) == {"pipeline_runs"}


def test_runs_cli_json_filters_limit_watermarks_and_no_mutation(tmp_path: Path) -> None:
    runner = CliRunner()
    raw = _prepare_raw(tmp_path)
    kwargs = _pipeline_kwargs(raw, tmp_path)

    first = run_pipeline(**kwargs)
    second = run_pipeline(**kwargs)
    assert first.status == second.status == "success"
    assert first.run_id != second.run_id
    rows_before = _fetch_runs(kwargs["db_path"])
    watermarks_before = _fetch_watermarks(kwargs["db_path"])

    text_result = runner.invoke(app, ["runs", "--db", str(kwargs["db_path"])])
    assert text_result.exit_code == 0, text_result.output
    assert first.run_id in text_result.output
    assert second.run_id in text_result.output
    assert "Ingest watermarks" in text_result.output
    for token in (*PIPELINE_STAGES, "events", "orders", "2026-12-20"):
        assert token in text_result.output

    json_result = runner.invoke(
        app, ["runs", "--db", str(kwargs["db_path"]), "--json"]
    )
    assert json_result.exit_code == 0, json_result.output
    payload = json.loads(json_result.output)
    assert payload["matched_runs"] == 2
    assert payload["matched_stage_records"] == 8
    assert payload["returned_runs"] == 2
    assert [run["run_id"] for run in payload["runs"]] == [
        second.run_id,
        first.run_id,
    ]
    assert payload["runs"][0]["status"] == "success"
    assert [stage["stage"] for stage in payload["runs"][0]["stages"]] == list(
        PIPELINE_STAGES
    )
    for stage in payload["runs"][0]["stages"]:
        assert stage["status"] == "success"
        assert isinstance(stage["summary"], dict)
        assert stage["retry_of"] is None
    assert [item["source"] for item in payload["watermarks"]] == ["events", "orders"]
    assert {item["watermark_date"] for item in payload["watermarks"]} == {"2026-12-20"}

    limited = runner.invoke(
        app,
        ["runs", "--db", str(kwargs["db_path"]), "--limit", "1", "--json"],
    )
    assert limited.exit_code == 0, limited.output
    limited_payload = json.loads(limited.output)
    assert limited_payload["matched_runs"] == 2
    assert limited_payload["matched_stage_records"] == 8
    assert limited_payload["returned_runs"] == 1
    assert [run["run_id"] for run in limited_payload["runs"]] == [second.run_id]
    assert len(limited_payload["runs"][0]["stages"]) == 4

    by_run = runner.invoke(
        app,
        ["runs", "--db", str(kwargs["db_path"]), "--run-id", first.run_id, "--json"],
    )
    assert by_run.exit_code == 0, by_run.output
    by_run_payload = json.loads(by_run.output)
    assert by_run_payload["matched_runs"] == 1
    assert by_run_payload["matched_stage_records"] == 4
    assert [run["run_id"] for run in by_run_payload["runs"]] == [first.run_id]

    quality_ok = runner.invoke(
        app,
        [
            "runs",
            "--db",
            str(kwargs["db_path"]),
            "--stage",
            "quality",
            "--status",
            "success",
            "--json",
        ],
    )
    assert quality_ok.exit_code == 0, quality_ok.output
    quality_payload = json.loads(quality_ok.output)
    assert quality_payload["matched_runs"] == 2
    assert quality_payload["matched_stage_records"] == 2
    for run in quality_payload["runs"]:
        assert [stage["stage"] for stage in run["stages"]] == ["quality"]

    no_match = runner.invoke(
        app,
        ["runs", "--db", str(kwargs["db_path"]), "--status", "failed"],
    )
    assert no_match.exit_code == 1, no_match.output
    assert "No pipeline runs matched the filters" in no_match.output

    assert _fetch_runs(kwargs["db_path"]) == rows_before
    assert _fetch_watermarks(kwargs["db_path"]) == watermarks_before


def test_runs_cli_handles_missing_watermark_table(tmp_path: Path) -> None:
    runner = CliRunner()
    raw = _prepare_raw(tmp_path)
    kwargs = _pipeline_kwargs(raw, tmp_path)
    run = run_pipeline(**kwargs)
    conn = connect(kwargs["db_path"])
    try:
        conn.execute("DROP TABLE ops.ingest_watermarks")
    finally:
        conn.close()

    text_result = runner.invoke(app, ["runs", "--db", str(kwargs["db_path"])])
    assert text_result.exit_code == 0, text_result.output
    assert run.run_id in text_result.output
    assert "none recorded" in text_result.output

    json_result = runner.invoke(
        app, ["runs", "--db", str(kwargs["db_path"]), "--json"]
    )
    assert json_result.exit_code == 0, json_result.output
    payload = json.loads(json_result.output)
    assert payload["watermarks"] == []
    assert [item["run_id"] for item in payload["runs"]] == [run.run_id]

    history = read_pipeline_runs(kwargs["db_path"], run_id=run.run_id)
    assert history.returned_runs == 1
    assert history.watermarks == []


def test_retry_from_failed_transform_succeeds_and_records_lineage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = _prepare_raw(tmp_path)
    kwargs = _pipeline_kwargs(raw, tmp_path)
    with monkeypatch.context() as patch:
        patch.setattr("datapulse.runs.transform_warehouse", _boom)
        failed = run_pipeline(**kwargs)
    assert failed.status == "failed"
    assert failed.failed_stage == "transform"
    assert [stage.stage for stage in failed.stages] == ["ingest", "transform"]
    old_rows_before = _rows_for_run(kwargs["db_path"], failed.run_id)

    retried = run_retry(failed.run_id, **kwargs)
    assert retried.status == "success", retried.error
    assert retried.run_id != failed.run_id
    assert retried.retry_of == failed.run_id
    assert retried.from_stage == "transform"
    assert retried.source_failed_stage == "transform"
    assert retried.skipped_stages == ["ingest"]
    assert [stage.stage for stage in retried.stages] == [
        "transform",
        "gold",
        "quality",
    ]
    assert all(stage.status == "success" for stage in retried.stages)
    assert retried.quality_status == "pass"
    assert retried.quality_report is not None
    assert (tmp_path / "reports" / "quality_report.json").exists()

    old_rows_after = _rows_for_run(kwargs["db_path"], failed.run_id)
    assert old_rows_after == old_rows_before
    assert [(row["stage"], row["status"]) for row in old_rows_after] == [
        ("ingest", "success"),
        ("transform", "failed"),
    ]

    new_rows = _rows_for_run(kwargs["db_path"], retried.run_id)
    assert [(row["stage"], row["status"]) for row in new_rows] == [
        ("transform", "success"),
        ("gold", "success"),
        ("quality", "success"),
    ]
    for row in new_rows:
        assert row["summary"]["retry_of"] == failed.run_id
        assert row["summary"]["retry_from_stage"] == "transform"
        assert row["summary"]["retry_source_failed_stage"] == "transform"
    assert _fetch_retry_origins(kwargs["db_path"]) == {
        retried.run_id: (failed.run_id, "transform", "transform")
    }

    history = read_pipeline_runs(kwargs["db_path"], run_id=retried.run_id)
    group = history.runs[0]
    assert group.status == "success"
    assert group.retry_of == failed.run_id
    assert group.retry_from_stage == "transform"
    assert [stage.stage for stage in read_run_stage_records(
        kwargs["db_path"], failed.run_id
    )] == ["ingest", "transform"]


def test_retry_cli_from_ingest_failure_uses_explicit_paths(tmp_path: Path) -> None:
    runner = CliRunner()
    raw = _prepare_raw(tmp_path)
    kwargs = _pipeline_kwargs(raw, tmp_path)
    failed = run_pipeline(**{**kwargs, "raw_dir": tmp_path / "missing_raw"})
    assert failed.status == "failed"
    assert failed.failed_stage == "ingest"
    assert _rows_for_run(kwargs["db_path"], failed.run_id)[0]["status"] == "failed"

    result = runner.invoke(
        app,
        [
            "retry",
            "--run-id",
            failed.run_id,
            *_cli_path_args(raw, tmp_path),
        ],
    )
    assert result.exit_code == 0, result.output
    assert "Pipeline SUCCESS" in result.output
    assert f"retry_of={failed.run_id}" in result.output
    assert "from_stage=ingest" in result.output
    for stage in PIPELINE_STAGES:
        assert f"{stage}: success" in result.output
    assert "quality status: PASS" in result.output
    assert "skipped stages" not in result.output

    rows = _fetch_runs(kwargs["db_path"])
    old_rows = [row for row in rows if row["run_id"] == failed.run_id]
    assert [(row["stage"], row["status"]) for row in old_rows] == [
        ("ingest", "failed")
    ]
    new_run_ids = {row["run_id"] for row in rows} - {failed.run_id}
    assert len(new_run_ids) == 1
    new_run_id = next(iter(new_run_ids))
    new_rows = _rows_for_run(kwargs["db_path"], new_run_id)
    assert [(row["stage"], row["status"]) for row in new_rows] == [
        (stage, "success") for stage in PIPELINE_STAGES
    ]
    ingest_summary = next(
        row["summary"] for row in new_rows if row["stage"] == "ingest"
    )
    assert ingest_summary["mode"] == "full"
    for row in new_rows:
        assert row["summary"]["retry_of"] == failed.run_id
        assert row["summary"]["retry_from_stage"] == "ingest"
        assert row["summary"]["retry_source_failed_stage"] == "ingest"
    assert (tmp_path / "reports" / "quality_report.json").exists()


def test_retry_rejects_successful_unknown_and_missing_run_id(tmp_path: Path) -> None:
    runner = CliRunner()
    raw = _prepare_raw(tmp_path)
    kwargs = _pipeline_kwargs(raw, tmp_path)
    success = run_pipeline(**kwargs)
    assert success.status == "success"
    rows_before = _fetch_runs(kwargs["db_path"])
    path_args = _cli_path_args(raw, tmp_path)

    all_success = runner.invoke(
        app, ["retry", "--run-id", success.run_id, *path_args]
    )
    assert all_success.exit_code == 1, all_success.output
    assert "Retry failed" in all_success.output
    assert "no failed pipeline stage" in all_success.output
    assert _fetch_runs(kwargs["db_path"]) == rows_before

    unknown = runner.invoke(
        app, ["retry", "--run-id", "does-not-exist", *path_args]
    )
    assert unknown.exit_code == 1, unknown.output
    assert "Retry failed" in unknown.output
    assert "was not found" in unknown.output
    assert _fetch_runs(kwargs["db_path"]) == rows_before

    missing_id = runner.invoke(app, ["retry", "--db", str(kwargs["db_path"])])
    assert missing_id.exit_code == 1, missing_id.output
    assert "--run-id is required" in missing_id.output
    assert _fetch_runs(kwargs["db_path"]) == rows_before

    with pytest.raises(RunRetryError, match="no failed pipeline stage"):
        run_retry(success.run_id, **kwargs)
    with pytest.raises(RunRetryError, match="was not found"):
        run_retry("does-not-exist", **kwargs)
    with pytest.raises(RunHistoryError):
        read_run_stage_records(kwargs["db_path"], "   ")

    fresh = tmp_path / "fresh"
    fresh_db = fresh / "warehouse.duckdb"
    with pytest.raises(RunRetryError, match="not found"):
        run_retry(
            "anything",
            raw_dir=raw,
            store_dir=fresh / "warehouse",
            db_path=fresh_db,
            contracts_dir=CONTRACTS_DIR,
            gold_sql_dir=GOLD_SQL_DIR,
            reports_dir=fresh / "reports",
        )
    assert not fresh_db.exists()


def test_retry_from_stage_earlier_equal_later_and_invalid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = CliRunner()
    raw = _prepare_raw(tmp_path)
    kwargs = _pipeline_kwargs(raw, tmp_path)
    bad_contracts = _make_bad_contracts(tmp_path)
    bad_run = run_pipeline(**{**kwargs, "contracts_dir": bad_contracts})
    assert bad_run.status == "failed"
    assert bad_run.failed_stage == "quality"
    assert [stage.stage for stage in bad_run.stages] == list(PIPELINE_STAGES)

    from_gold = run_retry(
        bad_run.run_id, **{**kwargs, "from_stage": "gold"}
    )
    assert from_gold.status == "success", from_gold.error
    assert from_gold.from_stage == "gold"
    assert from_gold.source_failed_stage == "quality"
    assert from_gold.skipped_stages == ["ingest", "transform"]
    assert [stage.stage for stage in from_gold.stages] == ["gold", "quality"]
    assert [
        (row["stage"], row["status"])
        for row in _rows_for_run(kwargs["db_path"], from_gold.run_id)
    ] == [("gold", "success"), ("quality", "success")]
    for row in _rows_for_run(kwargs["db_path"], from_gold.run_id):
        assert row["summary"]["retry_from_stage"] == "gold"
        assert row["summary"]["retry_source_failed_stage"] == "quality"

    from_quality = run_retry(
        bad_run.run_id, **{**kwargs, "from_stage": "quality"}
    )
    assert from_quality.status == "success", from_quality.error
    assert from_quality.skipped_stages == ["ingest", "transform", "gold"]
    assert [stage.stage for stage in from_quality.stages] == ["quality"]
    assert [
        (row["stage"], row["status"])
        for row in _rows_for_run(kwargs["db_path"], from_quality.run_id)
    ] == [("quality", "success")]

    with monkeypatch.context() as patch:
        patch.setattr("datapulse.runs.transform_warehouse", _boom)
        failed_transform = run_pipeline(**kwargs)
    assert failed_transform.failed_stage == "transform"
    rows_before = _fetch_runs(kwargs["db_path"])
    path_args = _cli_path_args(raw, tmp_path)

    with pytest.raises(RunRetryError, match="later than the failed stage"):
        run_retry(failed_transform.run_id, **{**kwargs, "from_stage": "gold"})
    with pytest.raises(RunRetryError, match="invalid --from-stage"):
        run_retry(failed_transform.run_id, **{**kwargs, "from_stage": "bogus"})

    later_cli = runner.invoke(
        app,
        [
            "retry",
            "--run-id",
            failed_transform.run_id,
            "--from-stage",
            "gold",
            *path_args,
        ],
    )
    assert later_cli.exit_code == 1, later_cli.output
    assert "later than the failed stage" in later_cli.output
    invalid_cli = runner.invoke(
        app,
        [
            "retry",
            "--run-id",
            failed_transform.run_id,
            "--from-stage",
            "bogus",
            *path_args,
        ],
    )
    assert invalid_cli.exit_code == 1, invalid_cli.output
    assert "invalid --from-stage" in invalid_cli.output
    assert _fetch_runs(kwargs["db_path"]) == rows_before


def test_retry_fails_again_at_gold_and_stops_with_exit_1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = CliRunner()
    raw = _prepare_raw(tmp_path)
    kwargs = _pipeline_kwargs(raw, tmp_path)
    with monkeypatch.context() as patch:
        patch.setattr("datapulse.runs.transform_warehouse", _boom)
        old = run_pipeline(**kwargs)
    assert old.failed_stage == "transform"

    missing_sql = tmp_path / "missing_gold_sql"
    result = runner.invoke(
        app,
        [
            "retry",
            "--run-id",
            old.run_id,
            *_cli_path_args(raw, tmp_path, gold_sql=missing_sql),
        ],
    )
    assert result.exit_code == 1, result.output
    assert "Pipeline FAILED" in result.output
    assert "transform: success" in result.output
    assert "gold: failed" in result.output
    assert "quality: success" not in result.output
    assert "quality status:" not in result.output

    rows = _fetch_runs(kwargs["db_path"])
    old_rows = [row for row in rows if row["run_id"] == old.run_id]
    assert [(row["stage"], row["status"]) for row in old_rows] == [
        ("ingest", "success"),
        ("transform", "failed"),
    ]
    new_run_ids = {row["run_id"] for row in rows} - {old.run_id}
    assert len(new_run_ids) == 1
    new_rows = _rows_for_run(kwargs["db_path"], next(iter(new_run_ids)))
    assert [(row["stage"], row["status"]) for row in new_rows] == [
        ("transform", "success"),
        ("gold", "failed"),
    ]
    assert new_rows[0]["summary"]["retry_of"] == old.run_id
    assert new_rows[0]["summary"]["retry_from_stage"] == "transform"
    assert new_rows[0]["summary"]["retry_source_failed_stage"] == "transform"
    # A stage that raises keeps the existing semantics: summary_json stays NULL.
    assert new_rows[1]["summary"] is None
    assert "missing Gold SQL model" in new_rows[-1]["error"]
    new_run_id = next(iter(new_run_ids))
    assert _fetch_retry_origins(kwargs["db_path"]) == {
        new_run_id: (old.run_id, "transform", "transform")
    }
    retry_history = read_pipeline_runs(kwargs["db_path"], run_id=new_run_id)
    assert retry_history.runs[0].retry_of == old.run_id
    assert retry_history.runs[0].retry_from_stage == "transform"
    assert retry_history.runs[0].retry_source_failed_stage == "transform"
    assert retry_history.runs[0].status == "failed"
    assert not (tmp_path / "reports" / "quality_report.json").exists()


def test_retry_quality_gate_failure_records_failed_quality_and_exit_1(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = CliRunner()
    raw = _prepare_raw(tmp_path)
    kwargs = _pipeline_kwargs(raw, tmp_path)
    with monkeypatch.context() as patch:
        patch.setattr("datapulse.runs.transform_warehouse", _boom)
        old = run_pipeline(**kwargs)
    assert old.failed_stage == "transform"
    bad_contracts = _make_bad_contracts(tmp_path)

    result = runner.invoke(
        app,
        [
            "retry",
            "--run-id",
            old.run_id,
            *_cli_path_args(raw, tmp_path, contracts=bad_contracts),
        ],
    )
    assert result.exit_code == 1, result.output
    assert "Pipeline FAILED" in result.output
    assert "transform: success" in result.output
    assert "gold: success" in result.output
    assert "quality: failed" in result.output
    assert "quality status: FAIL" in result.output
    report_path = tmp_path / "reports" / "quality_report.json"
    assert report_path.exists()
    report_payload = json.loads(report_path.read_text(encoding="utf-8"))
    assert report_payload["status"] == "fail"

    rows = _fetch_runs(kwargs["db_path"])
    new_run_ids = {row["run_id"] for row in rows} - {old.run_id}
    assert len(new_run_ids) == 1
    new_rows = _rows_for_run(kwargs["db_path"], next(iter(new_run_ids)))
    assert [(row["stage"], row["status"]) for row in new_rows] == [
        ("transform", "success"),
        ("gold", "success"),
        ("quality", "failed"),
    ]
    quality_row = new_rows[-1]
    assert quality_row["summary"]["status"] == "fail"
    assert quality_row["summary"]["failed_errors"] >= 1
    assert quality_row["summary"]["retry_of"] == old.run_id
    assert quality_row["summary"]["retry_from_stage"] == "transform"
    assert "daily_rows_present" in quality_row["error"]


def test_dagster_job_success_runs_four_observable_ops_with_shared_run_id(
    tmp_path: Path,
) -> None:
    pytest.importorskip("dagster")
    from datapulse.orchestration.dagster_job import datapulse_job

    raw = _prepare_raw(tmp_path)
    result = datapulse_job.execute_in_process(
        run_config=_dagster_run_config(raw, tmp_path), raise_on_error=False
    )
    assert result.success, result.get_run_failure_event()
    assert result.get_failed_step_keys() == set()
    assert {
        event.step_key for event in result.get_step_success_events()
    } == set(PIPELINE_STAGES)

    for stage in PIPELINE_STAGES:
        assert result.output_for_node(stage) == result.run_id

    metadata_by_step: dict[str, dict[str, Any]] = {}
    for event in result.all_events:
        if event.event_type_value == "STEP_OUTPUT":
            metadata_by_step[event.step_key] = event.event_specific_data.metadata
    assert set(metadata_by_step) == set(PIPELINE_STAGES)
    for stage in PIPELINE_STAGES:
        metadata = metadata_by_step[stage]
        assert metadata["run_id"].text == result.run_id
        assert metadata["stage"].text == stage
        assert metadata["status"].text == "success"
        assert "summary" in metadata

    rows = _rows_for_run(tmp_path / "warehouse.duckdb", result.run_id)
    assert [(row["stage"], row["status"]) for row in rows] == [
        (stage, "success") for stage in PIPELINE_STAGES
    ]
    for row in rows:
        assert row["summary"] is not None
        assert row["summary"].get("retry_of") is None
    report = json.loads(
        (tmp_path / "reports" / "quality_report.json").read_text(encoding="utf-8")
    )
    assert report["status"] == "pass"


def test_dagster_job_stops_at_failed_gold_without_quality(tmp_path: Path) -> None:
    pytest.importorskip("dagster")
    from datapulse.orchestration.dagster_job import datapulse_job

    raw = _prepare_raw(tmp_path)
    missing_sql = tmp_path / "missing_sql"
    result = datapulse_job.execute_in_process(
        run_config=_dagster_run_config(raw, tmp_path, gold_sql=missing_sql),
        raise_on_error=False,
    )
    assert result.success is False
    assert result.get_failed_step_keys() == {"gold"}
    failure_text = result.get_run_failure_event().event_specific_data.error.message
    assert "gold" in failure_text

    rows = _rows_for_run(tmp_path / "warehouse.duckdb", result.run_id)
    assert [(row["stage"], row["status"]) for row in rows] == [
        ("ingest", "success"),
        ("transform", "success"),
        ("gold", "failed"),
    ]
    assert "missing Gold SQL model" in rows[-1]["error"]
    assert not (tmp_path / "reports" / "quality_report.json").exists()


def test_dagster_job_quality_gate_failure_is_an_op_failure(tmp_path: Path) -> None:
    pytest.importorskip("dagster")
    from datapulse.orchestration.dagster_job import datapulse_job

    raw = _prepare_raw(tmp_path)
    bad_contracts = _make_bad_contracts(tmp_path)
    result = datapulse_job.execute_in_process(
        run_config=_dagster_run_config(raw, tmp_path, contracts=bad_contracts),
        raise_on_error=False,
    )
    assert result.success is False
    assert result.get_failed_step_keys() == {"quality"}
    failure_text = result.get_run_failure_event().event_specific_data.error.message
    assert "quality" in failure_text

    rows = _rows_for_run(tmp_path / "warehouse.duckdb", result.run_id)
    assert [(row["stage"], row["status"]) for row in rows] == [
        ("ingest", "success"),
        ("transform", "success"),
        ("gold", "success"),
        ("quality", "failed"),
    ]
    quality_row = rows[-1]
    assert quality_row["summary"]["status"] == "fail"
    assert quality_row["summary"]["failed_errors"] >= 1
    assert "daily_rows_present" in quality_row["error"]
    report = json.loads(
        (tmp_path / "reports" / "quality_report.json").read_text(encoding="utf-8")
    )
    assert report["status"] == "fail"


def test_dagster_cli_success_and_failure_exit_codes(tmp_path: Path) -> None:
    pytest.importorskip("dagster")
    runner = CliRunner()
    raw = _prepare_raw(tmp_path)
    path_args = _cli_path_args(raw, tmp_path)

    success = runner.invoke(app, ["dagster", *path_args])
    assert success.exit_code == 0, success.output
    assert "Dagster pipeline SUCCESS" in success.output
    assert "quality status: PASS" in success.output
    rows = _fetch_runs(tmp_path / "warehouse.duckdb")
    assert len(rows) == 4
    first_run_id = rows[0]["run_id"]
    assert [(row["stage"], row["status"]) for row in rows] == [
        (stage, "success") for stage in PIPELINE_STAGES
    ]

    failed = runner.invoke(
        app,
        [
            "dagster",
            *_cli_path_args(raw, tmp_path, gold_sql=tmp_path / "missing_sql"),
        ],
    )
    assert failed.exit_code == 1, failed.output
    assert "Dagster pipeline FAILED" in failed.output
    assert "ingest: success" in failed.output
    assert "transform: success" in failed.output
    assert "gold: failed" in failed.output
    assert "quality: success" not in failed.output
    all_rows = _fetch_runs(tmp_path / "warehouse.duckdb")
    assert len(all_rows) == 7
    new_rows = [row for row in all_rows if row["run_id"] != first_run_id]
    assert {(row["stage"], row["status"]) for row in new_rows} == {
        ("ingest", "success"),
        ("transform", "success"),
        ("gold", "failed"),
    }
