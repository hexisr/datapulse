from __future__ import annotations

import json
import shutil
from datetime import UTC, date
from pathlib import Path

import duckdb
import pytest
import yaml
from typer.testing import CliRunner

from datapulse.cli import app
from datapulse.db import connect
from datapulse.generate import GeneratorConfig, generate_dataset
from datapulse.runs import PIPELINE_STAGES, run_pipeline

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACTS_DIR = REPO_ROOT / "contracts"
GOLD_SQL_DIR = REPO_ROOT / "sql" / "gold"


def _prepare_raw(tmp_path: Path, *, seed: int = 41) -> Path:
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


def _fetch_runs(db_path: Path) -> list[tuple[object, ...]]:
    conn = connect(db_path)
    try:
        return conn.execute(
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
            ORDER BY started_at, stage
            """
        ).fetchall()
    finally:
        conn.close()


def test_pipeline_run_success_records_metadata_and_reports(tmp_path: Path) -> None:
    raw = _prepare_raw(tmp_path)
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    reports = tmp_path / "reports"

    runner = CliRunner()
    cli_result = runner.invoke(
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
            "--sample-limit",
            "3",
        ],
    )
    assert cli_result.exit_code == 0, cli_result.output
    assert "Pipeline SUCCESS" in cli_result.output
    assert "run_id=" in cli_result.output
    assert "quality status: PASS" in cli_result.output
    for stage in PIPELINE_STAGES:
        assert f"{stage}: success" in cli_result.output

    assert (reports / "quality_report.json").exists()
    assert (reports / "quality_report.md").exists()

    rows = _fetch_runs(db_path)
    assert len(rows) == 4
    run_ids = {row[0] for row in rows}
    assert len(run_ids) == 1
    run_id = next(iter(run_ids))
    assert str(run_id) in cli_result.output

    by_stage = {row[1]: row for row in rows}
    assert set(by_stage) == set(PIPELINE_STAGES)
    for stage in PIPELINE_STAGES:
        _, _, status, started_at, finished_at, duration_ms, summary_json, error = (
            by_stage[stage]
        )
        assert status == "success"
        assert started_at.tzinfo is not None
        assert finished_at.tzinfo is not None
        assert started_at.astimezone(UTC) <= finished_at.astimezone(UTC)
        assert duration_ms >= 0
        assert error is None
        assert summary_json is not None
        parsed = json.loads(str(summary_json))
        assert isinstance(parsed, dict)

    assert json.loads(str(by_stage["ingest"][6]))["event_raw_rows"] > 0
    assert json.loads(str(by_stage["transform"][6]))["events"] > 0
    assert json.loads(str(by_stage["gold"][6]))["paid_orders"] > 0
    quality_summary = json.loads(str(by_stage["quality"][6]))
    assert quality_summary["status"] == "pass"
    assert quality_summary["datasets"] == 8
    assert quality_summary["checks"] == 107
    assert quality_summary["failed_errors"] == 0

    conn = connect(db_path)
    try:
        columns = conn.execute("DESCRIBE ops.pipeline_runs").fetchall()
        assert [(col[0], col[1]) for col in columns] == [
            ("run_id", "VARCHAR"),
            ("stage", "VARCHAR"),
            ("status", "VARCHAR"),
            ("started_at", "TIMESTAMP WITH TIME ZONE"),
            ("finished_at", "TIMESTAMP WITH TIME ZONE"),
            ("duration_ms", "BIGINT"),
            ("summary_json", "VARCHAR"),
            ("error", "VARCHAR"),
        ]
        constraints = conn.execute(
            """
            SELECT constraint_type, constraint_column_names
            FROM duckdb_constraints()
            WHERE schema_name = 'ops' AND table_name = 'pipeline_runs'
            """
        ).fetchall()
        assert ("PRIMARY KEY", ["run_id", "stage"]) in constraints
    finally:
        conn.close()


def test_run_pipeline_stops_and_records_failure_on_stage_exception(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = _prepare_raw(tmp_path)
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    reports = tmp_path / "reports"

    quality_called = False

    def _boom(*args: object, **kwargs: object) -> dict[str, object]:
        raise RuntimeError("gold crashed")

    def _unexpected_quality(*args: object, **kwargs: object) -> object:
        nonlocal quality_called
        quality_called = True
        raise AssertionError("quality stage must not run after gold failure")

    monkeypatch.setattr("datapulse.runs.build_gold", _boom)
    monkeypatch.setattr("datapulse.runs.run_quality", _unexpected_quality)

    result = run_pipeline(
        raw_dir=raw,
        store_dir=store,
        db_path=db_path,
        contracts_dir=CONTRACTS_DIR,
        gold_sql_dir=GOLD_SQL_DIR,
        reports_dir=reports,
    )

    assert result.status == "failed"
    assert result.failed_stage == "gold"
    assert result.quality_status is None
    assert result.error is not None
    assert "RuntimeError: gold crashed" in result.error
    assert [stage.stage for stage in result.stages] == ["ingest", "transform", "gold"]
    assert [stage.status for stage in result.stages] == ["success", "success", "failed"]
    assert not quality_called
    assert not (reports / "quality_report.json").exists()

    rows = _fetch_runs(db_path)
    assert len(rows) == 3
    by_stage = {row[1]: row for row in rows}
    assert set(by_stage) == {"ingest", "transform", "gold"}
    assert all(row[0] == result.run_id for row in rows)
    assert by_stage["ingest"][2] == "success"
    assert by_stage["transform"][2] == "success"
    assert by_stage["gold"][2] == "failed"
    assert by_stage["gold"][6] is None
    assert "gold crashed" in str(by_stage["gold"][7])


def test_run_cli_stops_on_ingest_failure_and_records_metadata(tmp_path: Path) -> None:
    db_path = tmp_path / "warehouse.duckdb"
    runner = CliRunner()
    cli_result = runner.invoke(
        app,
        [
            "run",
            "--raw",
            str(tmp_path / "missing_raw"),
            "--store",
            str(tmp_path / "warehouse"),
            "--db",
            str(db_path),
            "--contracts",
            str(CONTRACTS_DIR),
            "--gold-sql",
            str(GOLD_SQL_DIR),
            "--reports-dir",
            str(tmp_path / "reports"),
        ],
    )
    assert cli_result.exit_code == 1
    assert "Pipeline FAILED" in cli_result.output
    assert "ingest: failed" in cli_result.output

    rows = _fetch_runs(db_path)
    assert len(rows) == 1
    assert rows[0][1] == "ingest"
    assert rows[0][2] == "failed"
    assert rows[0][6] is None
    assert "FileNotFoundError" in str(rows[0][7])


def test_run_pipeline_fails_when_quality_gate_fails(tmp_path: Path) -> None:
    raw = _prepare_raw(tmp_path)
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    reports = tmp_path / "reports"
    contracts = tmp_path / "contracts"
    shutil.copytree(CONTRACTS_DIR, contracts)

    daily_contract_path = contracts / "gold_daily_metrics.yaml"
    daily_contract = yaml.safe_load(daily_contract_path.read_text(encoding="utf-8"))
    for check in daily_contract["checks"]:
        if check["name"] == "daily_rows_present":
            check["min"] = 999999
    daily_contract_path.write_text(
        yaml.safe_dump(daily_contract, sort_keys=False), encoding="utf-8"
    )

    runner = CliRunner()
    cli_result = runner.invoke(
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
            str(contracts),
            "--gold-sql",
            str(GOLD_SQL_DIR),
            "--reports-dir",
            str(reports),
        ],
    )
    assert cli_result.exit_code == 1, cli_result.output
    assert "Pipeline FAILED" in cli_result.output
    assert "quality status: FAIL" in cli_result.output
    assert (reports / "quality_report.json").exists()

    report_payload = json.loads(
        (reports / "quality_report.json").read_text(encoding="utf-8")
    )
    assert report_payload["status"] == "fail"

    rows = _fetch_runs(db_path)
    assert len(rows) == 4
    by_stage = {row[1]: row for row in rows}
    assert len({row[0] for row in rows}) == 1
    assert by_stage["ingest"][2] == "success"
    assert by_stage["transform"][2] == "success"
    assert by_stage["gold"][2] == "success"
    assert by_stage["quality"][2] == "failed"

    quality_summary = json.loads(str(by_stage["quality"][6]))
    assert quality_summary["status"] == "fail"
    assert quality_summary["failed_errors"] == 1
    assert "daily_rows_present" in str(by_stage["quality"][7])


def test_single_stage_cli_records_metadata_while_non_pipeline_commands_do_not(
    tmp_path: Path,
) -> None:
    runner = CliRunner()
    raw = tmp_path / "raw"
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    reports = tmp_path / "reports"

    version_res = runner.invoke(app, ["version"])
    assert version_res.exit_code == 0

    gen_res = runner.invoke(
        app,
        [
            "generate",
            "--out",
            str(raw),
            "--days",
            "2",
            "--sessions-per-day",
            "120",
            "--users",
            "80",
            "--products",
            "20",
            "--seed",
            "5",
            "--end-date",
            "2026-12-20",
        ],
    )
    assert gen_res.exit_code == 0, gen_res.output
    assert not db_path.exists()

    dash_res = runner.invoke(app, ["dashboard", "--db", str(db_path)])
    assert dash_res.exit_code == 1
    assert not db_path.exists()

    ingest_res = runner.invoke(
        app, ["ingest", "--raw", str(raw), "--store", str(store), "--db", str(db_path)]
    )
    assert ingest_res.exit_code == 0, ingest_res.output
    assert "Bronze ready" in ingest_res.output

    transform_res = runner.invoke(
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
    assert transform_res.exit_code == 0, transform_res.output
    assert "Silver ready" in transform_res.output

    gold_res = runner.invoke(
        app,
        [
            "gold",
            "--store",
            str(store),
            "--db",
            str(db_path),
            "--sql",
            str(GOLD_SQL_DIR),
        ],
    )
    assert gold_res.exit_code == 0, gold_res.output
    assert "Gold ready" in gold_res.output

    quality_res = runner.invoke(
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
    assert quality_res.exit_code == 0, quality_res.output
    assert "Quality PASS" in quality_res.output

    bad_quality = runner.invoke(
        app,
        [
            "quality",
            "--db",
            str(db_path),
            "--contracts",
            str(tmp_path / "missing_contracts"),
            "--out",
            str(reports),
        ],
    )
    assert bad_quality.exit_code == 1

    rows = _fetch_runs(db_path)
    assert len(rows) == 5
    run_ids = [row[0] for row in rows]
    assert len(set(run_ids)) == 5
    assert [(row[1], row[2]) for row in rows] == [
        ("ingest", "success"),
        ("transform", "success"),
        ("gold", "success"),
        ("quality", "success"),
        ("quality", "failed"),
    ]
    assert rows[4][6] is None
    assert "ContractLoadError" in str(rows[4][7])


def test_repeated_runs_have_no_pk_conflicts_and_produce_stable_metrics(
    tmp_path: Path,
) -> None:
    raw = _prepare_raw(tmp_path)
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    reports = tmp_path / "reports"

    first = run_pipeline(
        raw_dir=raw,
        store_dir=store,
        db_path=db_path,
        contracts_dir=CONTRACTS_DIR,
        gold_sql_dir=GOLD_SQL_DIR,
        reports_dir=reports,
    )
    conn = connect(db_path)
    try:
        first_daily = conn.execute(
            "SELECT * FROM gold.daily_metrics ORDER BY date"
        ).fetchall()
    finally:
        conn.close()

    second = run_pipeline(
        raw_dir=raw,
        store_dir=store,
        db_path=db_path,
        contracts_dir=CONTRACTS_DIR,
        gold_sql_dir=GOLD_SQL_DIR,
        reports_dir=reports,
    )
    assert first.status == "success"
    assert second.status == "success"
    assert first.run_id != second.run_id

    conn = connect(db_path)
    try:
        second_daily = conn.execute(
            "SELECT * FROM gold.daily_metrics ORDER BY date"
        ).fetchall()
    finally:
        conn.close()

    assert second_daily == first_daily
    for stage_a, stage_b in zip(first.stages, second.stages, strict=True):
        if stage_a.stage in ("ingest", "transform", "gold"):
            assert stage_a.summary == stage_b.summary
        else:
            assert stage_a.summary is not None and stage_b.summary is not None
            assert stage_a.summary["status"] == stage_b.summary["status"]
            assert stage_a.summary["checks"] == stage_b.summary["checks"]
            assert stage_a.summary["checks_passed"] == stage_b.summary["checks_passed"]

    rows = _fetch_runs(db_path)
    assert len(rows) == 8
    assert {row[0] for row in rows} == {first.run_id, second.run_id}

    with pytest.raises(duckdb.ConstraintException):
        run_pipeline(
            raw_dir=raw,
            store_dir=store,
            db_path=db_path,
            contracts_dir=CONTRACTS_DIR,
            gold_sql_dir=GOLD_SQL_DIR,
            reports_dir=reports,
            run_id=first.run_id,
        )


def test_run_pipeline_passes_when_quality_has_only_warnings(tmp_path: Path) -> None:
    raw = _prepare_raw(tmp_path)
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    reports = tmp_path / "reports"
    contracts = tmp_path / "contracts"
    shutil.copytree(CONTRACTS_DIR, contracts)

    daily_contract_path = contracts / "gold_daily_metrics.yaml"
    daily_contract = yaml.safe_load(daily_contract_path.read_text(encoding="utf-8"))
    daily_contract["checks"].append(
        {
            "name": "daily_rows_target_warn",
            "type": "min_rows",
            "min": 999999,
            "severity": "warn",
        }
    )
    daily_contract_path.write_text(
        yaml.safe_dump(daily_contract, sort_keys=False), encoding="utf-8"
    )

    result = run_pipeline(
        raw_dir=raw,
        store_dir=store,
        db_path=db_path,
        contracts_dir=contracts,
        gold_sql_dir=GOLD_SQL_DIR,
        reports_dir=reports,
    )
    assert result.status == "success"
    assert result.quality_status == "pass"
    quality_stage = result.stages[-1]
    assert quality_stage.stage == "quality"
    assert quality_stage.status == "success"
    assert quality_stage.error is None
    assert quality_stage.summary is not None
    assert quality_stage.summary["failed_warnings"] == 1
    assert quality_stage.summary["failed_errors"] == 0

