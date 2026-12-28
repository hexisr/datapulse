"""Pipeline orchestration and operational run metadata in DuckDB (ops.pipeline_runs)."""

from __future__ import annotations

import json
import time
import uuid
from collections.abc import Callable, Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Literal

import duckdb
from pydantic import BaseModel, Field

from datapulse.config import (
    DEFAULT_CONTRACTS_DIR,
    DEFAULT_DB_PATH,
    DEFAULT_GOLD_SQL_DIR,
    DEFAULT_RAW_DIR,
    DEFAULT_REPORTS_DIR,
    DEFAULT_STORE_DIR,
)
from datapulse.db import connect
from datapulse.gold import build_gold
from datapulse.ingest import IngestMode, ingest_landing, resolve_ingest_options
from datapulse.quality import QualityReport, run_quality
from datapulse.transform import transform_warehouse

StageName = Literal["ingest", "transform", "gold", "quality"]
RunStatus = Literal["success", "failed"]

PIPELINE_STAGES: tuple[StageName, ...] = ("ingest", "transform", "gold", "quality")

_PIPELINE_RUNS_DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id VARCHAR NOT NULL,
    stage VARCHAR NOT NULL,
    status VARCHAR NOT NULL CHECK (status IN ('success', 'failed')),
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ NOT NULL,
    duration_ms BIGINT NOT NULL,
    summary_json VARCHAR,
    error VARCHAR,
    PRIMARY KEY (run_id, stage)
);
"""


class StageRunResult(BaseModel):
    """Structured outcome for one executed pipeline stage."""

    run_id: str
    stage: StageName
    status: RunStatus
    started_at: datetime
    finished_at: datetime
    duration_ms: int
    summary: dict[str, Any] | None = None
    summary_json: str | None = None
    error: str | None = None
    report: QualityReport | None = None


class PipelineRunResult(BaseModel):
    """Structured outcome for an end-to-end ``datapulse run`` execution."""

    run_id: str
    mode: IngestMode = "full"
    start_date: date | None = None
    end_date: date | None = None
    status: RunStatus
    started_at: datetime
    finished_at: datetime
    duration_ms: int
    stages: list[StageRunResult] = Field(default_factory=list)
    failed_stage: StageName | None = None
    error: str | None = None
    quality_status: Literal["pass", "fail"] | None = None
    quality_report: QualityReport | None = None


def generate_run_id() -> str:
    """Return a time-ordered, collision-free UTC run identifier."""
    timestamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")
    return f"{timestamp}-{uuid.uuid4().hex[:12]}"


def ensure_pipeline_runs_table(conn: duckdb.DuckDBPyConnection) -> None:
    """Create ``ops.pipeline_runs`` in the warehouse database if missing."""
    conn.execute(_PIPELINE_RUNS_DDL)


def record_stage_run(db_path: Path, result: StageRunResult) -> None:
    """Persist one stage execution record to ``ops.pipeline_runs``."""
    conn = connect(db_path)
    try:
        ensure_pipeline_runs_table(conn)
        conn.execute(
            """
            INSERT INTO ops.pipeline_runs (
                run_id,
                stage,
                status,
                started_at,
                finished_at,
                duration_ms,
                summary_json,
                error
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                result.run_id,
                result.stage,
                result.status,
                result.started_at.astimezone(UTC),
                result.finished_at.astimezone(UTC),
                result.duration_ms,
                result.summary_json,
                result.error,
            ],
        )
    finally:
        conn.close()


def summarize_quality_report(
    report: QualityReport, reports_dir: Path
) -> dict[str, Any]:
    """Build a compact JSON-serializable summary for a quality evaluation run."""
    checks = [check for dataset in report.datasets for check in dataset.checks]
    failed_datasets = [
        {"dataset": dataset.dataset, "error": dataset.error}
        for dataset in report.datasets
        if dataset.status == "fail"
    ]
    failed_checks = [
        {
            "dataset": dataset.dataset,
            "check": check.name,
            "severity": check.severity,
            "failed_rows": check.failed_rows,
            "error": check.error,
        }
        for dataset in report.datasets
        for check in dataset.checks
        if check.status == "fail"
    ]
    return {
        "status": report.status,
        "generated_at": report.generated_at,
        "datasets": len(report.datasets),
        "checks": len(checks),
        "checks_passed": sum(1 for check in checks if check.status == "pass"),
        "checks_failed": sum(1 for check in checks if check.status == "fail"),
        "failed_errors": sum(
            1
            for check in checks
            if check.status == "fail" and check.severity == "error"
        ),
        "failed_warnings": sum(
            1
            for check in checks
            if check.status == "fail" and check.severity == "warn"
        ),
        "failed_datasets": failed_datasets,
        "failed_checks": failed_checks,
        "report_path": str(Path(reports_dir) / "quality_report.json"),
    }


def _quality_failure_message(report: QualityReport) -> str:
    failures: list[str] = []
    for dataset in report.datasets:
        if dataset.error:
            failures.append(f"{dataset.dataset} ({dataset.error})")
        for check in dataset.checks:
            if check.status == "fail" and check.severity == "error":
                detail = check.error or (
                    f"{check.failed_rows} failed rows"
                    if check.failed_rows is not None
                    else check.message or "failed"
                )
                failures.append(f"{dataset.dataset}.{check.name}: {detail}")
    if not failures:
        return "Quality gate failed"
    preview = "; ".join(failures[:5])
    if len(failures) > 5:
        preview += f" (+{len(failures) - 5} more)"
    return f"Quality gate failed: {preview}"


def _format_exception(exc: Exception) -> str:
    message = str(exc).strip()
    return f"{type(exc).__name__}: {message}" if message else type(exc).__name__


def _execute_stage(
    stage: StageName,
    db_path: Path,
    action: Callable[[], tuple[dict[str, Any], QualityReport | None, str | None]],
    *,
    run_id: str | None = None,
    summary_metadata: dict[str, Any] | None = None,
) -> StageRunResult:
    resolved_run_id = run_id or generate_run_id()
    started_at = datetime.now(UTC)
    t0 = time.perf_counter_ns()
    status: RunStatus = "success"
    summary: dict[str, Any] | None = None
    summary_json: str | None = None
    error: str | None = None
    report: QualityReport | None = None

    try:
        summary, report, error = action()
        if summary is not None and summary_metadata:
            summary = {**summary_metadata, **summary}
        if error is not None:
            status = "failed"
        summary_json = json.dumps(
            summary, ensure_ascii=False, sort_keys=True, default=str
        )
    except Exception as exc:
        status = "failed"
        error = _format_exception(exc)

    finished_at = datetime.now(UTC)
    duration_ms = max(0, (time.perf_counter_ns() - t0) // 1_000_000)
    result = StageRunResult(
        run_id=resolved_run_id,
        stage=stage,
        status=status,
        started_at=started_at,
        finished_at=finished_at,
        duration_ms=duration_ms,
        summary=summary,
        summary_json=summary_json,
        error=error,
        report=report,
    )
    record_stage_run(db_path, result)
    return result


def execute_stage_sequence(
    stage_runners: Sequence[tuple[StageName, Callable[[], StageRunResult]]],
) -> tuple[list[StageRunResult], StageName | None, str | None]:
    """Execute stage runners in order, stopping at the first non-success result.

    Returns ``(executed_stages, failed_stage, error)``. Shared by
    :func:`run_pipeline` and retries so both follow identical fail-fast rules.
    """
    stages: list[StageRunResult] = []
    failed_stage: StageName | None = None
    error: str | None = None
    for stage_name, runner in stage_runners:
        stage_result = runner()
        stages.append(stage_result)
        if stage_result.status != "success":
            failed_stage = stage_name
            error = stage_result.error
            break
    return stages, failed_stage, error


def run_ingest_stage(
    raw_dir: Path = DEFAULT_RAW_DIR,
    store_dir: Path = DEFAULT_STORE_DIR,
    db_path: Path = DEFAULT_DB_PATH,
    *,
    incremental: bool = False,
    start_date: date | str | None = None,
    end_date: date | str | None = None,
    run_id: str | None = None,
    summary_metadata: dict[str, Any] | None = None,
) -> StageRunResult:
    """Execute the ingest stage and record metadata in ``ops.pipeline_runs``."""
    _, parsed_start, parsed_end = resolve_ingest_options(
        incremental=incremental,
        start_date=start_date,
        end_date=end_date,
    )
    return _execute_stage(
        "ingest",
        db_path,
        lambda: (
            ingest_landing(
                raw_dir,
                store_dir,
                db_path,
                incremental=incremental,
                start_date=parsed_start,
                end_date=parsed_end,
            ),
            None,
            None,
        ),
        run_id=run_id,
        summary_metadata=summary_metadata,
    )


def run_transform_stage(
    store_dir: Path = DEFAULT_STORE_DIR,
    db_path: Path = DEFAULT_DB_PATH,
    contracts_dir: Path = DEFAULT_CONTRACTS_DIR,
    *,
    incremental: bool = False,
    run_id: str | None = None,
    summary_metadata: dict[str, Any] | None = None,
) -> StageRunResult:
    """Execute the transform stage and record metadata in ``ops.pipeline_runs``."""
    return _execute_stage(
        "transform",
        db_path,
        lambda: (
            transform_warehouse(
                store_dir, db_path, contracts_dir, incremental=incremental
            ),
            None,
            None,
        ),
        run_id=run_id,
        summary_metadata=summary_metadata,
    )


def run_gold_stage(
    store_dir: Path = DEFAULT_STORE_DIR,
    db_path: Path = DEFAULT_DB_PATH,
    sql_dir: Path = DEFAULT_GOLD_SQL_DIR,
    *,
    incremental: bool = False,
    run_id: str | None = None,
    summary_metadata: dict[str, Any] | None = None,
) -> StageRunResult:
    """Execute the gold stage and record metadata in ``ops.pipeline_runs``."""
    return _execute_stage(
        "gold",
        db_path,
        lambda: (
            build_gold(store_dir, db_path, sql_dir, incremental=incremental),
            None,
            None,
        ),
        run_id=run_id,
        summary_metadata=summary_metadata,
    )


def run_quality_stage(
    db_path: Path = DEFAULT_DB_PATH,
    contracts_dir: Path = DEFAULT_CONTRACTS_DIR,
    reports_dir: Path = DEFAULT_REPORTS_DIR,
    sample_limit: int = 5,
    *,
    run_id: str | None = None,
    summary_metadata: dict[str, Any] | None = None,
) -> StageRunResult:
    """Execute the quality gate and record metadata in ``ops.pipeline_runs``."""

    def _action() -> tuple[dict[str, Any], QualityReport | None, str | None]:
        conn = connect(db_path)
        try:
            report = run_quality(
                conn, contracts_dir, reports_dir, sample_limit=sample_limit
            )
        finally:
            conn.close()
        summary = summarize_quality_report(report, reports_dir)
        error = _quality_failure_message(report) if report.status != "pass" else None
        return summary, report, error

    return _execute_stage(
        "quality",
        db_path,
        _action,
        run_id=run_id,
        summary_metadata=summary_metadata,
    )


def run_pipeline(
    raw_dir: Path = DEFAULT_RAW_DIR,
    store_dir: Path = DEFAULT_STORE_DIR,
    db_path: Path = DEFAULT_DB_PATH,
    contracts_dir: Path = DEFAULT_CONTRACTS_DIR,
    gold_sql_dir: Path = DEFAULT_GOLD_SQL_DIR,
    reports_dir: Path = DEFAULT_REPORTS_DIR,
    sample_limit: int = 5,
    run_id: str | None = None,
    *,
    incremental: bool = False,
    start_date: date | str | None = None,
    end_date: date | str | None = None,
) -> PipelineRunResult:
    """Run ``ingest -> transform -> gold -> quality`` with one shared ``run_id``.

    Stops immediately on the first stage exception or blocking quality failure.
    Every executed stage (whether success or failed) is persisted to
    ``ops.pipeline_runs``.
    """
    mode, parsed_start, parsed_end = resolve_ingest_options(
        incremental=incremental,
        start_date=start_date,
        end_date=end_date,
    )
    resolved_run_id = run_id or generate_run_id()
    started_at = datetime.now(UTC)
    t0 = time.perf_counter_ns()
    stage_runners: tuple[tuple[StageName, Callable[[], StageRunResult]], ...] = (
        (
            "ingest",
            lambda: run_ingest_stage(
                raw_dir,
                store_dir,
                db_path,
                incremental=incremental,
                start_date=parsed_start,
                end_date=parsed_end,
                run_id=resolved_run_id,
            ),
        ),
        (
            "transform",
            lambda: run_transform_stage(
                store_dir,
                db_path,
                contracts_dir,
                incremental=(mode != "full"),
                run_id=resolved_run_id,
            ),
        ),
        (
            "gold",
            lambda: run_gold_stage(
                store_dir,
                db_path,
                gold_sql_dir,
                incremental=(mode != "full"),
                run_id=resolved_run_id,
            ),
        ),
        (
            "quality",
            lambda: run_quality_stage(
                db_path,
                contracts_dir,
                reports_dir,
                sample_limit=sample_limit,
                run_id=resolved_run_id,
            ),
        ),
    )

    stages, failed_stage, error = execute_stage_sequence(stage_runners)

    finished_at = datetime.now(UTC)
    duration_ms = max(0, (time.perf_counter_ns() - t0) // 1_000_000)
    quality_report = next(
        (stage.report for stage in stages if stage.stage == "quality"),
        None,
    )
    quality_status = quality_report.status if quality_report is not None else None
    overall_status: RunStatus = "success" if failed_stage is None else "failed"

    return PipelineRunResult(
        run_id=resolved_run_id,
        mode=mode,
        start_date=parsed_start,
        end_date=parsed_end,
        status=overall_status,
        started_at=started_at,
        finished_at=finished_at,
        duration_ms=duration_ms,
        stages=stages,
        failed_stage=failed_stage,
        error=error,
        quality_status=quality_status,
        quality_report=quality_report,
    )


_RETRY_EXPORTS = {"PipelineRetryResult", "RunRetryError", "run_retry"}


def __getattr__(name: str) -> Any:
    """Lazily re-export retry helpers without creating an import cycle."""
    if name in _RETRY_EXPORTS:
        from datapulse import retry as retry_module

        return getattr(retry_module, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
