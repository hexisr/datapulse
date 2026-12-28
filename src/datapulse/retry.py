"""Retry failed pipeline runs from the failed stage (or an earlier stage).

A retry is a new pipeline run with a new ``run_id``. It re-executes the failed
stage and all downstream stages up to ``quality``, using the same stage
functions and failure semantics as ``datapulse run``. Stages before the start
stage are skipped entirely and get no (fake) success records.

The retry origin is recorded additively inside each executed stage's
``summary_json`` (``retry_of``, ``retry_from_stage``,
``retry_source_failed_stage``) so the existing ``ops.pipeline_runs`` schema is
unchanged. Filesystem path arguments and the original ingest mode are NOT
persisted by ``ops.pipeline_runs`` and are never restored automatically: the
caller must pass the same paths (defaults apply) and, if a retry starts at
``ingest``, that stage runs in full mode.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import duckdb
from pydantic import Field

from datapulse.config import (
    DEFAULT_CONTRACTS_DIR,
    DEFAULT_DB_PATH,
    DEFAULT_GOLD_SQL_DIR,
    DEFAULT_RAW_DIR,
    DEFAULT_REPORTS_DIR,
    DEFAULT_STORE_DIR,
)
from datapulse.db import connect
from datapulse.history import (
    RunHistoryError,
    RunStageRecord,
    read_run_stage_records,
)
from datapulse.runs import (
    PIPELINE_STAGES,
    PipelineRunResult,
    StageName,
    execute_stage_sequence,
    generate_run_id,
    run_gold_stage,
    run_ingest_stage,
    run_quality_stage,
    run_transform_stage,
)

_STAGE_INDEX: dict[str, int] = {
    stage: index for index, stage in enumerate(PIPELINE_STAGES)
}

_PIPELINE_RETRIES_DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.pipeline_retries (
    run_id VARCHAR PRIMARY KEY,
    retry_of VARCHAR NOT NULL,
    from_stage VARCHAR NOT NULL,
    source_failed_stage VARCHAR NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
"""


class RunRetryError(RunHistoryError):
    """Raised when a retry cannot be planned (missing run, no failed stage, ...)."""


class PipelineRetryResult(PipelineRunResult):
    """Structured outcome of ``datapulse retry``."""

    retry_of: str
    from_stage: StageName
    source_failed_stage: StageName
    skipped_stages: list[StageName] = Field(default_factory=list)


def ensure_pipeline_retries_table(conn: duckdb.DuckDBPyConnection) -> None:
    """Create ``ops.pipeline_retries`` in the warehouse database if missing."""
    conn.execute(_PIPELINE_RETRIES_DDL)


def _record_retry_origin(
    db_path: Path,
    *,
    run_id: str,
    retry_of: str,
    from_stage: StageName,
    source_failed_stage: StageName,
    created_at: datetime,
) -> None:
    """Persist run-level retry lineage in the compatible ``ops.pipeline_retries`` table."""
    conn = connect(db_path)
    try:
        ensure_pipeline_retries_table(conn)
        conn.execute(
            """
            INSERT INTO ops.pipeline_retries (
                run_id,
                retry_of,
                from_stage,
                source_failed_stage,
                created_at
            ) VALUES (?, ?, ?, ?, ?)
            """,
            [
                run_id,
                retry_of,
                from_stage,
                source_failed_stage,
                created_at.astimezone(UTC),
            ],
        )
    finally:
        conn.close()


def _invalid_from_stage(from_stage: str) -> RunRetryError:
    return RunRetryError(
        f"invalid --from-stage {from_stage!r}; expected one of: "
        f"{', '.join(PIPELINE_STAGES)}"
    )


def resolve_retry_plan(
    records: list[RunStageRecord],
    *,
    run_id: str,
    from_stage: str | None = None,
) -> tuple[StageName, StageName]:
    """Resolve ``(start_stage, source_failed_stage)`` for a retry.

    The source failed stage is the earliest recorded failed pipeline stage.
    ``from_stage`` may override the start to an earlier stage but never later
    than the failed stage, so a retry can never skip the failure it is meant to
    recover from. A run without any recorded failed pipeline stage (including
    an all-success run) is not retryable.
    """
    if from_stage is not None and from_stage not in PIPELINE_STAGES:
        raise _invalid_from_stage(from_stage)

    failed_records = [
        record
        for record in records
        if record.status == "failed" and record.stage in _STAGE_INDEX
    ]
    if not failed_records:
        recorded = ", ".join(
            f"{record.stage}={record.status}" for record in records
        ) or "none"
        raise RunRetryError(
            f"Run {run_id!r} has no failed pipeline stage to retry "
            f"(recorded stages: {recorded}). Only failed runs can be retried."
        )
    source_failed_stage = cast(
        StageName,
        min(failed_records, key=lambda record: _STAGE_INDEX[record.stage]).stage,
    )
    if from_stage is None:
        start_stage = source_failed_stage
    else:
        if _STAGE_INDEX[from_stage] > _STAGE_INDEX[source_failed_stage]:
            raise RunRetryError(
                f"--from-stage {from_stage!r} is later than the failed stage "
                f"{source_failed_stage!r} of run {run_id!r}; a retry must include "
                "the failed stage."
            )
        start_stage = cast(StageName, from_stage)
    return start_stage, source_failed_stage


def run_retry(
    retry_of: str,
    raw_dir: Path = DEFAULT_RAW_DIR,
    store_dir: Path = DEFAULT_STORE_DIR,
    db_path: Path = DEFAULT_DB_PATH,
    contracts_dir: Path = DEFAULT_CONTRACTS_DIR,
    gold_sql_dir: Path = DEFAULT_GOLD_SQL_DIR,
    reports_dir: Path = DEFAULT_REPORTS_DIR,
    sample_limit: int = 5,
    from_stage: StageName | str | None = None,
    run_id: str | None = None,
) -> PipelineRetryResult:
    """Retry a failed run from its failed stage (or an earlier stage).

    Stage metadata is written under the new ``run_id`` (or ``run_id`` when
    supplied) with the same fail-fast semantics as :func:`run_pipeline`.
    """
    if not isinstance(retry_of, str) or not retry_of.strip():
        raise RunRetryError("run_id must not be empty")
    old_run_id = retry_of.strip()
    if from_stage is not None and from_stage not in PIPELINE_STAGES:
        raise _invalid_from_stage(from_stage)

    try:
        records = read_run_stage_records(db_path, old_run_id)
    except RunHistoryError as exc:
        raise RunRetryError(str(exc)) from exc
    if not records:
        raise RunRetryError(
            f"Run {old_run_id!r} was not found in {Path(db_path)} "
            "(ops.pipeline_runs). Nothing was executed."
        )

    start_stage, source_failed_stage = resolve_retry_plan(
        records, run_id=old_run_id, from_stage=from_stage
    )
    new_run_id = run_id or generate_run_id()
    metadata = {
        "retry_of": old_run_id,
        "retry_from_stage": start_stage,
        "retry_source_failed_stage": source_failed_stage,
    }

    started_at = datetime.now(UTC)
    _record_retry_origin(
        db_path,
        run_id=new_run_id,
        retry_of=old_run_id,
        from_stage=start_stage,
        source_failed_stage=source_failed_stage,
        created_at=started_at,
    )
    t0 = time.perf_counter_ns()
    stage_runners = []
    for stage in PIPELINE_STAGES[_STAGE_INDEX[start_stage] :]:
        if stage == "ingest":
            stage_runners.append(
                (
                    stage,
                    lambda: run_ingest_stage(
                        raw_dir,
                        store_dir,
                        db_path,
                        incremental=False,
                        start_date=None,
                        end_date=None,
                        run_id=new_run_id,
                        summary_metadata=metadata,
                    ),
                )
            )
        elif stage == "transform":
            stage_runners.append(
                (
                    stage,
                    lambda: run_transform_stage(
                        store_dir,
                        db_path,
                        contracts_dir,
                        run_id=new_run_id,
                        summary_metadata=metadata,
                    ),
                )
            )
        elif stage == "gold":
            stage_runners.append(
                (
                    stage,
                    lambda: run_gold_stage(
                        store_dir,
                        db_path,
                        gold_sql_dir,
                        run_id=new_run_id,
                        summary_metadata=metadata,
                    ),
                )
            )
        elif stage == "quality":
            stage_runners.append(
                (
                    stage,
                    lambda: run_quality_stage(
                        db_path,
                        contracts_dir,
                        reports_dir,
                        sample_limit=sample_limit,
                        run_id=new_run_id,
                        summary_metadata=metadata,
                    ),
                )
            )
    stages, failed_stage, error = execute_stage_sequence(stage_runners)
    finished_at = datetime.now(UTC)
    duration_ms = max(0, (time.perf_counter_ns() - t0) // 1_000_000)
    quality_report = next(
        (stage_result.report for stage_result in stages if stage_result.stage == "quality"),
        None,
    )
    return PipelineRetryResult(
        run_id=new_run_id,
        mode="full",
        start_date=None,
        end_date=None,
        status="failed" if failed_stage is not None else "success",
        started_at=started_at,
        finished_at=finished_at,
        duration_ms=duration_ms,
        stages=stages,
        failed_stage=failed_stage,
        error=error,
        quality_status=quality_report.status if quality_report is not None else None,
        quality_report=quality_report,
        retry_of=old_run_id,
        from_stage=start_stage,
        source_failed_stage=source_failed_stage,
        skipped_stages=list(PIPELINE_STAGES[: _STAGE_INDEX[start_stage]]),
    )


__all__ = [
    "PipelineRetryResult",
    "RunRetryError",
    "ensure_pipeline_retries_table",
    "resolve_retry_plan",
    "run_retry",
]
