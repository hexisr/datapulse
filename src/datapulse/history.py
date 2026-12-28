"""Read-only queries over operational run history and ingest watermarks.

This module never creates or mutates the warehouse database: every query opens
the DuckDB file in read-only mode and validates its arguments before touching
disk. Used by ``datapulse runs`` and by retry planning.
"""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
from pydantic import BaseModel, Field

from datapulse.config import DEFAULT_DB_PATH
from datapulse.runs import PIPELINE_STAGES, RunStatus

MAX_RUNS_LIMIT = 10_000

_STAGE_ORDER: dict[str, int] = {
    stage: index for index, stage in enumerate(PIPELINE_STAGES)
}


class RunHistoryError(ValueError):
    """Raised when run history cannot be read or a query/filter is invalid."""


class RunStageRecord(BaseModel):
    """One persisted stage execution row from ``ops.pipeline_runs``."""

    run_id: str
    stage: str
    status: RunStatus
    started_at: datetime
    finished_at: datetime
    duration_ms: int
    summary: dict[str, Any] | None = None
    summary_json: str | None = None
    error: str | None = None
    retry_of: str | None = None
    retry_from_stage: str | None = None
    retry_source_failed_stage: str | None = None


class RunGroup(BaseModel):
    """Stage records of one pipeline run, shown as a single run in the CLI."""

    run_id: str
    status: RunStatus
    started_at: datetime
    finished_at: datetime
    duration_ms: int
    retry_of: str | None = None
    retry_from_stage: str | None = None
    retry_source_failed_stage: str | None = None
    stages: list[RunStageRecord] = Field(default_factory=list)


class WatermarkRecord(BaseModel):
    """One per-source Landing -> Bronze watermark row."""

    source: str
    watermark_date: date
    updated_at: datetime


class RunHistory(BaseModel):
    """Result of a run-history query, including current ingest watermarks."""

    database: str
    filters: dict[str, Any] = Field(default_factory=dict)
    matched_runs: int
    matched_stage_records: int
    returned_runs: int
    runs: list[RunGroup] = Field(default_factory=list)
    watermarks: list[WatermarkRecord] = Field(default_factory=list)
    generated_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


def _to_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def _optional_str(value: Any) -> str | None:
    return None if value is None else str(value)


def _parse_summary(summary_json: str | None) -> dict[str, Any] | None:
    if not summary_json:
        return None
    try:
        parsed = json.loads(summary_json)
    except (TypeError, ValueError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _stage_sort_key(stage: str) -> tuple[int, str]:
    return (_STAGE_ORDER.get(stage, len(PIPELINE_STAGES)), stage)


def _row_to_stage_record(row: tuple[Any, ...]) -> RunStageRecord:
    (
        run_id,
        stage,
        status,
        started_at,
        finished_at,
        duration_ms,
        summary_json,
        error,
    ) = row
    summary = _parse_summary(summary_json)
    retry = summary or {}
    return RunStageRecord(
        run_id=str(run_id),
        stage=str(stage),
        status=status,
        started_at=_to_utc(started_at),
        finished_at=_to_utc(finished_at),
        duration_ms=int(duration_ms),
        summary=summary,
        summary_json=summary_json,
        error=error,
        retry_of=_optional_str(retry.get("retry_of")),
        retry_from_stage=_optional_str(retry.get("retry_from_stage")),
        retry_source_failed_stage=_optional_str(
            retry.get("retry_source_failed_stage")
        ),
    )


def _group_runs(
    records: list[RunStageRecord], run_order: list[str]
) -> list[RunGroup]:
    grouped: dict[str, list[RunStageRecord]] = {run_id: [] for run_id in run_order}
    for record in records:
        grouped.setdefault(record.run_id, []).append(record)

    groups: list[RunGroup] = []
    for run_id in run_order:
        stages = sorted(
            grouped.get(run_id, []),
            key=lambda record: (_stage_sort_key(record.stage), record.started_at),
        )
        if not stages:
            continue
        started_at = min(stage.started_at for stage in stages)
        finished_at = max(stage.finished_at for stage in stages)
        retry_stage = next((stage for stage in stages if stage.retry_of), None)
        groups.append(
            RunGroup(
                run_id=run_id,
                status=(
                    "failed"
                    if any(stage.status == "failed" for stage in stages)
                    else "success"
                ),
                started_at=started_at,
                finished_at=finished_at,
                duration_ms=max(
                    0, int((finished_at - started_at).total_seconds() * 1000)
                ),
                retry_of=retry_stage.retry_of if retry_stage else None,
                retry_from_stage=retry_stage.retry_from_stage if retry_stage else None,
                retry_source_failed_stage=(
                    retry_stage.retry_source_failed_stage if retry_stage else None
                ),
                stages=stages,
            )
        )
    return groups


def _ensure_database_file(db_path: Path) -> Path:
    path = Path(db_path)
    if not path.is_file():
        raise RunHistoryError(
            f"Warehouse database not found: {path}. Run `datapulse run` first; "
            "no database file was created by this query."
        )
    if path.stat().st_size == 0:
        raise RunHistoryError(f"Warehouse database is empty (0 bytes): {path}.")
    return path


def _connect_readonly(path: Path) -> duckdb.DuckDBPyConnection:
    try:
        return duckdb.connect(str(path), read_only=True)
    except (duckdb.Error, OSError) as exc:
        raise RunHistoryError(
            f"Cannot open warehouse database read-only: {path}: {exc}"
        ) from exc


def _table_exists(conn: duckdb.DuckDBPyConnection, table_name: str) -> bool:
    count = conn.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_schema = 'ops' AND table_name = ?
        """,
        [table_name],
    ).fetchone()
    return bool(count is not None and int(count[0]) > 0)


def _read_retry_origins(
    conn: duckdb.DuckDBPyConnection,
) -> dict[str, tuple[str, str, str]]:
    if not _table_exists(conn, "pipeline_retries"):
        return {}
    rows = conn.execute(
        """
        SELECT run_id, retry_of, from_stage, source_failed_stage
        FROM ops.pipeline_retries
        """
    ).fetchall()
    return {
        str(run_id): (str(retry_of), str(from_stage), str(source_failed_stage))
        for run_id, retry_of, from_stage, source_failed_stage in rows
    }


def _validate_filter_values(
    run_id: str | None,
    stage: str | None,
    status: str | None,
    limit: int | None,
) -> str | None:
    normalized_run_id = run_id.strip() if run_id is not None else None
    if normalized_run_id is not None and not normalized_run_id:
        raise RunHistoryError("run_id filter must not be empty")
    if stage is not None and stage not in PIPELINE_STAGES:
        raise RunHistoryError(
            f"unknown stage {stage!r}; expected one of: {', '.join(PIPELINE_STAGES)}"
        )
    if status is not None and status not in ("success", "failed"):
        raise RunHistoryError(
            f"unknown status {status!r}; expected one of: success, failed"
        )
    if limit is not None:
        if isinstance(limit, bool) or not isinstance(limit, int):
            raise RunHistoryError("limit must be an integer")
        if limit < 1 or limit > MAX_RUNS_LIMIT:
            raise RunHistoryError(
                f"limit must be between 1 and {MAX_RUNS_LIMIT}, got {limit}"
            )
    return normalized_run_id


def _describe_filters(
    run_id: str | None, stage: str | None, status: str | None, limit: int | None
) -> str:
    parts: list[str] = []
    if run_id is not None:
        parts.append(f"run_id={run_id}")
    if stage is not None:
        parts.append(f"stage={stage}")
    if status is not None:
        parts.append(f"status={status}")
    if limit is not None:
        parts.append(f"limit={limit}")
    return ", ".join(parts) if parts else "no filters"


def read_pipeline_runs(
    db_path: Path = DEFAULT_DB_PATH,
    *,
    run_id: str | None = None,
    stage: str | None = None,
    status: str | None = None,
    limit: int | None = None,
    include_watermarks: bool = True,
) -> RunHistory:
    """Read ``ops.pipeline_runs`` (plus watermarks) without mutating the DB.

    Filters apply to stage records. Results are grouped by ``run_id`` and the
    newest runs (by latest matching stage ``started_at``) come first. ``limit``
    caps the number of returned run groups, not the number of stage rows.
    """
    normalized_run_id = _validate_filter_values(run_id, stage, status, limit)
    path = _ensure_database_file(db_path)
    conn = _connect_readonly(path)
    try:
        if not _table_exists(conn, "pipeline_runs"):
            raise RunHistoryError(
                f"No pipeline run history in {path}: table ops.pipeline_runs "
                "does not exist. Run `datapulse run` first."
            )

        total_rows = int(
            conn.execute("SELECT COUNT(*) FROM ops.pipeline_runs").fetchone()[0]
        )
        conditions: list[str] = []
        params: list[Any] = []
        if normalized_run_id is not None:
            conditions.append("run_id = ?")
            params.append(normalized_run_id)
        if stage is not None:
            conditions.append("stage = ?")
            params.append(stage)
        if status is not None:
            conditions.append("status = ?")
            params.append(status)
        where_sql = f" WHERE {' AND '.join(conditions)}" if conditions else ""

        matched_stage_records = int(
            conn.execute(
                f"SELECT COUNT(*) FROM ops.pipeline_runs{where_sql}", params
            ).fetchone()[0]
        )
        matched_runs = int(
            conn.execute(
                f"SELECT COUNT(DISTINCT run_id) FROM ops.pipeline_runs{where_sql}",
                params,
            ).fetchone()[0]
        )
        if matched_runs == 0:
            filter_text = _describe_filters(
                normalized_run_id, stage, status, limit
            )
            if total_rows == 0:
                raise RunHistoryError(f"No pipeline runs recorded in {path}.")
            raise RunHistoryError(
                f"No pipeline runs matched the filters ({filter_text}) in {path}."
            )

        limit_sql = " LIMIT ?" if limit is not None else ""
        run_params = [*params, limit] if limit is not None else list(params)
        run_rows = conn.execute(
            f"""
            SELECT run_id
            FROM ops.pipeline_runs{where_sql}
            GROUP BY run_id
            ORDER BY MAX(started_at) DESC, run_id DESC{limit_sql}
            """,
            run_params,
        ).fetchall()
        run_order = [str(row[0]) for row in run_rows]
        placeholders = ", ".join("?" for _ in run_order)
        record_conditions = [*conditions, f"run_id IN ({placeholders})"]
        record_params = [*params, *run_order]
        record_rows = conn.execute(
            f"""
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
            WHERE {' AND '.join(record_conditions)}
            """,
            record_params,
        ).fetchall()
        records = [_row_to_stage_record(row) for row in record_rows]
        runs = _group_runs(records, run_order)
        retry_origins = _read_retry_origins(conn)
        for run in runs:
            origin = retry_origins.get(run.run_id)
            if origin is not None and run.retry_of is None:
                run.retry_of, run.retry_from_stage, run.retry_source_failed_stage = (
                    origin
                )

        watermarks: list[WatermarkRecord] = []
        if include_watermarks and _table_exists(conn, "ingest_watermarks"):
            watermark_rows = conn.execute(
                """
                SELECT source, watermark_date, updated_at
                FROM ops.ingest_watermarks
                ORDER BY source
                """
            ).fetchall()
            watermarks = [
                WatermarkRecord(
                    source=str(source),
                    watermark_date=watermark_date,
                    updated_at=_to_utc(updated_at),
                )
                for source, watermark_date, updated_at in watermark_rows
            ]

        return RunHistory(
            database=str(path),
            filters={
                "run_id": normalized_run_id,
                "stage": stage,
                "status": status,
                "limit": limit,
            },
            matched_runs=matched_runs,
            matched_stage_records=matched_stage_records,
            returned_runs=len(runs),
            runs=runs,
            watermarks=watermarks,
        )
    except RunHistoryError:
        raise
    except duckdb.Error as exc:
        raise RunHistoryError(
            f"Failed to read pipeline run history from {path}: {exc}"
        ) from exc
    finally:
        conn.close()


def read_run_stage_records(db_path: Path, run_id: str) -> list[RunStageRecord]:
    """Return all recorded stage rows for one run in pipeline order.

    Returns an empty list when the database or ``ops.pipeline_runs`` exists but
    the run is unknown. Raises :class:`RunHistoryError` when the database cannot
    be read or ``run_id`` is empty. Never creates the database or its tables.
    """
    normalized = run_id.strip() if isinstance(run_id, str) else ""
    if not normalized:
        raise RunHistoryError("run_id must not be empty")
    path = _ensure_database_file(db_path)
    conn = _connect_readonly(path)
    try:
        if not _table_exists(conn, "pipeline_runs"):
            return []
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
            WHERE run_id = ?
            """,
            [normalized],
        ).fetchall()
    except duckdb.Error as exc:
        raise RunHistoryError(
            f"Failed to read run {normalized!r} from {path}: {exc}"
        ) from exc
    finally:
        conn.close()
    records = [_row_to_stage_record(row) for row in rows]
    records.sort(key=lambda record: (_stage_sort_key(record.stage), record.started_at))
    return records


def compact_stage_summary(stage: str, summary: dict[str, Any] | None) -> str:
    """Render a stage summary as one compact, terminal-friendly line."""
    if not summary:
        return "-"
    if stage == "ingest" and "mode" in summary:
        watermarks = summary.get("watermarks") or {}
        return (
            f"mode={summary.get('mode')} noop={summary.get('noop')} "
            f"new_events={len(summary.get('new_event_partitions') or [])} "
            f"new_orders={len(summary.get('new_order_partitions') or [])} "
            f"parse_errors={summary.get('parse_errors')} "
            f"watermarks={watermarks.get('events')}/{watermarks.get('orders')}"
        )
    if stage == "transform" and "events" in summary:
        return (
            f"events={summary.get('events')} orders={summary.get('orders')} "
            f"users={summary.get('users')} products={summary.get('products')} "
            f"quarantine={summary.get('quarantine_events')}/"
            f"{summary.get('quarantine_orders')}"
        )
    if stage == "gold" and "paid_orders" in summary:
        return (
            f"paid_orders={summary.get('paid_orders')} "
            f"gmv_cents={summary.get('gmv_cents')} "
            f"row_counts={summary.get('row_counts')}"
        )
    if stage == "quality" and "status" in summary:
        return (
            f"status={summary.get('status')} datasets={summary.get('datasets')} "
            f"checks={summary.get('checks')} "
            f"failed_errors={summary.get('failed_errors')} "
            f"failed_warnings={summary.get('failed_warnings')}"
        )
    return json.dumps(summary, ensure_ascii=False, sort_keys=True)


__all__ = [
    "MAX_RUNS_LIMIT",
    "RunGroup",
    "RunHistory",
    "RunHistoryError",
    "RunStageRecord",
    "WatermarkRecord",
    "compact_stage_summary",
    "read_pipeline_runs",
    "read_run_stage_records",
]
