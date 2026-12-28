"""Dagster local orchestration for DataPulse (optional dependency).

The job exposes four observable ops - ``ingest`` -> ``transform`` -> ``gold``
-> ``quality`` - that reuse the exact stage functions used by ``datapulse run``.
Each op passes the shared Dagster run id downstream; that same id is written to
``ops.pipeline_runs`` by the stage functions (one row per executed stage). When
a stage fails (including a blocking quality gate failure) the op raises, so
Dagster marks it failed and skips every downstream op immediately.

Run it locally with any of:

* ``datapulse dagster`` (in-process, same path options as ``datapulse run``)
* ``python -m datapulse.orchestration.dagster_job --raw ... --store ...``
* ``dagster dev -f src/datapulse/orchestration/dagster_job.py`` (Dagster UI)

Only local execution is integrated: there is no remote scheduling, alerting,
or container deployment. Silver/Gold still rebuild in full from Bronze.
"""

# NOTE: intentionally no ``from __future__ import annotations``. Dagster
# resolves op/resource annotations at decoration time and needs real types.
import argparse
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from dagster import (
    ConfigurableResource,
    Definitions,
    MetadataValue,
    OpExecutionContext,
    job,
    op,
)
from rich.console import Console
from rich.text import Text

from datapulse.config import (
    DEFAULT_CONTRACTS_DIR,
    DEFAULT_DB_PATH,
    DEFAULT_GOLD_SQL_DIR,
    DEFAULT_RAW_DIR,
    DEFAULT_REPORTS_DIR,
    DEFAULT_STORE_DIR,
)
from datapulse.history import (
    RunHistoryError,
    RunStageRecord,
    compact_stage_summary,
    read_run_stage_records,
)
from datapulse.runs import (
    StageRunResult,
    run_gold_stage,
    run_ingest_stage,
    run_quality_stage,
    run_transform_stage,
)


class PipelineSettings(ConfigurableResource):
    """Path and runtime settings injected into every DataPulse op."""

    raw_dir: str = str(DEFAULT_RAW_DIR)
    store_dir: str = str(DEFAULT_STORE_DIR)
    db_path: str = str(DEFAULT_DB_PATH)
    contracts_dir: str = str(DEFAULT_CONTRACTS_DIR)
    gold_sql_dir: str = str(DEFAULT_GOLD_SQL_DIR)
    reports_dir: str = str(DEFAULT_REPORTS_DIR)
    sample_limit: int = 5
    incremental: bool = False


@dataclass(frozen=True)
class DagsterPipelineOutcome:
    """Result of one in-process Dagster execution, including persisted rows."""

    run_id: str
    success: bool
    error: str | None = None
    stages: list[RunStageRecord] = field(default_factory=list)
    reports_dir: str = str(DEFAULT_REPORTS_DIR)


def _finish_op(context: OpExecutionContext, result: StageRunResult) -> str:
    """Attach stage metadata to the op output, then fail the op on bad status."""
    metadata: dict[str, Any] = {
        "run_id": result.run_id,
        "stage": result.stage,
        "status": result.status,
        "duration_ms": result.duration_ms,
        "started_at": result.started_at.isoformat(),
        "finished_at": result.finished_at.isoformat(),
    }
    if result.summary is not None:
        metadata["summary"] = MetadataValue.json(result.summary)
    if result.error is not None:
        metadata["error"] = result.error
    context.add_output_metadata(metadata)
    if result.status != "success":
        message = f"DataPulse {result.stage} stage failed: {result.error or 'unknown error'}"
        context.log.error(message)
        raise RuntimeError(message)
    return result.run_id


@op(name="ingest")
def ingest_op(context: OpExecutionContext, settings: PipelineSettings) -> str:
    """Landing -> Bronze (full or incremental according to settings)."""
    result = run_ingest_stage(
        Path(settings.raw_dir),
        Path(settings.store_dir),
        Path(settings.db_path),
        incremental=settings.incremental,
        run_id=context.run_id,
    )
    return _finish_op(context, result)


@op(name="transform")
def transform_op(
    context: OpExecutionContext, run_id: str, settings: PipelineSettings
) -> str:
    """Bronze -> Silver; receives the run_id emitted by the ingest op."""
    result = run_transform_stage(
        Path(settings.store_dir),
        Path(settings.db_path),
        Path(settings.contracts_dir),
        run_id=run_id,
    )
    return _finish_op(context, result)


@op(name="gold")
def gold_op(context: OpExecutionContext, run_id: str, settings: PipelineSettings) -> str:
    """Silver -> Gold; receives the run_id emitted by the transform op."""
    result = run_gold_stage(
        Path(settings.store_dir),
        Path(settings.db_path),
        Path(settings.gold_sql_dir),
        run_id=run_id,
    )
    return _finish_op(context, result)


@op(name="quality")
def quality_op(
    context: OpExecutionContext, run_id: str, settings: PipelineSettings
) -> str:
    """Quality gate; receives the run_id emitted by the gold op."""
    result = run_quality_stage(
        Path(settings.db_path),
        Path(settings.contracts_dir),
        Path(settings.reports_dir),
        sample_limit=settings.sample_limit,
        run_id=run_id,
    )
    return _finish_op(context, result)


@job(name="datapulse_pipeline", resource_defs={"settings": PipelineSettings()})
def datapulse_job() -> None:
    """ingest -> transform -> gold -> quality, sequentially and fail-fast."""
    ingest_run_id = ingest_op()
    transform_run_id = transform_op(ingest_run_id)
    gold_run_id = gold_op(transform_run_id)
    quality_op(gold_run_id)


defs = Definitions(jobs=[datapulse_job], resources={"settings": PipelineSettings()})


def _failure_message(result: Any) -> str | None:
    if result.success:
        return None
    failure_event = result.get_run_failure_event()
    if failure_event is not None:
        error = getattr(failure_event.event_specific_data, "error", None)
        if error is not None:
            message = getattr(error, "message", None)
            return str(message if message is not None else error)
    failed_steps = sorted(result.get_failed_step_keys())
    if failed_steps:
        return f"Dagster run failed at step(s): {', '.join(failed_steps)}"
    return "Dagster run failed"


def run_dagster_pipeline(
    raw_dir: Path = DEFAULT_RAW_DIR,
    store_dir: Path = DEFAULT_STORE_DIR,
    db_path: Path = DEFAULT_DB_PATH,
    contracts_dir: Path = DEFAULT_CONTRACTS_DIR,
    gold_sql_dir: Path = DEFAULT_GOLD_SQL_DIR,
    reports_dir: Path = DEFAULT_REPORTS_DIR,
    sample_limit: int = 5,
    incremental: bool = False,
    run_id: str | None = None,
) -> DagsterPipelineOutcome:
    """Execute :data:`datapulse_job` in-process and return its persisted stages."""
    run_config = {
        "resources": {
            "settings": {
                "config": {
                    "raw_dir": str(raw_dir),
                    "store_dir": str(store_dir),
                    "db_path": str(db_path),
                    "contracts_dir": str(contracts_dir),
                    "gold_sql_dir": str(gold_sql_dir),
                    "reports_dir": str(reports_dir),
                    "sample_limit": sample_limit,
                    "incremental": incremental,
                }
            }
        }
    }
    # Dagster logs every engine event at DEBUG; keep CLI/module output focused on
    # the final summary while still letting warnings/errors through.
    previous_disable_level = logging.root.manager.disable
    logging.disable(logging.DEBUG)
    try:
        result = datapulse_job.execute_in_process(
            run_config=run_config,
            raise_on_error=False,
            run_id=run_id,
        )
    finally:
        logging.disable(previous_disable_level)

    error = _failure_message(result)
    try:
        stages = read_run_stage_records(Path(db_path), result.run_id)
    except RunHistoryError as exc:
        stages = []
        if error is None:
            error = str(exc)
    success = bool(result.success)
    if success and not stages:
        success = False
        error = error or (
            f"Dagster reported success but no ops.pipeline_runs rows were found "
            f"for run {result.run_id} in {Path(db_path)}"
        )
    return DagsterPipelineOutcome(
        run_id=result.run_id,
        success=success,
        error=error,
        stages=stages,
        reports_dir=str(reports_dir),
    )


def render_dagster_outcome(console: Console, outcome: DagsterPipelineOutcome) -> None:
    """Print a compact Dagster run summary for terminal use."""
    header_color = "green" if outcome.success else "red"
    status_label = "SUCCESS" if outcome.success else "FAILED"
    console.print(
        f"[bold {header_color}]Dagster pipeline {status_label}[/bold {header_color}] "
        f"| run_id={outcome.run_id}"
    )
    for record in outcome.stages:
        stage_color = "green" if record.status == "success" else "red"
        console.print(
            f"  {record.stage}: [{stage_color}]{record.status}[/{stage_color}] "
            f"({record.duration_ms}ms) "
            f"{compact_stage_summary(record.stage, record.summary)}"
        )
        if record.error:
            console.print(Text(f"    error: {record.error}", style="red"))
    quality_record = next(
        (record for record in outcome.stages if record.stage == "quality"), None
    )
    if quality_record is not None and quality_record.summary is not None:
        quality_status = quality_record.summary.get("status")
        if quality_status is not None:
            quality_color = "green" if quality_status == "pass" else "red"
            console.print(
                f"  quality status: "
                f"[{quality_color}]{str(quality_status).upper()}[/{quality_color}]"
            )
            console.print(
                f"  reports: [cyan]{Path(outcome.reports_dir) / 'quality_report.md'}[/cyan]"
            )
    if outcome.error and (
        not outcome.stages or not any(record.error for record in outcome.stages)
    ):
        console.print(Text(f"  error: {outcome.error}", style="red"))


def _build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m datapulse.orchestration.dagster_job",
        description=(
            "Run DataPulse ingest -> transform -> gold -> quality through the "
            "Dagster job in-process."
        ),
    )
    parser.add_argument("--raw", default=str(DEFAULT_RAW_DIR))
    parser.add_argument("--store", default=str(DEFAULT_STORE_DIR))
    parser.add_argument("--db", default=str(DEFAULT_DB_PATH))
    parser.add_argument("--contracts", default=str(DEFAULT_CONTRACTS_DIR))
    parser.add_argument("--gold-sql", default=str(DEFAULT_GOLD_SQL_DIR))
    parser.add_argument("--reports-dir", default=str(DEFAULT_REPORTS_DIR))
    parser.add_argument("--sample-limit", type=int, default=5)
    parser.add_argument(
        "--incremental",
        action="store_true",
        help="Ingest only Landing partitions newer than stored watermarks.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for ``python -m datapulse.orchestration.dagster_job``."""
    args = _build_arg_parser().parse_args(argv)
    outcome = run_dagster_pipeline(
        raw_dir=Path(args.raw),
        store_dir=Path(args.store),
        db_path=Path(args.db),
        contracts_dir=Path(args.contracts),
        gold_sql_dir=Path(args.gold_sql),
        reports_dir=Path(args.reports_dir),
        sample_limit=args.sample_limit,
        incremental=args.incremental,
    )
    render_dagster_outcome(Console(), outcome)
    return 0 if outcome.success else 1


if __name__ == "__main__":
    raise SystemExit(main())


__all__ = [
    "DagsterPipelineOutcome",
    "PipelineSettings",
    "datapulse_job",
    "defs",
    "ingest_op",
    "main",
    "render_dagster_outcome",
    "run_dagster_pipeline",
    "transform_op",
    "gold_op",
    "quality_op",
]
