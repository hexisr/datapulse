"""Command line entry point for DataPulse."""

from __future__ import annotations

import importlib.util
import json
import os
import subprocess
import sys
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Annotated

import typer
from rich.console import Console
from rich.table import Table
from rich.text import Text

from datapulse import __version__
from datapulse.changes import read_stage_mode_from_db
from datapulse.config import (
    DEFAULT_CONTRACTS_DIR,
    DEFAULT_DB_PATH,
    DEFAULT_GOLD_SQL_DIR,
    DEFAULT_RAW_DIR,
    DEFAULT_REPORTS_DIR,
    DEFAULT_STORE_DIR,
)
from datapulse.generate import GeneratorConfig, generate_dataset
from datapulse.history import (
    RunHistory,
    RunHistoryError,
    compact_stage_summary,
    read_pipeline_runs,
)
from datapulse.ingest import resolve_ingest_options
from datapulse.retry import PipelineRetryResult, run_retry
from datapulse.runs import (
    PipelineRunResult,
    run_gold_stage,
    run_ingest_stage,
    run_pipeline,
    run_quality_stage,
    run_transform_stage,
)

app = typer.Typer(
    name="datapulse",
    help="DataPulse: local-first e-commerce data pipeline and metrics platform.",
    no_args_is_help=True,
)
console = Console()


@app.callback()
def main() -> None:
    """Manage the DataPulse pipeline."""


@app.command()
def version() -> None:
    """Print the installed DataPulse version."""
    console.print(f"datapulse {__version__}")


@app.command()
def generate(
    out: Annotated[
        Path, typer.Option("--out", "-o", help="Directory for generated raw data.")
    ] = Path("data/raw"),
    days: Annotated[int, typer.Option(help="Number of landing days.")] = 7,
    sessions_per_day: Annotated[
        int, typer.Option(help="Simulated sessions per day.")
    ] = 2000,
    users: Annotated[int, typer.Option(help="Number of users to generate.")] = 2000,
    products: Annotated[int, typer.Option(help="Number of products to generate.")] = 300,
    seed: Annotated[int, typer.Option(help="Random seed for reproducible output.")] = 42,
    duplicate_rate: Annotated[
        float, typer.Option(help="Share of exact duplicate event/order rows.")
    ] = 0.01,
    late_rate: Annotated[
        float, typer.Option(
            help="Share of non-converting sessions shifted 1-3 days late."
        )
    ] = 0.01,
    bad_rate: Annotated[
        float, typer.Option(help="Share of corrupted rows to inject.")
    ] = 0.002,
    end_date: Annotated[
        str | None, typer.Option("--end-date", help="Last landing day, YYYY-MM-DD.")
    ] = None,
) -> None:
    """Generate synthetic raw e-commerce data with known dirty-data cases."""
    try:
        parsed_end_date = date.fromisoformat(end_date) if end_date else date.today()
        config = GeneratorConfig(
            out_dir=out,
            days=days,
            sessions_per_day=sessions_per_day,
            users=users,
            products=products,
            seed=seed,
            duplicate_rate=duplicate_rate,
            late_rate=late_rate,
            bad_rate=bad_rate,
            end_date=parsed_end_date,
        )
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc

    manifest = generate_dataset(config)
    events = manifest["events"]
    orders = manifest["orders"]
    console.print(
        f"[bold green]Generated[/bold green] raw data at [cyan]{out}[/cyan] "
        f"for {manifest['start_date']} .. {manifest['end_date']}"
    )
    console.print(
        f"  dimensions: {manifest['dimensions']['users']} users, "
        f"{manifest['dimensions']['products']} products"
    )
    console.print(
        f"  events: {events['valid_events']} valid ({events['late_events']} late), "
        f"{events['duplicate_rows']} duplicate rows, {events['total_bad_rows']} bad rows"
    )
    console.print(
        f"  orders: {orders['clean_rows']} clean "
        f"({orders['paid_rows']} paid, {orders['cancelled_rows']} cancelled), "
        f"{orders['duplicate_rows']} duplicate rows, {orders['total_bad_rows']} bad rows"
    )
    console.print(f"  manifest: [cyan]{out / '_manifest.json'}[/cyan]")


@app.command()
def ingest(
    raw: Annotated[
        Path, typer.Option("--raw", help="Landing/raw data directory.")
    ] = DEFAULT_RAW_DIR,
    store: Annotated[
        Path, typer.Option("--store", help="Parquet store directory.")
    ] = DEFAULT_STORE_DIR,
    db: Annotated[
        Path, typer.Option("--db", help="DuckDB warehouse file.")
    ] = DEFAULT_DB_PATH,
    incremental: Annotated[
        bool,
        typer.Option(
            "--incremental",
            help="Ingest only Landing partitions newer than stored watermarks.",
        ),
    ] = False,
    start_date: Annotated[
        str | None,
        typer.Option(
            "--start-date",
            help="Backfill start landing date (YYYY-MM-DD, inclusive).",
        ),
    ] = None,
    end_date: Annotated[
        str | None,
        typer.Option(
            "--end-date",
            help="Backfill end landing date (YYYY-MM-DD, inclusive).",
        ),
    ] = None,
) -> None:
    """Ingest Landing JSONL/CSV into Bronze Parquet."""
    try:
        _, parsed_start, parsed_end = resolve_ingest_options(
            incremental=incremental,
            start_date=start_date,
            end_date=end_date,
        )
    except ValueError as exc:
        console.print(f"[red]Invalid ingest options:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    stage_result = run_ingest_stage(
        raw,
        store,
        db,
        incremental=incremental,
        start_date=parsed_start,
        end_date=parsed_end,
    )
    if stage_result.status != "success" or stage_result.summary is None:
        console.print(f"[red]Ingest failed:[/red] {stage_result.error}")
        raise typer.Exit(code=1)
    summary = stage_result.summary
    console.print(
        f"[bold green]Bronze ready[/bold green] at [cyan]{store / 'bronze'}[/cyan] "
        f"(mode={summary['mode']})"
    )
    console.print(
        f"  dimensions: {summary['users']} users, {summary['products']} products"
    )
    console.print(
        f"  raw rows: {summary['event_raw_rows']} event JSON rows, "
        f"{summary['order_raw_rows']} order rows"
    )
    console.print(
        f"  parse errors: {summary['parse_errors']} "
        f"({summary['parse_error_sources']})"
    )
    console.print(
        f"  partitions: events new={len(summary['new_event_partitions'])} "
        f"skipped={len(summary['skipped_event_partitions'])} | "
        f"orders new={len(summary['new_order_partitions'])} "
        f"skipped={len(summary['skipped_order_partitions'])}"
    )
    if summary["new_event_partitions"] or summary["new_order_partitions"]:
        console.print(
            f"  processed dates: events={summary['new_event_partitions']}, "
            f"orders={summary['new_order_partitions']}"
        )
    elif summary.get("noop"):
        console.print("  status: no new partitions (no-op)")
    console.print(
        f"  watermarks: events={summary['watermarks']['events']}, "
        f"orders={summary['watermarks']['orders']}"
    )
    console.print(f"  run_id: [dim]{stage_result.run_id}[/dim]")
    console.print("  next: [cyan]datapulse transform[/cyan]")


@app.command()
def transform(
    store: Annotated[
        Path, typer.Option("--store", help="Parquet store directory.")
    ] = DEFAULT_STORE_DIR,
    db: Annotated[
        Path, typer.Option("--db", help="DuckDB warehouse file.")
    ] = DEFAULT_DB_PATH,
    contracts: Annotated[
        Path, typer.Option("--contracts", help="Directory containing YAML contracts.")
    ] = DEFAULT_CONTRACTS_DIR,
    incremental: Annotated[
        bool,
        typer.Option(
            "--incremental",
            help=(
                "Refresh only pending Silver landing partitions (no-op when "
                "none). Default after an incremental/backfill ingest."
            ),
        ),
    ] = False,
    full: Annotated[
        bool,
        typer.Option("--full", help="Force a full Silver rebuild."),
    ] = False,
) -> None:
    """Build typed Silver tables and quarantine invalid/duplicate rows."""
    if incremental and full:
        console.print(
            "[red]Invalid transform options:[/red] --incremental and --full "
            "cannot be combined"
        )
        raise typer.Exit(code=1)
    last_ingest_mode = read_stage_mode_from_db(db, "ingest")
    use_incremental = incremental or (
        not full and last_ingest_mode in ("incremental", "backfill")
    )
    stage_result = run_transform_stage(
        store, db, contracts, incremental=use_incremental
    )
    if stage_result.status != "success" or stage_result.summary is None:
        console.print(f"[red]Transform failed:[/red] {stage_result.error}")
        raise typer.Exit(code=1)
    summary = stage_result.summary
    console.print(
        f"[bold green]Silver ready[/bold green] at [cyan]{store / 'silver'}[/cyan]"
    )
    console.print(
        f"  silver: {summary['events']} events ({summary['events_late']} late), "
        f"{summary['orders']} orders, {summary['users']} users, "
        f"{summary['products']} products"
    )
    for name in ("events", "orders"):
        console.print(
            f"  quarantine {name}: {summary[f'quarantine_{name}']} rows "
            f"({summary[f'{name}_quarantine_invalid']} invalid, "
            f"{summary[f'{name}_quarantine_duplicates']} duplicates, "
            f"{summary[f'{name}_quarantine_parse_errors']} parse errors)"
        )
    console.print(
        f"  mode: {summary['mode']} | noop: {summary['noop']} | "
        f"rewritten partitions: events={len(summary['rewritten_event_partitions'])}, "
        f"orders={len(summary['rewritten_order_partitions'])}"
    )
    if summary["noop"]:
        console.print("  status: no pending changes (no-op)")
    console.print(f"  run_id: [dim]{stage_result.run_id}[/dim]")
    console.print("  next: [cyan]datapulse gold[/cyan]")


@app.command()
def gold(
    store: Annotated[
        Path, typer.Option("--store", help="Parquet store directory.")
    ] = DEFAULT_STORE_DIR,
    db: Annotated[
        Path, typer.Option("--db", help="DuckDB warehouse file.")
    ] = DEFAULT_DB_PATH,
    sql: Annotated[
        Path, typer.Option("--sql", help="Directory containing Gold SQL models.")
    ] = DEFAULT_GOLD_SQL_DIR,
    incremental: Annotated[
        bool,
        typer.Option(
            "--incremental",
            help=(
                "Refresh only pending Gold business-date partitions (no-op when "
                "none). Default after an incremental transform."
            ),
        ),
    ] = False,
    full: Annotated[
        bool,
        typer.Option("--full", help="Force a full Gold rebuild."),
    ] = False,
) -> None:
    """Build Silver -> Gold metric marts."""
    if incremental and full:
        console.print(
            "[red]Invalid gold options:[/red] --incremental and --full "
            "cannot be combined"
        )
        raise typer.Exit(code=1)
    last_transform_mode = read_stage_mode_from_db(db, "transform")
    use_incremental = incremental or (
        not full and last_transform_mode == "incremental"
    )
    stage_result = run_gold_stage(store, db, sql, incremental=use_incremental)
    if stage_result.status != "success" or stage_result.summary is None:
        console.print(f"[red]Gold build failed:[/red] {stage_result.error}")
        raise typer.Exit(code=1)
    summary = stage_result.summary
    counts = ", ".join(
        f"{name}={count}" for name, count in summary["row_counts"].items()
    )
    console.print(
        f"[bold green]Gold ready[/bold green] at [cyan]{store / 'gold'}[/cyan]"
    )
    console.print(f"  rows: {counts}")
    console.print(
        f"  period: {summary['min_date']} .. {summary['max_date']} | "
        f"GMV={summary['gmv_cents'] / 100:,.2f} | paid_orders={summary['paid_orders']}"
    )
    console.print(
        f"  mode: {summary['mode']} | noop: {summary['noop']} | "
        f"rewritten partitions: "
        + ", ".join(
            f"{name}={len(values)}"
            for name, values in summary["rewritten_partitions"].items()
        )
    )
    if summary["noop"]:
        console.print("  status: no pending changes (no-op)")
    console.print(f"  run_id: [dim]{stage_result.run_id}[/dim]")
    console.print("  next: [cyan]datapulse quality[/cyan] / [cyan]datapulse dashboard[/cyan]")


@app.command()
def quality(
    db: Annotated[
        Path, typer.Option("--db", help="DuckDB warehouse file.")
    ] = DEFAULT_DB_PATH,
    contracts: Annotated[
        Path, typer.Option("--contracts", help="Directory containing YAML contracts.")
    ] = DEFAULT_CONTRACTS_DIR,
    out: Annotated[
        Path, typer.Option("--out", help="Report output directory.")
    ] = DEFAULT_REPORTS_DIR,
    sample_limit: Annotated[
        int, typer.Option(help="Failed sample rows to keep per check.")
    ] = 5,
) -> None:
    """Evaluate contracts on Silver and Gold; exit 1 when a blocking check fails."""
    stage_result = run_quality_stage(db, contracts, out, sample_limit=sample_limit)
    report = stage_result.report
    if report is None:
        console.print(f"[red]Quality run failed:[/red] {stage_result.error}")
        raise typer.Exit(code=1)

    color = "green" if report.status == "pass" else "red"
    console.print(f"[bold {color}]Quality {report.status.upper()}[/bold {color}]")
    for dataset in report.datasets:
        failed = sum(1 for check in dataset.checks if check.status == "fail")
        console.print(
            f"  {dataset.dataset}: {dataset.status.upper()} "
            f"({dataset.total_rows} rows, {len(dataset.checks)} checks, {failed} failed)"
        )
        for check in dataset.checks:
            if check.status == "fail":
                detail = check.error or f"{check.failed_rows} failed rows"
                console.print(
                    f"    [red]FAIL[/red] {check.name} "
                    f"[{check.severity}]: {detail}"
                )
    console.print(f"  reports: [cyan]{out / 'quality_report.md'}[/cyan]")
    console.print(f"  run_id: [dim]{stage_result.run_id}[/dim]")
    if stage_result.status != "success":
        raise typer.Exit(code=1)


def _utc_text(value: datetime) -> str:
    return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%SZ")


def _render_pipeline_result(result: PipelineRunResult, reports_dir: Path) -> None:
    header_color = "green" if result.status == "success" else "red"
    if isinstance(result, PipelineRetryResult):
        header = (
            f"[bold {header_color}]Pipeline {result.status.upper()}[/bold {header_color}] "
            f"| retry_of={result.retry_of} | from_stage={result.from_stage} "
            f"| run_id={result.run_id} | duration={result.duration_ms}ms"
        )
    else:
        mode_label: str = result.mode
        if (
            result.mode == "backfill"
            and result.start_date is not None
            and result.end_date is not None
        ):
            mode_label = (
                f"backfill ({result.start_date.isoformat()}..{result.end_date.isoformat()})"
            )
        header = (
            f"[bold {header_color}]Pipeline {result.status.upper()}[/bold {header_color}] "
            f"| mode={mode_label} | run_id={result.run_id} | duration={result.duration_ms}ms"
        )
    console.print(header)
    if isinstance(result, PipelineRetryResult) and result.skipped_stages:
        console.print(
            "  skipped stages (not executed, no metadata written): "
            + ", ".join(result.skipped_stages)
        )
    for stage in result.stages:
        stage_color = "green" if stage.status == "success" else "red"
        console.print(
            f"  {stage.stage}: [{stage_color}]{stage.status}[/{stage_color}] "
            f"({stage.duration_ms}ms)"
        )
        if stage.stage == "ingest" and stage.summary is not None:
            summary = stage.summary
            console.print(
                f"    ingest detail: events new={len(summary['new_event_partitions'])} "
                f"skipped={len(summary['skipped_event_partitions'])}, "
                f"orders new={len(summary['new_order_partitions'])} "
                f"skipped={len(summary['skipped_order_partitions'])}, "
                f"watermarks={summary['watermarks']}"
            )
        if stage.stage == "transform" and stage.summary is not None:
            summary = stage.summary
            console.print(
                f"    transform detail: mode={summary['mode']} "
                f"noop={summary['noop']} "
                f"events rewritten={len(summary['rewritten_event_partitions'])} "
                f"orders rewritten={len(summary['rewritten_order_partitions'])}"
            )
        if stage.stage == "gold" and stage.summary is not None:
            summary = stage.summary
            written = sum(
                len(values) for values in summary["rewritten_partitions"].values()
            )
            console.print(
                f"    gold detail: mode={summary['mode']} "
                f"noop={summary['noop']} partitions rewritten={written}"
            )
    if result.quality_status is not None:
        q_color = "green" if result.quality_status == "pass" else "red"
        console.print(
            f"  quality status: [{q_color}]{result.quality_status.upper()}[/{q_color}]"
        )
        console.print(f"  reports: [cyan]{reports_dir / 'quality_report.md'}[/cyan]")
    if result.status != "success":
        if result.error:
            console.print(f"  [red]error:[/red] {result.error}")
        raise typer.Exit(code=1)


def _render_run_history(history: RunHistory) -> None:
    console.print(
        f"[bold]Pipeline runs[/bold] - {history.returned_runs}/{history.matched_runs} "
        f"run(s), {history.matched_stage_records} matching stage record(s)"
    )
    filter_parts = [
        f"{key}={history.filters[key]}"
        for key in ("run_id", "stage", "status", "limit")
        if history.filters.get(key) is not None
    ]
    console.print(
        f"[dim]database: {history.database} | filters: "
        f"{', '.join(filter_parts) if filter_parts else 'none'}[/dim]"
    )
    for run in history.runs:
        run_color = "green" if run.status == "success" else "red"
        retry_text = ""
        if run.retry_of:
            retry_text = (
                f" | retry_of={run.retry_of} | from_stage={run.retry_from_stage} "
                f"| source_failed_stage={run.retry_source_failed_stage}"
            )
        console.print(
            f"\nrun_id: {run.run_id} | status: [{run_color}]{run.status.upper()}"
            f"[/{run_color}] | started: {_utc_text(run.started_at)} "
            f"| duration: {run.duration_ms}ms{retry_text}"
        )
        table = Table(box=None, show_header=True, header_style="bold", pad_edge=False)
        table.add_column("STAGE")
        table.add_column("STATUS")
        table.add_column("STARTED (UTC)")
        table.add_column("DURATION")
        table.add_column("SUMMARY", overflow="fold")
        for record in run.stages:
            summary_text = compact_stage_summary(record.stage, record.summary)
            if record.error:
                summary_text = f"{summary_text}\nerror: {record.error}"
            stage_color = "green" if record.status == "success" else "red"
            table.add_row(
                record.stage,
                Text(record.status, style=stage_color),
                _utc_text(record.started_at),
                f"{record.duration_ms}ms",
                Text(summary_text),
            )
        console.print(table)
    if history.watermarks:
        console.print(
            "\n[bold]Ingest watermarks[/bold] [dim](ops.ingest_watermarks)[/dim]"
        )
        watermark_table = Table(
            box=None, show_header=True, header_style="bold", pad_edge=False
        )
        watermark_table.add_column("SOURCE")
        watermark_table.add_column("WATERMARK_DATE")
        watermark_table.add_column("UPDATED_AT (UTC)")
        for watermark in history.watermarks:
            watermark_table.add_row(
                watermark.source,
                watermark.watermark_date.isoformat(),
                _utc_text(watermark.updated_at),
            )
        console.print(watermark_table)
    else:
        console.print("\n[bold]Ingest watermarks[/bold]: none recorded")


@app.command()
def run(
    raw: Annotated[
        Path, typer.Option("--raw", help="Landing/raw data directory.")
    ] = DEFAULT_RAW_DIR,
    store: Annotated[
        Path, typer.Option("--store", help="Parquet store directory.")
    ] = DEFAULT_STORE_DIR,
    db: Annotated[
        Path, typer.Option("--db", help="DuckDB warehouse file.")
    ] = DEFAULT_DB_PATH,
    contracts: Annotated[
        Path, typer.Option("--contracts", help="Directory containing YAML contracts.")
    ] = DEFAULT_CONTRACTS_DIR,
    gold_sql: Annotated[
        Path, typer.Option("--gold-sql", help="Directory containing Gold SQL models.")
    ] = DEFAULT_GOLD_SQL_DIR,
    reports_dir: Annotated[
        Path, typer.Option("--reports-dir", help="Quality report output directory.")
    ] = DEFAULT_REPORTS_DIR,
    sample_limit: Annotated[
        int, typer.Option("--sample-limit", help="Failed sample rows to keep per check.")
    ] = 5,
    incremental: Annotated[
        bool,
        typer.Option(
            "--incremental",
            help="Ingest only Landing partitions newer than stored watermarks.",
        ),
    ] = False,
) -> None:
    """Run ingest -> transform -> gold -> quality with shared run metadata."""
    result = run_pipeline(
        raw_dir=raw,
        store_dir=store,
        db_path=db,
        contracts_dir=contracts,
        gold_sql_dir=gold_sql,
        reports_dir=reports_dir,
        sample_limit=sample_limit,
        incremental=incremental,
    )
    _render_pipeline_result(result, reports_dir)


@app.command()
def backfill(
    start_date: Annotated[
        str | None,
        typer.Option(
            "--start-date",
            help="Backfill start landing date (YYYY-MM-DD, inclusive).",
        ),
    ] = None,
    end_date: Annotated[
        str | None,
        typer.Option(
            "--end-date",
            help="Backfill end landing date (YYYY-MM-DD, inclusive).",
        ),
    ] = None,
    raw: Annotated[
        Path, typer.Option("--raw", help="Landing/raw data directory.")
    ] = DEFAULT_RAW_DIR,
    store: Annotated[
        Path, typer.Option("--store", help="Parquet store directory.")
    ] = DEFAULT_STORE_DIR,
    db: Annotated[
        Path, typer.Option("--db", help="DuckDB warehouse file.")
    ] = DEFAULT_DB_PATH,
    contracts: Annotated[
        Path, typer.Option("--contracts", help="Directory containing YAML contracts.")
    ] = DEFAULT_CONTRACTS_DIR,
    gold_sql: Annotated[
        Path, typer.Option("--gold-sql", help="Directory containing Gold SQL models.")
    ] = DEFAULT_GOLD_SQL_DIR,
    reports_dir: Annotated[
        Path, typer.Option("--reports-dir", help="Quality report output directory.")
    ] = DEFAULT_REPORTS_DIR,
    sample_limit: Annotated[
        int, typer.Option("--sample-limit", help="Failed sample rows to keep per check.")
    ] = 5,
) -> None:
    """Backfill a landing date range and run transform -> gold -> quality."""
    if start_date is None or end_date is None:
        console.print(
            "[red]Invalid backfill options:[/red] "
            "--start-date and --end-date are both required"
        )
        raise typer.Exit(code=1)
    try:
        _, parsed_start, parsed_end = resolve_ingest_options(
            start_date=start_date,
            end_date=end_date,
        )
    except ValueError as exc:
        console.print(f"[red]Invalid backfill options:[/red] {exc}")
        raise typer.Exit(code=1) from exc

    result = run_pipeline(
        raw_dir=raw,
        store_dir=store,
        db_path=db,
        contracts_dir=contracts,
        gold_sql_dir=gold_sql,
        reports_dir=reports_dir,
        sample_limit=sample_limit,
        start_date=parsed_start,
        end_date=parsed_end,
    )
    _render_pipeline_result(result, reports_dir)


@app.command()
def runs(
    run_id: Annotated[
        str | None, typer.Option("--run-id", help="Filter by pipeline run_id.")
    ] = None,
    stage: Annotated[
        str | None,
        typer.Option(
            "--stage",
            help="Filter by stage: ingest, transform, gold or quality.",
        ),
    ] = None,
    status: Annotated[
        str | None,
        typer.Option("--status", help="Filter by status: success or failed."),
    ] = None,
    limit: Annotated[
        int | None,
        typer.Option(
            "--limit",
            help="Maximum number of most-recent runs (grouped by run_id, after filters) to show.",
        ),
    ] = None,
    json_output: Annotated[
        bool,
        typer.Option("--json", help="Print run history as machine-readable JSON."),
    ] = False,
    db: Annotated[
        Path, typer.Option("--db", help="DuckDB warehouse file.")
    ] = DEFAULT_DB_PATH,
) -> None:
    """Show run history (ops.pipeline_runs) and ingest watermarks, read-only."""
    try:
        history = read_pipeline_runs(
            db, run_id=run_id, stage=stage, status=status, limit=limit
        )
    except RunHistoryError as exc:
        console.print(Text(f"Run history error: {exc}", style="red"))
        raise typer.Exit(code=1) from exc
    if json_output:
        typer.echo(
            json.dumps(
                history.model_dump(mode="json"), ensure_ascii=False, indent=2
            )
        )
        return
    _render_run_history(history)


@app.command()
def retry(
    run_id: Annotated[
        str | None,
        typer.Option("--run-id", help="run_id of the failed pipeline run to retry."),
    ] = None,
    from_stage: Annotated[
        str | None,
        typer.Option(
            "--from-stage",
            help=(
                "Stage to restart from (ingest, transform, gold, quality). "
                "Defaults to the failed stage; may be earlier, never later."
            ),
        ),
    ] = None,
    raw: Annotated[
        Path, typer.Option("--raw", help="Landing/raw data directory.")
    ] = DEFAULT_RAW_DIR,
    store: Annotated[
        Path, typer.Option("--store", help="Parquet store directory.")
    ] = DEFAULT_STORE_DIR,
    db: Annotated[
        Path, typer.Option("--db", help="DuckDB warehouse file.")
    ] = DEFAULT_DB_PATH,
    contracts: Annotated[
        Path, typer.Option("--contracts", help="Directory containing YAML contracts.")
    ] = DEFAULT_CONTRACTS_DIR,
    gold_sql: Annotated[
        Path, typer.Option("--gold-sql", help="Directory containing Gold SQL models.")
    ] = DEFAULT_GOLD_SQL_DIR,
    reports_dir: Annotated[
        Path, typer.Option("--reports-dir", help="Quality report output directory.")
    ] = DEFAULT_REPORTS_DIR,
    sample_limit: Annotated[
        int, typer.Option("--sample-limit", help="Failed sample rows to keep per check.")
    ] = 5,
) -> None:
    """Retry a failed run from its failed stage (or an earlier stage) with a new run_id."""
    if run_id is None or not run_id.strip():
        console.print(
            Text("Invalid retry options: --run-id is required", style="red")
        )
        raise typer.Exit(code=1)
    try:
        result = run_retry(
            run_id.strip(),
            raw_dir=raw,
            store_dir=store,
            db_path=db,
            contracts_dir=contracts,
            gold_sql_dir=gold_sql,
            reports_dir=reports_dir,
            sample_limit=sample_limit,
            from_stage=from_stage,
        )
    except RunHistoryError as exc:
        console.print(Text(f"Retry failed: {exc}", style="red"))
        raise typer.Exit(code=1) from exc
    _render_pipeline_result(result, reports_dir)


@app.command()
def dagster(
    raw: Annotated[
        Path, typer.Option("--raw", help="Landing/raw data directory.")
    ] = DEFAULT_RAW_DIR,
    store: Annotated[
        Path, typer.Option("--store", help="Parquet store directory.")
    ] = DEFAULT_STORE_DIR,
    db: Annotated[
        Path, typer.Option("--db", help="DuckDB warehouse file.")
    ] = DEFAULT_DB_PATH,
    contracts: Annotated[
        Path, typer.Option("--contracts", help="Directory containing YAML contracts.")
    ] = DEFAULT_CONTRACTS_DIR,
    gold_sql: Annotated[
        Path, typer.Option("--gold-sql", help="Directory containing Gold SQL models.")
    ] = DEFAULT_GOLD_SQL_DIR,
    reports_dir: Annotated[
        Path, typer.Option("--reports-dir", help="Quality report output directory.")
    ] = DEFAULT_REPORTS_DIR,
    sample_limit: Annotated[
        int, typer.Option("--sample-limit", help="Failed sample rows to keep per check.")
    ] = 5,
    incremental: Annotated[
        bool,
        typer.Option(
            "--incremental",
            help="Ingest only Landing partitions newer than stored watermarks.",
        ),
    ] = False,
) -> None:
    """Run ingest -> transform -> gold -> quality via the optional Dagster job."""
    if importlib.util.find_spec("dagster") is None:
        console.print(
            Text(
                "Dagster is not installed. Install orchestration extras: "
                "pip install -e '.[orchestration]'",
                style="red",
            )
        )
        raise typer.Exit(code=1)
    from datapulse.orchestration.dagster_job import (
        render_dagster_outcome,
        run_dagster_pipeline,
    )

    outcome = run_dagster_pipeline(
        raw_dir=raw,
        store_dir=store,
        db_path=db,
        contracts_dir=contracts,
        gold_sql_dir=gold_sql,
        reports_dir=reports_dir,
        sample_limit=sample_limit,
        incremental=incremental,
    )
    render_dagster_outcome(console, outcome)
    if not outcome.success:
        raise typer.Exit(code=1)


@app.command()
def dashboard(
    db: Annotated[
        Path, typer.Option("--db", help="DuckDB warehouse file.")
    ] = DEFAULT_DB_PATH,
    quality_report: Annotated[
        Path,
        typer.Option(
            "--quality-report", help="Path to the latest quality_report.json"
        ),
    ] = DEFAULT_REPORTS_DIR / "quality_report.json",
    port: Annotated[int, typer.Option(help="Streamlit server port.")] = 8501,
) -> None:
    """Launch the Streamlit dashboard for Gold metrics and quality status."""
    if importlib.util.find_spec("streamlit") is None:
        console.print(
            "[red]Streamlit is not installed.[/red] "
            "Install dashboard extras: pip install -e '.[dashboard]'"
        )
        raise typer.Exit(code=1)
    if not db.exists():
        console.print(
            f"[red]Warehouse database not found:[/red] {db}. "
            "Run ingest, transform, and gold first."
        )
        raise typer.Exit(code=1)

    app_path = Path(__file__).resolve().parent / "dashboard" / "app.py"
    env = os.environ.copy()
    env["DATAPULSE_DB"] = str(db.resolve())
    env["DATAPULSE_QUALITY_REPORT"] = str(quality_report.resolve())
    cmd = [
        sys.executable,
        "-m",
        "streamlit",
        "run",
        str(app_path),
        "--server.port",
        str(port),
        "--server.headless",
        "true",
    ]
    console.print(
        f"[bold green]Starting dashboard[/bold green] on "
        f"[cyan]http://localhost:{port}[/cyan] (Ctrl+C to stop)"
    )
    subprocess.run(cmd, env=env, check=False)


if __name__ == "__main__":
    app()
