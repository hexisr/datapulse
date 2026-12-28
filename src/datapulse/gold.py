"""Silver -> Gold metric marts with full and incremental materialisation.

Each Gold table is defined by a standalone SQL file under ``sql/gold``.  A full
build writes one Parquet partition per business date (``cohort_date`` for the
retention mart).  An incremental build consumes ``ops.pending_changes`` written
by transform and rewrites only the affected business-date partitions.  The raw
metric SQL remains the single source of truth; the incremental path injects a
date predicate into the Silver source references so each model computes the
same rows for the affected dates as a full rebuild would.

The retention mart has global dependencies (first paid date per user and the
maximum paid date that bounds observable D0-D7 offsets).  It is therefore
recomputed from SQL on each order change and compared cohort by cohort before
only the changed cohort partitions are written.
"""

from __future__ import annotations

import os
import shutil
import uuid
from datetime import date
from pathlib import Path
from typing import Any

import duckdb

from datapulse.changes import (
    FULL_REBUILD_MARKER,
    STAGE_GOLD,
    clear_pending_changes,
    has_full_rebuild,
    read_pending_changes,
    record_stage_mode,
)
from datapulse.db import (
    GOLD_MODELS,
    connect,
    register_gold_views,
    register_silver_views,
    sql_literal,
)

_PARTITION_COLUMNS: dict[str, str] = {
    "daily_metrics": "date",
    "funnel_daily": "date",
    "retention_cohort": "cohort_date",
    "hourly_metrics": "date",
}

def _load_sql_models(sql_dir: Path) -> dict[str, str]:
    sql_root = Path(sql_dir)
    sql_texts: dict[str, str] = {}
    for name in GOLD_MODELS:
        path = sql_root / f"{name}.sql"
        if not path.is_file():
            raise FileNotFoundError(f"missing Gold SQL model: {path}")
        sql_texts[name] = path.read_text(encoding="utf-8").strip().rstrip(";")
    return sql_texts


def _parquet_path(path: Path) -> str:
    return path.resolve().as_posix()


def _copy_to_parquet(
    conn: duckdb.DuckDBPyConnection, select_sql: str, target: Path
) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    conn.execute(
        f"COPY ({select_sql}) TO '{_parquet_path(target)}' "
        "(FORMAT PARQUET, COMPRESSION ZSTD)"
    )


def _scalar(conn: duckdb.DuckDBPyConnection, sql: str) -> int:
    return int(conn.execute(sql).fetchone()[0])


def _date_predicate(column: str, dates: set[date]) -> str:
    if not dates:
        return "FALSE"
    values = ", ".join(
        f"DATE '{value.isoformat()}'" for value in sorted(dates)
    )
    return f"{column} IN ({values})"


def _inject_filter(
    sql: str,
    model: str,
    relation: str,
    predicate: str,
    alias: str,
) -> str:
    needle = f"FROM {relation}"
    if needle not in sql:
        raise ValueError(
            f"Gold model {model!r} no longer reads {relation!r} via '{needle}'; "
            "update the incremental filter definition before using --incremental"
        )
    replacement = (
        f"FROM (SELECT * FROM {relation} WHERE {predicate}) AS {alias}"
    )
    return sql.replace(needle, replacement)


def _incremental_sql(model: str, sql: str, dates: set[date]) -> str:
    if model == "daily_metrics":
        sql = _inject_filter(
            sql,
            model,
            "silver.events",
            _date_predicate("event_date", dates),
            "_inc_events",
        )
        order_predicate = (
            f"({_date_predicate('paid_date', dates)} OR "
            f"{_date_predicate('order_date', dates)})"
        )
        return _inject_filter(
            sql, model, "silver.orders", order_predicate, "_inc_orders"
        )
    if model == "funnel_daily":
        return _inject_filter(
            sql,
            model,
            "silver.events",
            _date_predicate("event_date", dates),
            "_inc_events",
        )
    if model == "hourly_metrics":
        sql = _inject_filter(
            sql,
            model,
            "silver.events",
            _date_predicate("event_date", dates),
            "_inc_events",
        )
        return _inject_filter(
            sql,
            model,
            "silver.orders",
            _date_predicate("paid_date", dates),
            "_inc_orders",
        )
    raise ValueError(f"model {model!r} does not support date-filtered refresh")


def _summarize_gold(
    conn: duckdb.DuckDBPyConnection,
    *,
    mode: str,
    noop: bool,
    rewritten: dict[str, list[str]],
) -> dict[str, Any]:
    row_counts: dict[str, int] = {}
    for name in GOLD_MODELS:
        row_counts[name] = _scalar(conn, f"SELECT COUNT(*) FROM gold.{name}")

    totals = conn.execute(
        """
        SELECT
            COALESCE(SUM(gmv_cents), 0)::BIGINT,
            COALESCE(SUM(paid_orders), 0)::BIGINT,
            MIN(date),
            MAX(date)
        FROM gold.daily_metrics
        """
    ).fetchone()
    return {
        "row_counts": row_counts,
        "gmv_cents": int(totals[0]),
        "paid_orders": int(totals[1]),
        "min_date": totals[2].isoformat() if totals[2] is not None else None,
        "max_date": totals[3].isoformat() if totals[3] is not None else None,
        "mode": mode,
        "noop": noop,
        "rewritten_partitions": {
            name: sorted(rewritten.get(name, [])) for name in GOLD_MODELS
        },
    }


def _partitioned_gold_ready(store: Path) -> bool:
    gold = store / "gold"
    return all(
        any((gold / name).glob("*/part-00000.parquet")) for name in GOLD_MODELS
    )


def _legacy_gold_ready(store: Path) -> bool:
    gold = store / "gold"
    return all((gold / f"{name}.parquet").is_file() for name in GOLD_MODELS)


def _build_gold_full(
    store_dir: Path, db_path: Path, sql_texts: dict[str, str]
) -> dict[str, Any]:
    store = Path(store_dir)
    gold_dir = store / "gold"
    if gold_dir.exists():
        shutil.rmtree(gold_dir)
    gold_dir.mkdir(parents=True, exist_ok=True)

    conn = connect(db_path)
    try:
        register_silver_views(conn, store)
        rewritten: dict[str, list[str]] = {}
        for name in GOLD_MODELS:
            table = f"_gold_full_{name}"
            conn.execute(f"CREATE OR REPLACE TEMP TABLE {table} AS {sql_texts[name]}")
            column = _PARTITION_COLUMNS[name]
            values = [
                row[0]
                for row in conn.execute(
                    f"SELECT DISTINCT {column} FROM {table} "
                    f"WHERE {column} IS NOT NULL ORDER BY 1"
                ).fetchall()
            ]
            for value in values:
                _copy_to_parquet(
                    conn,
                    f"SELECT * FROM {table} WHERE {column} = {sql_literal(value)}",
                    gold_dir / name / value.isoformat() / "part-00000.parquet",
                )
            _copy_to_parquet(
                conn,
                f"SELECT * FROM {table} WHERE FALSE",
                gold_dir / name / "_empty" / "part-00000.parquet",
            )
            rewritten[name] = [value.isoformat() for value in values]
        register_gold_views(conn, store)
        summary = _summarize_gold(
            conn, mode="full", noop=False, rewritten=rewritten
        )
        clear_pending_changes(conn, STAGE_GOLD)
        record_stage_mode(conn, "gold", "full")
        return summary
    finally:
        conn.close()


def _commit_gold_staging(
    staging_dir: Path,
    gold_dir: Path,
    backup_dir: Path,
    deletions: list[Path],
) -> None:
    moved_out: list[tuple[Path, Path]] = []
    moved_in: list[Path] = []
    try:
        for staged in sorted(staging_dir.rglob("*.parquet")):
            rel = staged.relative_to(staging_dir)
            target = gold_dir / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.exists():
                backup = backup_dir / rel
                backup.parent.mkdir(parents=True, exist_ok=True)
                os.replace(target, backup)
                moved_out.append((target, backup))
            os.replace(staged, target)
            moved_in.append(target)
        for rel in deletions:
            target = gold_dir / rel
            if not target.exists():
                continue
            backup = backup_dir / rel
            backup.parent.mkdir(parents=True, exist_ok=True)
            os.replace(target, backup)
            moved_out.append((target, backup))
    except Exception:
        for target in reversed(moved_in):
            if target.exists():
                target.unlink()
        for target, backup in reversed(moved_out):
            if backup.exists():
                if target.exists():
                    if target.is_dir():
                        shutil.rmtree(target, ignore_errors=True)
                    else:
                        target.unlink()
                target.parent.mkdir(parents=True, exist_ok=True)
                os.replace(backup, target)
        raise
    finally:
        if backup_dir.exists():
            shutil.rmtree(backup_dir, ignore_errors=True)


def _retention_changed_cohorts(
    conn: duckdb.DuckDBPyConnection,
    table: str,
    gold_dir: Path,
) -> tuple[list[date], set[date]]:
    new_cohorts = {
        row[0]
        for row in conn.execute(
            f"SELECT DISTINCT cohort_date FROM {table} "
            "WHERE cohort_date IS NOT NULL"
        ).fetchall()
    }
    existing_cohorts: set[date] = set()
    for path in (gold_dir / "retention_cohort").glob("*/part-00000.parquet"):
        if path.parent.name == "_empty":
            continue
        try:
            existing_cohorts.add(date.fromisoformat(path.parent.name))
        except ValueError:
            continue

    changed: list[date] = []
    for cohort in sorted(new_cohorts):
        new_rows = conn.execute(
            f"SELECT * FROM {table} WHERE cohort_date = DATE '{cohort.isoformat()}' "
            "ORDER BY day_number"
        ).fetchall()
        existing_path = (
            gold_dir
            / "retention_cohort"
            / cohort.isoformat()
            / "part-00000.parquet"
        )
        if existing_path.is_file():
            old_rows = conn.execute(
                "SELECT * FROM read_parquet("
                f"{sql_literal(_parquet_path(existing_path))}) ORDER BY day_number"
            ).fetchall()
            if old_rows == new_rows:
                continue
        changed.append(cohort)
    return changed, existing_cohorts - new_cohorts


def _build_gold_incremental_changes(
    store: Path,
    db_path: Path,
    sql_texts: dict[str, str],
    date_sets: dict[str, set[date]],
    *,
    retention_full: bool,
) -> dict[str, Any]:
    stage = store / f".gold_staging_{uuid.uuid4().hex[:8]}"
    backup = store / f".gold_backup_{uuid.uuid4().hex[:8]}"
    stage.mkdir(parents=True, exist_ok=True)
    gold_dir = store / "gold"
    conn = connect(db_path)
    try:
        register_silver_views(conn, store)
        rewritten: dict[str, list[str]] = {}
        deletions: list[Path] = []

        for name in ("daily_metrics", "funnel_daily", "hourly_metrics"):
            dates = date_sets[name]
            if not dates:
                continue
            sql = _incremental_sql(name, sql_texts[name], dates)
            table = f"_gold_inc_{name}"
            conn.execute(f"CREATE OR REPLACE TEMP TABLE {table} AS {sql}")
            present = {
                row[0]
                for row in conn.execute(
                    f"SELECT DISTINCT date FROM {table} WHERE date IS NOT NULL"
                ).fetchall()
            }
            rewritten[name] = []
            for value in sorted(dates):
                if value in present:
                    _copy_to_parquet(
                        conn,
                        f"SELECT * FROM {table} "
                        f"WHERE date = DATE '{value.isoformat()}'",
                        stage / name / value.isoformat() / "part-00000.parquet",
                    )
                    rewritten[name].append(value.isoformat())
                else:
                    deletions.append(Path(name) / value.isoformat())

        if retention_full:
            name = "retention_cohort"
            table = f"_gold_inc_{name}"
            conn.execute(f"CREATE OR REPLACE TEMP TABLE {table} AS {sql_texts[name]}")
            cohorts, stale_cohorts = _retention_changed_cohorts(
                conn, table, gold_dir
            )
            rewritten[name] = []
            for cohort in cohorts:
                _copy_to_parquet(
                    conn,
                    f"SELECT * FROM {table} "
                    f"WHERE cohort_date = DATE '{cohort.isoformat()}'",
                    stage / name / cohort.isoformat() / "part-00000.parquet",
                )
                rewritten[name].append(cohort.isoformat())
            for cohort in sorted(stale_cohorts):
                deletions.append(Path(name) / cohort.isoformat())

        _commit_gold_staging(stage, gold_dir, backup, deletions)
        register_gold_views(conn, store)
        clear_pending_changes(conn, STAGE_GOLD)
        record_stage_mode(conn, "gold", "incremental")
        return _summarize_gold(
            conn, mode="incremental", noop=False, rewritten=rewritten
        )
    finally:
        if stage.exists():
            shutil.rmtree(stage, ignore_errors=True)
        if backup.exists():
            shutil.rmtree(backup, ignore_errors=True)
        conn.close()


def _build_gold_incremental(
    store_dir: Path, db_path: Path, sql_texts: dict[str, str]
) -> dict[str, Any]:
    store = Path(store_dir)
    conn = connect(db_path)
    try:
        pending = read_pending_changes(conn, STAGE_GOLD)
        if not pending:
            if not (_partitioned_gold_ready(store) or _legacy_gold_ready(store)):
                raise FileNotFoundError(
                    "no pending Gold changes and Gold store is not initialized under "
                    f"{store / 'gold'}. Run `datapulse gold` first."
                )
            register_silver_views(conn, store)
            register_gold_views(conn, store)
            record_stage_mode(conn, "gold", "incremental")
            return _summarize_gold(
                conn, mode="incremental", noop=True, rewritten={}
            )
    finally:
        conn.close()

    if has_full_rebuild(pending) or not _partitioned_gold_ready(store):
        return _build_gold_full(store_dir, db_path, sql_texts)

    date_sets: dict[str, set[date]] = {name: set() for name in GOLD_MODELS}
    retention_full = False
    for dataset, value in pending:
        if dataset == "retention_cohort":
            retention_full = True
            continue
        if dataset not in date_sets or value == FULL_REBUILD_MARKER:
            return _build_gold_full(store_dir, db_path, sql_texts)
        date_sets[dataset].add(date.fromisoformat(value))

    return _build_gold_incremental_changes(
        store,
        Path(db_path),
        sql_texts,
        date_sets,
        retention_full=retention_full,
    )


def build_gold(
    store_dir: Path,
    db_path: Path,
    sql_dir: Path,
    *,
    incremental: bool = False,
) -> dict[str, Any]:
    """Rebuild Gold marts from Silver and return row counts and headline totals.

    ``incremental=False`` (the default) performs the original full rebuild.
    ``incremental=True`` consumes pending Silver changes and refreshes only the
    affected business-date / cohort partitions, or is a no-op when nothing is
    pending.
    """
    sql_texts = _load_sql_models(sql_dir)
    if incremental:
        return _build_gold_incremental(store_dir, db_path, sql_texts)
    return _build_gold_full(store_dir, db_path, sql_texts)


__all__ = ["GOLD_MODELS", "build_gold"]
