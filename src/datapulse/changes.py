"""Pending incremental work between pipeline stages (``ops.pending_changes``).

Incremental execution is change-driven:

* ``ingest`` records the Landing partitions it added or replaced for the
  ``transform`` stage (or ``*`` when a full rebuild is required).
* ``transform`` consumes those rows, rewrites only affected Silver
  partitions, and records the affected business dates (or ``*`` for the
  globally dependent retention mart) for the ``gold`` stage.
* ``gold`` consumes its rows and rewrites only affected Gold partitions.

The log lives in ``warehouse.duckdb`` so it survives directory rebuilds.  Rows
are only cleared after the consuming stage has committed its outputs.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterable, Mapping
from pathlib import Path

import duckdb

from datapulse.db import connect

STAGE_TRANSFORM = "transform"
STAGE_GOLD = "gold"
FULL_REBUILD_MARKER = "*"

_PENDING_CHANGES_DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.pending_changes (
    stage VARCHAR NOT NULL CHECK (stage IN ('transform', 'gold')),
    dataset VARCHAR NOT NULL,
    partition_value VARCHAR NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (stage, dataset, partition_value)
);
"""

_STAGE_MODES_DDL = """
CREATE SCHEMA IF NOT EXISTS ops;
CREATE TABLE IF NOT EXISTS ops.stage_modes (
    stage VARCHAR PRIMARY KEY CHECK (stage IN ('ingest', 'transform', 'gold')),
    mode VARCHAR NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
"""


def ensure_pending_changes_table(conn: duckdb.DuckDBPyConnection) -> None:
    """Create ``ops.pending_changes`` if it does not exist yet."""
    conn.execute(_PENDING_CHANGES_DDL)


def _table_exists(conn: duckdb.DuckDBPyConnection) -> bool:
    count = conn.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_schema = 'ops' AND table_name = 'pending_changes'
        """
    ).fetchone()[0]
    return int(count) > 0


def record_stage_mode(
    conn: duckdb.DuckDBPyConnection,
    stage: str,
    mode: str,
    recorded_at: dt.datetime | None = None,
) -> None:
    """Persist the most recent successful mode for a pipeline stage.

    The CLI uses this to decide whether calling ``transform``/``gold`` without
    flags should follow the last incremental ingest (and be a no-op when there
    is no pending work) or keep the legacy full-rebuild behaviour after a full
    ingest.
    """
    conn.execute(_STAGE_MODES_DDL)
    timestamp = (recorded_at or dt.datetime.now(dt.UTC)).astimezone(dt.UTC)
    conn.execute(
        """
        INSERT INTO ops.stage_modes (stage, mode, updated_at)
        VALUES (?, ?, ?)
        ON CONFLICT (stage) DO UPDATE SET
            mode = EXCLUDED.mode,
            updated_at = EXCLUDED.updated_at
        """,
        [stage, mode, timestamp],
    )


def read_stage_mode(conn: duckdb.DuckDBPyConnection, stage: str) -> str | None:
    """Return the last recorded mode for a stage, if the table exists."""
    exists = conn.execute(
        """
        SELECT COUNT(*)
        FROM information_schema.tables
        WHERE table_schema = 'ops' AND table_name = 'stage_modes'
        """
    ).fetchone()[0]
    if int(exists) == 0:
        return None
    row = conn.execute(
        "SELECT mode FROM ops.stage_modes WHERE stage = ?", [stage]
    ).fetchone()
    return str(row[0]) if row is not None else None


def read_stage_mode_from_db(db_path: Path, stage: str) -> str | None:
    """Read the last recorded mode without creating the database file."""
    path = Path(db_path)
    if not path.is_file():
        return None
    conn = connect(path)
    try:
        return read_stage_mode(conn, stage)
    finally:
        conn.close()


def record_pending_changes(
    conn: duckdb.DuckDBPyConnection,
    stage: str,
    changes: Mapping[str, Iterable[str]],
    recorded_at: dt.datetime | None = None,
) -> None:
    """Upsert pending ``(dataset, partition_value)`` work for a stage."""
    rows = [
        (stage, dataset, str(value))
        for dataset, values in changes.items()
        for value in values
    ]
    if not rows:
        return
    ensure_pending_changes_table(conn)
    timestamp = (recorded_at or dt.datetime.now(dt.UTC)).astimezone(dt.UTC)
    for dataset, value in {(row[1], row[2]) for row in rows}:
        conn.execute(
            """
            INSERT INTO ops.pending_changes (
                stage, dataset, partition_value, recorded_at
            ) VALUES (?, ?, ?, ?)
            ON CONFLICT (stage, dataset, partition_value) DO UPDATE SET
                recorded_at = EXCLUDED.recorded_at
            """,
            [stage, dataset, value, timestamp],
        )


def record_full_rebuild_pending(
    conn: duckdb.DuckDBPyConnection,
    stage: str,
    recorded_at: dt.datetime | None = None,
) -> None:
    """Mark a whole stage as requiring a full rebuild."""
    record_pending_changes(
        conn,
        stage,
        {FULL_REBUILD_MARKER: (FULL_REBUILD_MARKER,)},
        recorded_at=recorded_at,
    )


def read_pending_changes(
    conn: duckdb.DuckDBPyConnection, stage: str
) -> list[tuple[str, str]]:
    """Return pending ``(dataset, partition_value)`` rows for one stage."""
    if not _table_exists(conn):
        return []
    rows = conn.execute(
        """
        SELECT dataset, partition_value
        FROM ops.pending_changes
        WHERE stage = ?
        ORDER BY dataset, partition_value
        """,
        [stage],
    ).fetchall()
    return [(str(dataset), str(value)) for dataset, value in rows]


def read_pending_changes_from_db(
    db_path: Path, stage: str
) -> list[tuple[str, str]]:
    """Read pending rows without creating or mutating the database file."""
    path = Path(db_path)
    if not path.is_file():
        return []
    conn = connect(path)
    try:
        return read_pending_changes(conn, stage)
    finally:
        conn.close()


def has_full_rebuild(rows: Iterable[tuple[str, str]]) -> bool:
    """Whether pending rows contain the global full-rebuild marker."""
    return any(
        dataset == FULL_REBUILD_MARKER and value == FULL_REBUILD_MARKER
        for dataset, value in rows
    )


def clear_pending_changes(
    conn: duckdb.DuckDBPyConnection,
    stage: str,
    *,
    dataset: str | None = None,
) -> None:
    """Delete pending rows already consumed by a successful stage."""
    if not _table_exists(conn):
        return
    if dataset is None:
        conn.execute("DELETE FROM ops.pending_changes WHERE stage = ?", [stage])
    else:
        conn.execute(
            "DELETE FROM ops.pending_changes WHERE stage = ? AND dataset = ?",
            [stage, dataset],
        )
