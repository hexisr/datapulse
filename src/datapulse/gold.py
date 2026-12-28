"""Silver -> Gold metric marts.

Each Gold table is defined by a standalone SQL file under ``sql/gold`` and is
materialised to Parquet. The DuckDB views ``gold.*`` are always rebuilt from
Silver, so Gold can be recomputed independently of the upstream full rebuild.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

from datapulse.db import connect, create_parquet_view, register_silver_views

GOLD_MODELS: tuple[str, ...] = (
    "daily_metrics",
    "funnel_daily",
    "retention_cohort",
    "hourly_metrics",
)


def build_gold(
    store_dir: Path,
    db_path: Path,
    sql_dir: Path,
) -> dict[str, Any]:
    """Rebuild Gold marts from Silver and return row counts and headline totals."""
    sql_root = Path(sql_dir)
    sql_texts: dict[str, str] = {}
    for name in GOLD_MODELS:
        path = sql_root / f"{name}.sql"
        if not path.is_file():
            raise FileNotFoundError(f"missing Gold SQL model: {path}")
        sql_texts[name] = path.read_text(encoding="utf-8").strip().rstrip(";")

    store = Path(store_dir)
    gold_dir = store / "gold"
    if gold_dir.exists():
        shutil.rmtree(gold_dir)
    gold_dir.mkdir(parents=True, exist_ok=True)

    conn = connect(db_path)
    try:
        register_silver_views(conn, store)
        row_counts: dict[str, int] = {}
        for name in GOLD_MODELS:
            target = (gold_dir / f"{name}.parquet").resolve().as_posix()
            conn.execute(
                f"COPY ({sql_texts[name]}) TO '{target}' "
                "(FORMAT PARQUET, COMPRESSION ZSTD)"
            )
            create_parquet_view(conn, f"gold.{name}", target)
            row_counts[name] = int(
                conn.execute(f"SELECT COUNT(*) FROM gold.{name}").fetchone()[0]
            )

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
        }
    finally:
        conn.close()
