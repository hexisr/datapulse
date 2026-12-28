"""Reproducible scale benchmarks for the DataPulse pipeline.

The benchmark generates synthetic data at a requested event volume in a fresh
temporary directory, then measures the real wall-clock time, sampled peak
process memory and on-disk footprint of:

    generate -> ingest -> transform -> gold -> quality

``ingest``/``transform``/``gold``/``quality`` are executed through the same
``datapulse.runs`` stage runners used by ``datapulse run`` (sharing one
``run_id`` and writing ``ops.pipeline_runs``); no CLI subprocess is spawned.
This keeps per-stage memory sampling possible while measuring the same pipeline
code path. This module is intentionally separate from ``cli.py`` so benchmark
tooling can evolve without changing the production command surface.
"""

from __future__ import annotations

import argparse
import gc
import json
import math
import os
import platform
import shlex
import shutil
import statistics
import sys
import tempfile
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from datapulse import __version__
from datapulse.db import connect
from datapulse.generate import GeneratorConfig, generate_dataset
from datapulse.runs import (
    StageRunResult,
    generate_run_id,
    run_gold_stage,
    run_ingest_stage,
    run_quality_stage,
    run_transform_stage,
)

try:
    import psutil
except ImportError:  # pragma: no cover - psutil is optional and installed in CI/dev
    psutil = None

REPO_ROOT = Path(__file__).resolve().parents[2]
CONTRACTS_DIR = REPO_ROOT / "contracts"
GOLD_SQL_DIR = REPO_ROOT / "sql" / "gold"

# Expected valid events per simulated session in datapulse.generate._generate_day.
# Each guard is "if rng.random() >= threshold: continue", so the probability of
# reaching the next stage is the threshold itself:
#   page views: 1 + 0.35
#   product_view: 0.72 * (0.65*1 + 0.25*2 + 0.10*3)
#   add_to_cart: 0.72 * 0.33
#   checkout_started: 0.72 * 0.33 * 0.38
#   order_paid: 0.72 * 0.33 * 0.38 * 0.62 * 0.88
EXPECTED_EVENTS_PER_SESSION = 2.7711491328

# Conservative preflight planning factor (bytes of workspace per target event).
# Measured workspace is ~298 bytes/event at 1M events (283.74 MiB for ~1.01M raw
# rows), so 400 bytes/event leaves ~30% headroom for staging and larger runs.
# See docs/BENCHMARKS.md for the measured footprint at each scale.
WORKSPACE_BYTES_PER_EVENT = 400

DEFAULT_TARGET_EVENTS = 100_000
DEFAULT_DAYS = 30
DEFAULT_USERS = 20_000
DEFAULT_PRODUCTS = 5_000
DEFAULT_SEED = 42
DEFAULT_END_DATE = date(2026, 12, 28)
DEFAULT_DUPLICATE_RATE = 0.01
DEFAULT_LATE_RATE = 0.01
DEFAULT_BAD_RATE = 0.002


def plan_sessions_per_day(
    target_events: int,
    days: int,
    *,
    explicit_sessions_per_day: int | None = None,
    events_per_session: float = EXPECTED_EVENTS_PER_SESSION,
) -> int:
    """Return sessions per day needed to approach ``target_events`` valid events.

    When ``explicit_sessions_per_day`` is provided it wins; otherwise the count
    is derived from the generator's expected events-per-session ratio. The
    resulting actual event count is still subject to random sampling and is
    recorded from the manifest by the benchmark.
    """
    if days < 1:
        raise ValueError("days must be at least 1")
    if explicit_sessions_per_day is not None:
        if explicit_sessions_per_day < 1:
            raise ValueError("sessions_per_day must be at least 1")
        return explicit_sessions_per_day
    if target_events < 1:
        raise ValueError("target_events must be at least 1")
    if events_per_session <= 0:
        raise ValueError("events_per_session must be positive")
    return max(1, math.ceil(target_events / (days * events_per_session)))


def default_label(target_events: int) -> str:
    """Return a short human-friendly label such as ``100k``, ``1m`` or ``10m``."""
    if target_events >= 1_000_000 and target_events % 1_000_000 == 0:
        return f"{target_events // 1_000_000}m"
    if target_events >= 1_000 and target_events % 1_000 == 0:
        return f"{target_events // 1_000}k"
    return str(target_events)


def estimate_workspace_bytes(target_events: int) -> int:
    """Conservatively estimate the temporary workspace needed for a benchmark."""
    if target_events < 1:
        raise ValueError("target_events must be at least 1")
    return max(64 * 1024 * 1024, int(target_events * WORKSPACE_BYTES_PER_EVENT))


def format_bytes(value: int | float | None) -> str:
    """Format a byte count using binary units; ``None`` becomes ``n/a``."""
    if value is None:
        return "n/a"
    size = float(value)
    units = ("B", "KiB", "MiB", "GiB", "TiB")
    index = 0
    while size >= 1024 and index < len(units) - 1:
        size /= 1024
        index += 1
    return f"{size:.2f} {units[index]}"


def format_duration_ms(value: int | float | None) -> str:
    """Format milliseconds as seconds with millisecond precision."""
    if value is None:
        return "n/a"
    return f"{float(value) / 1000:.3f}"


def directory_size(path: Path | str) -> int:
    """Return the total byte size of files below ``path`` (0 when absent)."""
    root = Path(path)
    try:
        if not root.exists():
            return 0
        if root.is_file():
            return int(root.stat().st_size)
    except OSError:
        return 0
    total = 0
    for child in root.rglob("*"):
        try:
            if child.is_file():
                total += int(child.stat().st_size)
        except OSError:
            continue
    return total


def parquet_stats(path: Path | str) -> dict[str, int]:
    """Aggregate Parquet file count, row count and compressed bytes under a path."""
    root = Path(path)
    if not root.exists():
        return {"files": 0, "rows": 0, "bytes": 0}
    files = [root] if root.is_file() else sorted(root.rglob("*.parquet"))
    file_count = 0
    rows = 0
    total_bytes = 0
    for item in files:
        if item.suffix.lower() != ".parquet" or not item.is_file():
            continue
        try:
            metadata = pq.read_metadata(str(item))
            rows += int(metadata.num_rows)
            total_bytes += int(item.stat().st_size)
            file_count += 1
        except OSError:
            continue
    return {"files": file_count, "rows": rows, "bytes": total_bytes}


def summarize_stage_timings(runs: list[dict[str, Any]]) -> dict[str, Any]:
    """Summarize stage durations and peak RSS across repeated benchmark runs."""
    samples: dict[str, dict[str, list[int]]] = {}
    for run in runs:
        for stage in run.get("stages") or []:
            name = str(stage.get("stage"))
            bucket = samples.setdefault(name, {"duration_ms": [], "peak_rss_bytes": []})
            duration = stage.get("duration_ms")
            if duration is not None:
                bucket["duration_ms"].append(int(duration))
            peak = stage.get("peak_rss_bytes")
            if peak is not None:
                bucket["peak_rss_bytes"].append(int(peak))

    summary: dict[str, Any] = {}
    for name, bucket in samples.items():
        durations = sorted(bucket["duration_ms"])
        peaks = sorted(bucket["peak_rss_bytes"])
        summary[name] = {
            "samples": len(durations),
            "duration_ms_min": durations[0] if durations else None,
            "duration_ms_median": (
                statistics.median(durations) if durations else None
            ),
            "duration_ms_max": durations[-1] if durations else None,
            "peak_rss_bytes_max": peaks[-1] if peaks else None,
        }
    return summary


def extract_stage_rows(
    stage: str, summary: dict[str, Any] | None
) -> dict[str, Any]:
    """Select the key row-count metrics for a stage's stored summary."""
    values = summary or {}
    if stage == "ingest":
        keys = (
            "event_raw_rows",
            "order_raw_rows",
            "parse_errors",
            "users",
            "products",
        )
        return {key: values.get(key) for key in keys}
    if stage == "transform":
        keys = (
            "events",
            "events_late",
            "orders",
            "users",
            "products",
            "quarantine_events",
            "quarantine_orders",
            "events_quarantine_duplicates",
            "events_quarantine_parse_errors",
            "events_quarantine_invalid",
            "orders_quarantine_duplicates",
            "orders_quarantine_parse_errors",
            "orders_quarantine_invalid",
        )
        return {key: values.get(key) for key in keys}
    if stage == "gold":
        keys = (
            "row_counts",
            "gmv_cents",
            "paid_orders",
            "min_date",
            "max_date",
        )
        return {key: values.get(key) for key in keys}
    if stage == "quality":
        keys = (
            "status",
            "datasets",
            "checks",
            "checks_passed",
            "checks_failed",
            "failed_errors",
            "failed_warnings",
        )
        return {key: values.get(key) for key in keys}
    return {}


def dataset_summary(
    manifest: dict[str, Any], sessions_per_day: int, target_events: int
) -> dict[str, Any]:
    """Build a compact dataset description from a generator manifest."""
    events = manifest["events"]
    orders = manifest["orders"]
    days = int(manifest["days"])
    total_sessions = days * sessions_per_day
    valid_events = int(events["valid_events"])
    return {
        "target_events": target_events,
        "start_date": manifest["start_date"],
        "end_date": manifest["end_date"],
        "days": days,
        "sessions_per_day": sessions_per_day,
        "sessions_total": total_sessions,
        "actual_valid_events": valid_events,
        "actual_event_rows_raw": int(events["total_raw_rows"]),
        "actual_events_per_session": (
            round(valid_events / total_sessions, 6) if total_sessions else None
        ),
        "event_late_events": int(events["late_events"]),
        "event_duplicate_rows": int(events["duplicate_rows"]),
        "event_bad_rows": int(events["total_bad_rows"]),
        "event_bad_rows_by_type": dict(events["bad_rows"]),
        "event_partitions": int(events["partitions"]),
        "order_clean_rows": int(orders["clean_rows"]),
        "order_paid_rows": int(orders["paid_rows"]),
        "order_cancelled_rows": int(orders["cancelled_rows"]),
        "order_duplicate_rows": int(orders["duplicate_rows"]),
        "order_bad_rows": int(orders["total_bad_rows"]),
        "order_bad_rows_by_type": dict(orders["bad_rows"]),
        "order_rows_raw": int(orders["total_raw_rows"]),
        "order_partitions": int(orders["partitions"]),
        "dimensions": dict(manifest["dimensions"]),
    }


@dataclass(frozen=True)
class BenchmarkConfig:
    """Configuration for one reproducible benchmark invocation."""

    target_events: int = DEFAULT_TARGET_EVENTS
    days: int = DEFAULT_DAYS
    sessions_per_day: int | None = None
    users: int = DEFAULT_USERS
    products: int = DEFAULT_PRODUCTS
    seed: int = DEFAULT_SEED
    end_date: date = DEFAULT_END_DATE
    duplicate_rate: float = DEFAULT_DUPLICATE_RATE
    late_rate: float = DEFAULT_LATE_RATE
    bad_rate: float = DEFAULT_BAD_RATE
    repeats: int = 1
    sample_interval_ms: int = 50
    sample_limit: int = 5
    label: str | None = None
    workdir_parent: Path | None = None
    keep_workdir: bool = False
    json_out: Path | None = None
    markdown_out: Path | None = None

    def __post_init__(self) -> None:
        if self.target_events < 1:
            raise ValueError("target_events must be at least 1")
        if self.days < 1 or self.days > 366:
            raise ValueError("days must be between 1 and 366")
        if self.sessions_per_day is not None and self.sessions_per_day < 1:
            raise ValueError("sessions_per_day must be at least 1")
        if self.users < 1:
            raise ValueError("users must be at least 1")
        if self.products < 1:
            raise ValueError("products must be at least 1")
        for name in ("duplicate_rate", "late_rate", "bad_rate"):
            value = getattr(self, name)
            if not 0.0 <= value <= 1.0:
                raise ValueError(f"{name} must be between 0 and 1")
        if self.repeats < 1:
            raise ValueError("repeats must be at least 1")
        if self.sample_interval_ms < 1:
            raise ValueError("sample_interval_ms must be at least 1")
        if self.sample_limit < 0:
            raise ValueError("sample_limit must be at least 0")

    @property
    def resolved_label(self) -> str:
        return self.label or default_label(self.target_events)

    @property
    def resolved_workdir_parent(self) -> Path:
        if self.workdir_parent is not None:
            return Path(self.workdir_parent)
        return Path(tempfile.gettempdir())


class RssSampler:
    """Sample current-process RSS on a background thread to approximate peaks."""

    def __init__(self, interval_ms: int = 50) -> None:
        if interval_ms < 1:
            raise ValueError("interval_ms must be at least 1")
        self._interval_s = interval_ms / 1000.0
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._current_peak = self._current_rss()
        self._overall_peak = self._current_peak
        self._baseline = self._current_peak
        self._stage_start: dict[str, int] = {}
        self._stage_peaks: dict[str, int] = {}

    @staticmethod
    def _current_rss() -> int:
        if psutil is None:
            return 0
        return int(psutil.Process().memory_info().rss)

    def start(self) -> None:
        if psutil is None:
            return
        self._thread = threading.Thread(
            target=self._run, name="datapulse-rss-sampler", daemon=True
        )
        self._thread.start()

    def _run(self) -> None:
        proc = psutil.Process()
        while not self._stop.wait(self._interval_s):
            try:
                rss = int(proc.memory_info().rss)
            except psutil.Error:
                continue
            with self._lock:
                self._overall_peak = max(self._overall_peak, rss)
                self._current_peak = max(self._current_peak, rss)

    def begin_stage(self, label: str) -> None:
        if psutil is None:
            return
        rss = self._current_rss()
        with self._lock:
            self._current_peak = rss
            self._stage_start[label] = rss
            self._stage_peaks[label] = max(self._stage_peaks.get(label, rss), rss)

    def end_stage(self, label: str) -> dict[str, int | None]:
        if psutil is None:
            return {
                "peak_rss_bytes": None,
                "rss_start_bytes": None,
                "rss_delta_bytes": None,
            }
        rss = self._current_rss()
        with self._lock:
            self._overall_peak = max(self._overall_peak, rss)
            self._current_peak = max(self._current_peak, rss)
            peak = max(self._stage_peaks.get(label, rss), self._current_peak, rss)
            self._stage_peaks[label] = peak
            start = self._stage_start.get(label, rss)
        return {
            "peak_rss_bytes": peak,
            "rss_start_bytes": start,
            "rss_delta_bytes": peak - start,
        }

    def overall_peak(self) -> int | None:
        if psutil is None:
            return None
        rss = self._current_rss()
        with self._lock:
            self._overall_peak = max(self._overall_peak, rss)
            return self._overall_peak

    def baseline(self) -> int | None:
        return self._baseline if psutil is not None else None

    def stop(self) -> None:
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=2.0)


def _format_exception(exc: BaseException) -> str:
    message = str(exc).strip()
    return f"{type(exc).__name__}: {message}" if message else type(exc).__name__


def _elapsed_ms(t0_ns: int) -> int:
    return max(0, (time.perf_counter_ns() - t0_ns) // 1_000_000)


def _existing_ancestor(path: Path) -> Path:
    candidate = Path(path).resolve()
    while not candidate.exists() and candidate != candidate.parent:
        candidate = candidate.parent
    return candidate


def _cpu_model() -> str | None:
    if os.name == "nt":
        try:
            import winreg

            with winreg.OpenKey(
                winreg.HKEY_LOCAL_MACHINE,
                r"HARDWARE\DESCRIPTION\System\CentralProcessor\0",
            ) as key:
                value, _ = winreg.QueryValueEx(key, "ProcessorNameString")
                return str(value).strip()
        except OSError:
            pass
    return platform.processor() or None


def collect_environment(workdir_parent: Path) -> dict[str, Any]:
    """Collect machine, OS and package versions for a benchmark report."""
    disk_free = None
    disk_total = None
    if psutil is not None:
        try:
            usage = psutil.disk_usage(str(_existing_ancestor(workdir_parent)))
            disk_free = int(usage.free)
            disk_total = int(usage.total)
        except OSError:
            pass
    return {
        "recorded_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "os": platform.platform(),
        "system": platform.system(),
        "release": platform.release(),
        "version": platform.version(),
        "machine": platform.machine(),
        "cpu_model": _cpu_model(),
        "cpu_logical": (
            psutil.cpu_count(logical=True) if psutil is not None else os.cpu_count()
        ),
        "cpu_physical": psutil.cpu_count(logical=False) if psutil is not None else None,
        "ram_total_bytes": (
            int(psutil.virtual_memory().total) if psutil is not None else None
        ),
        "disk_free_bytes_at_start": disk_free,
        "disk_total_bytes_at_start": disk_total,
        "python": platform.python_version(),
        "python_implementation": platform.python_implementation(),
        "python_executable": sys.executable,
        "datapulse": __version__,
        "duckdb": duckdb.__version__,
        "pyarrow": pa.__version__,
        "psutil": psutil.__version__ if psutil is not None else None,
    }


def check_disk_space(target_events: int, workdir_parent: Path) -> dict[str, Any]:
    """Fail fast when the target drive cannot hold the estimated workspace."""
    required = estimate_workspace_bytes(target_events)
    free = None
    if psutil is not None:
        try:
            free = int(
                psutil.disk_usage(str(_existing_ancestor(workdir_parent))).free
            )
        except OSError:
            free = None
    if free is not None and free < required:
        raise RuntimeError(
            "insufficient free disk space: estimated workspace is "
            f"{format_bytes(required)} but only {format_bytes(free)} is free "
            f"under {_existing_ancestor(workdir_parent)}; pass --workdir pointing "
            "to a drive with more free space"
        )
    return {
        "estimated_workspace_bytes": required,
        "free_disk_bytes": free,
        "sufficient": None if free is None else True,
    }


def _table_stats(root: Path, name: str) -> dict[str, int]:
    """Stats for a table stored as a partitioned directory or a single file.

    Current warehouses write ``<root>/<name>/...parquet`` partitions (Silver
    facts, quarantine tables, Gold marts); older ones used
    ``<root>/<name>.parquet``. Prefer the directory when it exists so both
    layouts are measured without double counting.
    """
    directory = root / name
    if directory.exists():
        return parquet_stats(directory)
    return parquet_stats(root / f"{name}.parquet")


def collect_sizes(run_dir: Path) -> dict[str, Any]:
    """Collect raw/Parquet/DB/report sizes for one benchmark run directory."""
    raw_dir = run_dir / "raw"
    store_dir = run_dir / "warehouse"
    db_path = run_dir / "warehouse.duckdb"
    reports_dir = run_dir / "reports"
    gold_tables = {
        name: _table_stats(store_dir / "gold", name)
        for name in (
            "daily_metrics",
            "funnel_daily",
            "retention_cohort",
            "hourly_metrics",
        )
    }
    return {
        "raw": {
            "total_bytes": directory_size(raw_dir),
            "events_bytes": directory_size(raw_dir / "events"),
            "orders_bytes": directory_size(raw_dir / "orders"),
            "users_bytes": directory_size(raw_dir / "users"),
            "products_bytes": directory_size(raw_dir / "products"),
            "manifest_bytes": directory_size(raw_dir / "_manifest.json"),
        },
        "bronze": {
            "total_bytes": directory_size(store_dir / "bronze"),
            "events": parquet_stats(store_dir / "bronze" / "events"),
            "orders": parquet_stats(store_dir / "bronze" / "orders"),
            "users": parquet_stats(
                store_dir / "bronze" / "users" / "users.parquet"
            ),
            "products": parquet_stats(
                store_dir / "bronze" / "products" / "products.parquet"
            ),
            "parse_errors": parquet_stats(
                store_dir / "bronze" / "parse_errors.parquet"
            ),
            "all_parquet": parquet_stats(store_dir / "bronze"),
        },
        "silver": {
            "total_bytes": directory_size(store_dir / "silver"),
            "events": _table_stats(store_dir / "silver", "events"),
            "orders": _table_stats(store_dir / "silver", "orders"),
            "users": parquet_stats(store_dir / "silver" / "users.parquet"),
            "products": parquet_stats(store_dir / "silver" / "products.parquet"),
            "quarantine_events": _table_stats(
                store_dir / "silver" / "quarantine", "events"
            ),
            "quarantine_orders": _table_stats(
                store_dir / "silver" / "quarantine", "orders"
            ),
            "all_parquet": parquet_stats(store_dir / "silver"),
        },
        "gold": {
            "total_bytes": directory_size(store_dir / "gold"),
            "parquet_rows": sum(item["rows"] for item in gold_tables.values()),
            "tables": gold_tables,
        },
        "warehouse_duckdb_bytes": directory_size(db_path),
        "reports_bytes": directory_size(reports_dir),
        "workspace_total_bytes": directory_size(run_dir),
    }


def _count_ops_rows(db_path: Path, run_id: str) -> int | None:
    if not db_path.is_file():
        return None
    conn = connect(db_path)
    try:
        row = conn.execute(
            "SELECT COUNT(*) FROM ops.pipeline_runs WHERE run_id = ?", [run_id]
        ).fetchone()
        return int(row[0]) if row is not None else None
    except Exception:
        return None
    finally:
        conn.close()


def _stage_entry(
    stage: str,
    status: str,
    duration_ms: int,
    memory: dict[str, int | None],
    rows: dict[str, Any],
    *,
    summary: dict[str, Any] | None = None,
    error: str | None = None,
    sizes_after: dict[str, Any] | None = None,
) -> dict[str, Any]:
    entry: dict[str, Any] = {
        "stage": stage,
        "status": status,
        "duration_ms": duration_ms,
        "peak_rss_bytes": memory.get("peak_rss_bytes"),
        "rss_start_bytes": memory.get("rss_start_bytes"),
        "rss_delta_bytes": memory.get("rss_delta_bytes"),
        "rows": rows,
    }
    if summary is not None:
        entry["summary"] = summary
    if error is not None:
        entry["error"] = error
    if sizes_after is not None:
        entry["sizes_after"] = sizes_after
    return entry


def _run_once(
    config: BenchmarkConfig,
    manifest_config: GeneratorConfig,
    run_dir: Path,
    repeat: int,
    label: str,
    progress: Callable[[str], None],
) -> dict[str, Any]:
    raw_dir = run_dir / "raw"
    store_dir = run_dir / "warehouse"
    db_path = run_dir / "warehouse.duckdb"
    reports_dir = run_dir / "reports"
    run_id = generate_run_id()
    sampler = RssSampler(config.sample_interval_ms)
    sampler.start()
    started_at = datetime.now(UTC)
    t_run = time.perf_counter_ns()
    stages: list[dict[str, Any]] = []
    status = "success"
    failed_stage: str | None = None
    error: str | None = None
    manifest: dict[str, Any] | None = None
    dataset: dict[str, Any] | None = None
    pipeline_duration_ms = 0
    ops_rows: int | None = None
    sizes: dict[str, Any] = {}

    try:
        sampler.begin_stage("generate")
        t0 = time.perf_counter_ns()
        generate_error: Exception | None = None
        try:
            manifest = generate_dataset(manifest_config)
        except Exception as exc:
            generate_error = exc
        duration_ms = _elapsed_ms(t0)
        memory = sampler.end_stage("generate")
        if generate_error is not None:
            status = "failed"
            failed_stage = "generate"
            error = _format_exception(generate_error)
            stages.append(
                _stage_entry("generate", "failed", duration_ms, memory, {}, error=error)
            )
            progress(f"[generate] FAILED in {duration_ms} ms: {error}")
        else:
            assert manifest is not None
            sizes = collect_sizes(run_dir)
            rows = {
                "valid_events": manifest["events"]["valid_events"],
                "total_raw_event_rows": manifest["events"]["total_raw_rows"],
                "order_clean_rows": manifest["orders"]["clean_rows"],
                "order_rows_raw": manifest["orders"]["total_raw_rows"],
            }
            stages.append(
                _stage_entry(
                    "generate",
                    "success",
                    duration_ms,
                    memory,
                    rows,
                    sizes_after=sizes,
                )
            )
            progress(
                f"[generate] success in {duration_ms} ms "
                f"(valid events={rows['valid_events']}, "
                f"raw event rows={rows['total_raw_event_rows']})"
            )

        if status == "success":
            stage_runners: tuple[
                tuple[str, Callable[[], StageRunResult]], ...
            ] = (
                (
                    "ingest",
                    lambda: run_ingest_stage(
                        raw_dir, store_dir, db_path, run_id=run_id
                    ),
                ),
                (
                    "transform",
                    lambda: run_transform_stage(
                        store_dir, db_path, CONTRACTS_DIR, run_id=run_id
                    ),
                ),
                (
                    "gold",
                    lambda: run_gold_stage(
                        store_dir, db_path, GOLD_SQL_DIR, run_id=run_id
                    ),
                ),
                (
                    "quality",
                    lambda: run_quality_stage(
                        db_path,
                        CONTRACTS_DIR,
                        reports_dir,
                        sample_limit=config.sample_limit,
                        run_id=run_id,
                    ),
                ),
            )
            for stage_name, runner in stage_runners:
                sampler.begin_stage(stage_name)
                t0 = time.perf_counter_ns()
                stage_error: Exception | None = None
                stage_result: StageRunResult | None = None
                try:
                    stage_result = runner()
                except Exception as exc:
                    stage_error = exc
                duration_ms = _elapsed_ms(t0)
                memory = sampler.end_stage(stage_name)
                sizes = collect_sizes(run_dir)
                if stage_error is not None:
                    status = "failed"
                    failed_stage = stage_name
                    error = _format_exception(stage_error)
                    stages.append(
                        _stage_entry(
                            stage_name,
                            "failed",
                            duration_ms,
                            memory,
                            {},
                            error=error,
                            sizes_after=sizes,
                        )
                    )
                    progress(f"[{stage_name}] FAILED in {duration_ms} ms: {error}")
                    break
                assert stage_result is not None
                entry = _stage_entry(
                    stage_name,
                    stage_result.status,
                    duration_ms,
                    memory,
                    extract_stage_rows(stage_name, stage_result.summary),
                    summary=stage_result.summary,
                    error=stage_result.error,
                    sizes_after=sizes,
                )
                entry["run_id"] = stage_result.run_id
                entry["duration_ms_recorded"] = stage_result.duration_ms
                stages.append(entry)
                progress(
                    f"[{stage_name}] {stage_result.status} in {duration_ms} ms"
                )
                if stage_result.status != "success":
                    status = "failed"
                    failed_stage = stage_name
                    error = stage_result.error or f"{stage_name} stage failed"
                    break
            pipeline_duration_ms = sum(
                int(entry["duration_ms"])
                for entry in stages
                if entry["stage"] != "generate"
            )
            ops_rows = _count_ops_rows(db_path, run_id)

        sizes = collect_sizes(run_dir)
        if manifest is not None:
            dataset = dataset_summary(
                manifest, manifest_config.sessions_per_day, config.target_events
            )
    except Exception as exc:
        status = "failed"
        error = error or _format_exception(exc)
        progress(f"[benchmark] unexpected failure: {error}")
    finally:
        peak = sampler.overall_peak()
        baseline = sampler.baseline()
        sampler.stop()
        finished_at = datetime.now(UTC)
        wall_ms = _elapsed_ms(t_run)

    return {
        "repeat": repeat,
        "label": label,
        "workdir": str(run_dir),
        "run_id": run_id,
        "status": status,
        "failed_stage": failed_stage,
        "error": error,
        "started_at": started_at.isoformat(timespec="seconds"),
        "finished_at": finished_at.isoformat(timespec="seconds"),
        "duration_ms": wall_ms,
        "pipeline_duration_ms": pipeline_duration_ms,
        "baseline_rss_bytes": baseline,
        "peak_rss_bytes": peak,
        "ops_pipeline_runs_for_run_id": ops_rows,
        "stages": stages,
        "dataset": dataset,
        "sizes": sizes,
    }


def _remove_tree(path: Path) -> tuple[bool, str | None]:
    gc.collect()
    last_error: str | None = None
    for attempt in range(3):
        if not path.exists():
            return True, None
        try:
            shutil.rmtree(path)
            return True, None
        except OSError as exc:
            last_error = _format_exception(exc)
            if attempt < 2:
                time.sleep(0.5)
    return False, last_error


def parameters_dict(
    config: BenchmarkConfig, sessions_per_day: int, workdir_parent: Path
) -> dict[str, Any]:
    """Build the serializable parameter block stored in benchmark results."""
    return {
        "target_events": config.target_events,
        "days": config.days,
        "sessions_per_day": sessions_per_day,
        "sessions_per_day_overridden": config.sessions_per_day is not None,
        "users": config.users,
        "products": config.products,
        "seed": config.seed,
        "end_date": config.end_date.isoformat(),
        "duplicate_rate": config.duplicate_rate,
        "late_rate": config.late_rate,
        "bad_rate": config.bad_rate,
        "repeats": config.repeats,
        "sample_interval_ms": config.sample_interval_ms,
        "sample_limit": config.sample_limit,
        "keep_workdir": config.keep_workdir,
        "workdir_parent": str(workdir_parent),
        "expected_events_per_session": EXPECTED_EVENTS_PER_SESSION,
        "estimated_workspace_bytes": estimate_workspace_bytes(config.target_events),
    }


def execute_benchmark(
    config: BenchmarkConfig,
    *,
    command: str | None = None,
    progress: Callable[[str], None] | None = None,
) -> dict[str, Any]:
    """Run a benchmark (all repeats) and return a JSON-serializable result."""
    label = config.resolved_label
    parent = config.resolved_workdir_parent
    parent = parent if parent.is_absolute() else parent.absolute()
    created_parent = not parent.exists()
    parent.mkdir(parents=True, exist_ok=True)
    log = progress or (
        lambda message: print(message, file=sys.stderr, flush=True)
    )

    environment = collect_environment(parent)
    preflight = check_disk_space(config.target_events, parent)
    sessions_per_day = plan_sessions_per_day(
        config.target_events,
        config.days,
        explicit_sessions_per_day=config.sessions_per_day,
    )

    runs: list[dict[str, Any]] = []
    cleanup_errors: list[str] = []
    try:
        for repeat in range(1, config.repeats + 1):
            run_dir = Path(
                tempfile.mkdtemp(
                    prefix=f"datapulse-bench-{label}-", dir=str(parent)
                )
            )
            manifest_config = GeneratorConfig(
                out_dir=run_dir / "raw",
                days=config.days,
                sessions_per_day=sessions_per_day,
                users=config.users,
                products=config.products,
                seed=config.seed,
                duplicate_rate=config.duplicate_rate,
                late_rate=config.late_rate,
                bad_rate=config.bad_rate,
                end_date=config.end_date,
            )
            run: dict[str, Any]
            try:
                run = _run_once(
                    config, manifest_config, run_dir, repeat, label, log
                )
            except Exception as exc:  # pragma: no cover - defensive outer guard
                run = {
                    "repeat": repeat,
                    "label": label,
                    "workdir": str(run_dir),
                    "status": "failed",
                    "failed_stage": None,
                    "error": _format_exception(exc),
                    "stages": [],
                    "dataset": None,
                    "sizes": {},
                    "peak_rss_bytes": None,
                    "baseline_rss_bytes": None,
                    "pipeline_duration_ms": 0,
                    "ops_pipeline_runs_for_run_id": None,
                }
            cleaned = False
            cleanup_error: str | None = None
            if not config.keep_workdir:
                cleaned, cleanup_error = _remove_tree(run_dir)
                if cleanup_error:
                    cleanup_errors.append(cleanup_error)
            run["workdir_cleaned"] = cleaned
            run["cleanup_error"] = cleanup_error
            runs.append(run)
    finally:
        if created_parent and not config.keep_workdir:
            try:
                parent.rmdir()
            except OSError:
                pass

    completed = [run for run in runs if run.get("status") == "success"]
    dataset = (
        completed[0].get("dataset")
        if completed
        else (runs[0].get("dataset") if runs else None)
    )
    return {
        "schema_version": 1,
        "benchmark": "datapulse-pipeline",
        "label": label,
        "status": (
            "success"
            if runs and len(completed) == config.repeats
            else "failed"
        ),
        "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "command": command or " ".join(sys.argv),
        "environment": environment,
        "preflight": preflight,
        "parameters": parameters_dict(config, sessions_per_day, parent),
        "dataset": dataset,
        "runs": runs,
        "summary": summarize_stage_timings(runs),
        "cleanup_errors": cleanup_errors,
        "notes": [
            "Durations are wall-clock milliseconds measured with "
            "time.perf_counter_ns(); per-stage durations for ingest, transform, "
            "gold and quality are also recorded by ops.pipeline_runs as "
            "duration_ms_recorded.",
            "RSS is sampled from the current Python process with psutil "
            "(default every 50 ms) and includes in-process DuckDB and PyArrow "
            "allocations. Values are approximate and a stage peak includes "
            "memory retained from earlier stages.",
            "ingest, transform, gold and quality use the same stage runners as "
            "datapulse run, share one run_id, and are executed in-process; no "
            "CLI subprocess or scheduler overhead is included.",
            "Each repeat regenerates data with the same seed in a fresh "
            "temporary directory; the workspace is deleted afterwards unless "
            "--keep-workdir is set.",
            "Synthetic data on a single local machine; results are not a "
            "claim about production-scale distributed systems.",
        ],
    }


def render_markdown(result: dict[str, Any]) -> str:
    """Render a concise human-readable Markdown summary from a result dict."""
    environment = result.get("environment") or {}
    parameters = result.get("parameters") or {}
    dataset = result.get("dataset") or {}
    runs = result.get("runs") or []
    lines: list[str] = []
    lines.append(f"# DataPulse 规模基准：{result.get('label', 'benchmark')}")
    lines.append("")
    lines.append(f"- 状态：**{result.get('status', 'unknown')}**")
    lines.append(f"- 生成时间 (UTC)：{result.get('generated_at', 'n/a')}")
    lines.append(f"- 复现命令：`{result.get('command', 'n/a')}`")
    lines.append("")
    lines.append("## 环境")
    lines.append("")
    lines.append("| 项 | 值 |")
    lines.append("| --- | --- |")
    env_rows: tuple[tuple[str, Any], ...] = (
        ("操作系统", environment.get("os")),
        ("CPU", environment.get("cpu_model")),
        ("物理 CPU 核数", environment.get("cpu_physical")),
        ("逻辑 CPU 核数", environment.get("cpu_logical")),
        ("内存 (RAM)", format_bytes(environment.get("ram_total_bytes"))),
        (
            "工作目录磁盘可用空间（开始时）",
            format_bytes(environment.get("disk_free_bytes_at_start")),
        ),
        ("Python", environment.get("python")),
        ("DataPulse", environment.get("datapulse")),
        ("DuckDB", environment.get("duckdb")),
        ("PyArrow", environment.get("pyarrow")),
        ("psutil", environment.get("psutil")),
    )
    for name, value in env_rows:
        lines.append(f"| {name} | {value if value is not None else 'n/a'} |")
    lines.append("")
    lines.append("## 参数与实际数据规模")
    lines.append("")
    lines.append("| 项 | 值 |")
    lines.append("| --- | --- |")
    order_text = None
    if dataset.get("order_clean_rows") is not None:
        order_text = (
            f"{dataset.get('order_clean_rows')} "
            f"({dataset.get('order_paid_rows')} paid / "
            f"{dataset.get('order_cancelled_rows')} cancelled)"
        )
    param_rows: tuple[tuple[str, Any], ...] = (
        ("目标事件数", parameters.get("target_events")),
        ("天数", parameters.get("days")),
        ("每日会话数（生成器参数）", parameters.get("sessions_per_day")),
        ("用户数", parameters.get("users")),
        ("商品数", parameters.get("products")),
        ("seed", parameters.get("seed")),
        ("结束日期参数", parameters.get("end_date")),
        ("重复次数", parameters.get("repeats")),
        ("manifest 起始日期", dataset.get("start_date")),
        ("manifest 结束日期", dataset.get("end_date")),
        ("Landing 事件原始行数", dataset.get("actual_event_rows_raw")),
        ("合法事件数（manifest valid_events）", dataset.get("actual_valid_events")),
        ("迟到事件数", dataset.get("event_late_events")),
        ("重复事件行数", dataset.get("event_duplicate_rows")),
        ("注入坏事件行数", dataset.get("event_bad_rows")),
        ("订单原始行数", dataset.get("order_rows_raw")),
        ("清洗后订单数 (paid / cancelled)", order_text),
        ("实际事件/会话", dataset.get("actual_events_per_session")),
    )
    for name, value in param_rows:
        lines.append(f"| {name} | {value if value is not None else 'n/a'} |")
    lines.append("")
    lines.append("## 分阶段耗时与峰值内存")
    lines.append("")
    lines.append("| 阶段 | 状态 | 耗时 (s) | 采样峰值 RSS (MiB) | 备注 |")
    lines.append("| --- | --- | ---: | ---: | --- |")
    for run in runs:
        repeat = run.get("repeat", 1)
        suffix = f"（第 {repeat} 次）" if len(runs) > 1 else ""
        for stage in run.get("stages") or []:
            peak = stage.get("peak_rss_bytes")
            peak_text = (
                f"{int(peak) / (1024 * 1024):.1f}" if peak is not None else "n/a"
            )
            note = str(stage.get("error") or "").replace("|", "\\|").replace("\n", " ")
            lines.append(
                f"| {stage.get('stage', 'n/a')}{suffix} | "
                f"{stage.get('status', 'n/a')} | "
                f"{format_duration_ms(stage.get('duration_ms'))} | "
                f"{peak_text} | {note} |"
            )
        if run.get("status") != "success":
            lines.append("")
            lines.append(
                f"- 第 {repeat} 次运行失败阶段：`{run.get('failed_stage')}`；"
                f"错误：{run.get('error')}"
            )
    lines.append("")
    summary = result.get("summary") or {}
    if len(runs) > 1 and summary:
        lines.append("### 多次运行汇总")
        lines.append("")
        lines.append("| 阶段 | 样本数 | 最短 (s) | 中位数 (s) | 最长 (s) |")
        lines.append("| --- | ---: | ---: | ---: | ---: |")
        for stage_name, item in summary.items():
            lines.append(
                f"| {stage_name} | {item.get('samples')} | "
                f"{format_duration_ms(item.get('duration_ms_min'))} | "
                f"{format_duration_ms(item.get('duration_ms_median'))} | "
                f"{format_duration_ms(item.get('duration_ms_max'))} |"
            )
        lines.append("")
    last_sizes = (runs[-1].get("sizes") if runs else {}) or {}
    raw = last_sizes.get("raw") or {}
    bronze = last_sizes.get("bronze") or {}
    silver = last_sizes.get("silver") or {}
    gold = last_sizes.get("gold") or {}
    lines.append("## 输出大小")
    lines.append("")
    lines.append("| 产物 | 大小 | 行数 |")
    lines.append("| --- | ---: | ---: |")
    lines.append(
        f"| Landing 原始数据 | {format_bytes(raw.get('total_bytes'))} | 见上表 |"
    )
    lines.append(
        f"| Bronze Parquet | {format_bytes(bronze.get('total_bytes'))} | "
        f"{(bronze.get('all_parquet') or {}).get('rows', 'n/a')} |"
    )
    lines.append(
        f"| Silver Parquet | {format_bytes(silver.get('total_bytes'))} | "
        f"{(silver.get('all_parquet') or {}).get('rows', 'n/a')} |"
    )
    lines.append(
        f"| Gold Parquet | {format_bytes(gold.get('total_bytes'))} | "
        f"{gold.get('parquet_rows', 'n/a')} |"
    )
    lines.append(
        f"| DuckDB 仓库文件 | {format_bytes(last_sizes.get('warehouse_duckdb_bytes'))} | — |"
    )
    lines.append(
        f"| 质量报告 | {format_bytes(last_sizes.get('reports_bytes'))} | — |"
    )
    lines.append(
        f"| 工作目录合计 | {format_bytes(last_sizes.get('workspace_total_bytes'))} | — |"
    )
    lines.append("")
    lines.append("## 说明")
    lines.append("")
    for note in result.get("notes") or []:
        lines.append(f"- {note}")
    if result.get("cleanup_errors"):
        lines.append("")
        lines.append("清理警告：")
        for item in result["cleanup_errors"]:
            lines.append(f"- {item}")
    lines.append("")
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    """Create the benchmark command-line parser."""
    parser = argparse.ArgumentParser(
        description=(
            "Run a reproducible DataPulse pipeline scale benchmark "
            "(generate -> ingest -> transform -> gold -> quality)."
        )
    )
    parser.add_argument(
        "--target-events",
        type=int,
        default=DEFAULT_TARGET_EVENTS,
        help="target number of valid events (actual count is reported from manifest)",
    )
    parser.add_argument(
        "--days", type=int, default=DEFAULT_DAYS, help="number of landing days"
    )
    parser.add_argument(
        "--sessions-per-day",
        type=int,
        default=None,
        help="override planned sessions per day (target-events is then ignored for planning)",
    )
    parser.add_argument("--users", type=int, default=DEFAULT_USERS)
    parser.add_argument("--products", type=int, default=DEFAULT_PRODUCTS)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument(
        "--end-date", default=DEFAULT_END_DATE.isoformat(), help="YYYY-MM-DD"
    )
    parser.add_argument(
        "--duplicate-rate", type=float, default=DEFAULT_DUPLICATE_RATE
    )
    parser.add_argument("--late-rate", type=float, default=DEFAULT_LATE_RATE)
    parser.add_argument("--bad-rate", type=float, default=DEFAULT_BAD_RATE)
    parser.add_argument(
        "--repeats", type=int, default=1, help="number of fresh runs to perform"
    )
    parser.add_argument(
        "--sample-interval-ms",
        type=int,
        default=50,
        help="RSS sampling interval in milliseconds",
    )
    parser.add_argument(
        "--sample-limit", type=int, default=5, help="failed samples kept per quality check"
    )
    parser.add_argument("--label", default=None, help="label used in outputs")
    parser.add_argument(
        "--workdir",
        default=None,
        help="parent directory for temporary benchmark data (default: system temp)",
    )
    parser.add_argument(
        "--keep-workdir",
        action="store_true",
        help="keep temporary data for debugging (default: delete after each run)",
    )
    parser.add_argument("--json-out", default=None, help="write full result JSON here")
    parser.add_argument(
        "--markdown-out", default=None, help="write Markdown summary here"
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entry point; returns 0 only when every stage of every repeat passes."""
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        config = BenchmarkConfig(
            target_events=args.target_events,
            days=args.days,
            sessions_per_day=args.sessions_per_day,
            users=args.users,
            products=args.products,
            seed=args.seed,
            end_date=date.fromisoformat(args.end_date),
            duplicate_rate=args.duplicate_rate,
            late_rate=args.late_rate,
            bad_rate=args.bad_rate,
            repeats=args.repeats,
            sample_interval_ms=args.sample_interval_ms,
            sample_limit=args.sample_limit,
            label=args.label,
            workdir_parent=Path(args.workdir) if args.workdir else None,
            keep_workdir=args.keep_workdir,
            json_out=Path(args.json_out) if args.json_out else None,
            markdown_out=Path(args.markdown_out) if args.markdown_out else None,
        )
    except ValueError as exc:
        print(f"Invalid benchmark configuration: {exc}", file=sys.stderr)
        return 2

    raw_args = sys.argv[1:] if argv is None else argv
    command = shlex.join(["python", "benchmarks/benchmark_pipeline.py", *raw_args])
    try:
        result = execute_benchmark(config, command=command)
    except Exception as exc:
        print(f"Benchmark failed: {_format_exception(exc)}", file=sys.stderr)
        return 1

    markdown = render_markdown(result)
    print(markdown)
    if config.json_out is not None:
        config.json_out.parent.mkdir(parents=True, exist_ok=True)
        config.json_out.write_text(
            json.dumps(result, ensure_ascii=False, indent=2, default=str) + "\n",
            encoding="utf-8",
        )
    if config.markdown_out is not None:
        config.markdown_out.parent.mkdir(parents=True, exist_ok=True)
        config.markdown_out.write_text(
            markdown.rstrip() + "\n", encoding="utf-8"
        )
    return 0 if result.get("status") == "success" else 1


if __name__ == "__main__":
    raise SystemExit(main())
