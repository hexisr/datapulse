"""Evaluate quality contracts against DuckDB relations."""

from __future__ import annotations

import datetime as dt
import decimal
from pathlib import Path
from typing import Any, Literal

import duckdb

from datapulse.db import quote_ident, quote_relation
from datapulse.quality.loader import load_contracts
from datapulse.quality.models import (
    Check,
    CheckResult,
    Contract,
    ContractResult,
    QualityReport,
)
from datapulse.quality.report import write_json_report, write_markdown_report
from datapulse.quality.sql import violation_sql

_ROW_TYPES = {
    "not_null",
    "accepted_values",
    "range",
    "referential_integrity",
    "required_when",
    "custom",
}


def _jsonable(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, (dt.datetime, dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, decimal.Decimal):
        return str(value)
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    return str(value)


def _rows_as_dicts(cursor: duckdb.DuckDBPyConnection, limit: int) -> list[dict[str, Any]]:
    if cursor.description is None:
        return []
    columns = [column[0] for column in cursor.description]
    return [
        {name: _jsonable(value) for name, value in zip(columns, row, strict=True)}
        for row in cursor.fetchmany(limit)
    ]


def _sample_query(
    conn: duckdb.DuckDBPyConnection, sql: str, sample_limit: int
) -> list[dict[str, Any]]:
    if sample_limit <= 0:
        return []
    return _rows_as_dicts(conn.execute(f"{sql} LIMIT {sample_limit}"), sample_limit)


def _evaluate_unique(
    conn: duckdb.DuckDBPyConnection,
    dataset: str,
    check: Check,
    total_rows: int,
    sample_limit: int,
) -> CheckResult:
    keys = check.columns or []
    qualified = ", ".join(f"src.{quote_ident(column)}" for column in keys)
    not_null = " AND ".join(
        f"{quote_ident(column)} IS NOT NULL" for column in keys
    )
    relation = quote_relation(dataset)
    ranked_sql = f"""
WITH ranked AS (
    SELECT src.*, COUNT(*) OVER (PARTITION BY {qualified}) AS _dq_dup_count
    FROM {relation} AS src
)
SELECT * EXCLUDE (_dq_dup_count) FROM ranked
WHERE _dq_dup_count > 1 AND {not_null}
"""
    failed = int(conn.execute(f"SELECT COUNT(*) FROM ({ranked_sql}) AS q").fetchone()[0])
    samples = _sample_query(conn, ranked_sql, sample_limit)
    return CheckResult(
        name=check.name,
        type=check.type,
        severity=check.severity,
        status="pass" if failed == 0 else "fail",
        failed_rows=failed,
        total_rows=total_rows,
        samples=samples,
        description=check.description,
    )


def _evaluate_check(
    conn: duckdb.DuckDBPyConnection,
    contract: Contract,
    check: Check,
    total_rows: int,
    sample_limit: int,
) -> CheckResult:
    if check.type == "min_rows":
        minimum = int(check.min or 0)
        passed = total_rows >= minimum
        return CheckResult(
            name=check.name,
            type=check.type,
            severity=check.severity,
            status="pass" if passed else "fail",
            failed_rows=None,
            total_rows=total_rows,
            samples=[],
            message=f"row_count={total_rows}, min_rows={minimum}",
            description=check.description,
        )
    if check.type == "unique":
        return _evaluate_unique(conn, contract.dataset, check, total_rows, sample_limit)
    if check.type not in _ROW_TYPES:
        raise ValueError(f"unsupported check type: {check.type}")

    condition = violation_sql(check, "src")
    relation = quote_relation(contract.dataset)
    base = f"SELECT * FROM {relation} AS src WHERE {condition}"
    failed = int(conn.execute(f"SELECT COUNT(*) FROM ({base}) AS q").fetchone()[0])
    samples = _sample_query(conn, base, sample_limit)
    return CheckResult(
        name=check.name,
        type=check.type,
        severity=check.severity,
        status="pass" if failed == 0 else "fail",
        failed_rows=failed,
        total_rows=total_rows,
        samples=samples,
        description=check.description,
    )


def evaluate_contract(
    conn: duckdb.DuckDBPyConnection,
    contract: Contract,
    sample_limit: int = 5,
) -> ContractResult:
    """Evaluate every check in a contract and return a structured result."""
    try:
        total_rows = int(
            conn.execute(
                f"SELECT COUNT(*) FROM {quote_relation(contract.dataset)}"
            ).fetchone()[0]
        )
    except Exception as exc:  # relation missing / SQL error
        return ContractResult(
            dataset=contract.dataset,
            description=contract.description,
            status="fail",
            total_rows=0,
            error=f"{type(exc).__name__}: {exc}",
            checks=[],
        )

    results: list[CheckResult] = []
    for check in contract.checks:
        try:
            results.append(_evaluate_check(conn, contract, check, total_rows, sample_limit))
        except Exception as exc:
            results.append(
                CheckResult(
                    name=check.name,
                    type=check.type,
                    severity=check.severity,
                    status="fail",
                    failed_rows=None,
                    total_rows=total_rows,
                    error=f"{type(exc).__name__}: {exc}",
                    description=check.description,
                )
            )

    has_blocking_failure = any(
        result.status == "fail" and result.severity == "error" for result in results
    )
    return ContractResult(
        dataset=contract.dataset,
        description=contract.description,
        status="fail" if has_blocking_failure else "pass",
        total_rows=total_rows,
        checks=results,
    )


def run_quality(
    conn: duckdb.DuckDBPyConnection,
    contracts_dir: Path,
    report_dir: Path,
    sample_limit: int = 5,
) -> QualityReport:
    """Run all contracts, persist JSON/Markdown reports and return the report."""
    contracts = load_contracts(contracts_dir)
    results = [
        evaluate_contract(conn, contract, sample_limit=sample_limit)
        for contract in contracts
    ]
    overall: Literal["pass", "fail"] = (
        "pass" if all(result.status == "pass" for result in results) else "fail"
    )
    report = QualityReport(
        status=overall,
        generated_at=dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        contracts_dir=str(Path(contracts_dir)),
        datasets=results,
    )
    output = Path(report_dir)
    output.mkdir(parents=True, exist_ok=True)
    write_json_report(report, output / "quality_report.json")
    write_markdown_report(report, output / "quality_report.md")
    return report
