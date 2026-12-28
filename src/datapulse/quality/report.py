"""Write quality reports as JSON and Markdown."""

from __future__ import annotations

import json
from pathlib import Path

from datapulse.quality.models import CheckResult, ContractResult, QualityReport


def _counts(report: QualityReport) -> dict[str, int]:
    checks = [check for dataset in report.datasets for check in dataset.checks]
    return {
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
    }


def _fmt_number(value: int | None) -> str:
    return "-" if value is None else f"{value:,}"


def _check_note(check: CheckResult) -> str:
    if check.error:
        return check.error.replace("|", "\\|").replace("\n", " ")
    if check.message:
        return check.message
    return ""


def write_json_report(report: QualityReport, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = report.model_dump(mode="json")
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )


def _markdown_dataset(dataset: ContractResult) -> list[str]:
    lines = [
        f"### {dataset.dataset} — {dataset.status.upper()}",
        "",
    ]
    if dataset.description:
        lines.extend([dataset.description, ""])
    if dataset.error:
        lines.extend([f"**Evaluation error:** {dataset.error}", ""])
    lines.append(f"Rows: {_fmt_number(dataset.total_rows)}")
    lines.append("")
    lines.append("| Check | Type | Severity | Result | Failed rows | Note |")
    lines.append("| --- | --- | --- | --- | ---: | --- |")
    for check in dataset.checks:
        name = check.name
        status = check.status.upper()
        failed = _fmt_number(check.failed_rows)
        note = _check_note(check)
        lines.append(
            f"| {name} | {check.type} | {check.severity} | {status} | {failed} | {note} |"
        )
    lines.append("")
    for check in dataset.checks:
        if check.status == "fail" and check.samples:
            lines.append(f"Failed samples for `{check.name}`:")
            lines.append("")
            lines.append("```json")
            lines.append(json.dumps(check.samples[:3], ensure_ascii=False, indent=2))
            lines.append("```")
            lines.append("")
    return lines


def write_markdown_report(report: QualityReport, path: Path) -> None:
    counts = _counts(report)
    lines = [
        "# DataPulse Data Quality Report",
        "",
        f"- Generated at: {report.generated_at}",
        f"- Overall status: **{report.status.upper()}**",
        f"- Datasets: {counts['datasets']}",
        f"- Checks: {counts['checks']} total, {counts['checks_passed']} passed, "
        f"{counts['checks_failed']} failed",
        f"- Blocking failures (error): {counts['failed_errors']}; "
        f"warnings: {counts['failed_warnings']}",
        "",
        "## Overview",
        "",
        "| Dataset | Status | Rows | Checks | Passed | Failed |",
        "| --- | --- | ---: | ---: | ---: | ---: |",
    ]
    for dataset in report.datasets:
        passed = sum(1 for check in dataset.checks if check.status == "pass")
        failed = sum(1 for check in dataset.checks if check.status == "fail")
        lines.append(
            f"| {dataset.dataset} | {dataset.status.upper()} | "
            f"{_fmt_number(dataset.total_rows)} | {len(dataset.checks)} | "
            f"{passed} | {failed} |"
        )
    lines.extend(["", "## Details", ""])
    for dataset in report.datasets:
        lines.extend(_markdown_dataset(dataset))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(lines).rstrip() + "\n", encoding="utf-8")
