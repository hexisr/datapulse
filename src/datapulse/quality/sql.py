"""Compile contract checks into DuckDB SQL expressions."""

from __future__ import annotations

from datapulse.db import quote_ident, quote_relation, sql_literal
from datapulse.quality.models import Check, Contract

ROW_LEVEL_TYPES = {
    "not_null",
    "accepted_values",
    "range",
    "referential_integrity",
    "required_when",
    "custom",
}


def column_ref(alias: str, column: str) -> str:
    return f"{alias}.{quote_ident(column)}"


def parse_reference(references: str) -> tuple[str, str]:
    parts = references.split(".")
    return ".".join(parts[:-1]), parts[-1]


def violation_sql(check: Check, alias: str = "src") -> str:
    """Return a boolean SQL expression that is TRUE for violating rows."""
    if check.type not in ROW_LEVEL_TYPES:
        raise ValueError(f"{check.type} is not a row-level check")

    column = column_ref(alias, str(check.column))
    if check.type == "not_null":
        return f"({column} IS NULL OR trim(CAST({column} AS VARCHAR)) = '')"
    if check.type == "accepted_values":
        values = ", ".join(sql_literal(value) for value in (check.values or []))
        return f"({column} IS NOT NULL AND NOT ({column} IN ({values})))"
    if check.type == "range":
        bounds: list[str] = []
        if check.min is not None:
            bounds.append(f"{column} < {sql_literal(check.min)}")
        if check.max is not None:
            bounds.append(f"{column} > {sql_literal(check.max)}")
        return f"({column} IS NOT NULL AND ({' OR '.join(bounds)}))"
    if check.type == "referential_integrity":
        ref_relation, ref_column = parse_reference(str(check.references))
        return (
            f"({column} IS NOT NULL AND NOT EXISTS ("
            f"SELECT 1 FROM {quote_relation(ref_relation)} AS ref "
            f"WHERE ref.{quote_ident(ref_column)} = {column}))"
        )
    if check.type == "required_when":
        empty = f"({column} IS NULL OR trim(CAST({column} AS VARCHAR)) = '')"
        return f"({empty} AND ({check.condition}))"
    return f"({check.condition})"


def build_scoring_sql(contract: Contract, source_sql: str, alias: str = "src") -> str:
    """Add per-check flags and an aggregated invalidity reason to source rows.

    ``unique`` and ``min_rows`` checks are resolved outside row-level scoring:
    uniqueness is enforced by deterministic deduplication and ``min_rows`` is a
    dataset-level check evaluated separately.
    """
    checks = [check for check in contract.checks if check.type in ROW_LEVEL_TYPES]
    if not checks:
        return (
            f"SELECT {alias}.*, FALSE AS _dq_is_invalid, ''::VARCHAR AS _dq_reasons "
            f"FROM ({source_sql}) AS {alias}"
        )

    flags = [
        f"({violation_sql(check, alias)}) AS _dq_{index}"
        for index, check in enumerate(checks)
    ]
    reasons = [
        f"CASE WHEN _dq_{index} THEN {sql_literal(check.name)} ELSE NULL END"
        for index, check in enumerate(checks)
    ]
    invalid_expr = " OR ".join(f"_dq_{index}" for index in range(len(checks)))
    reasons_expr = (
        "array_to_string(list_filter(["
        + ", ".join(reasons)
        + "], lambda x: x IS NOT NULL), ',')"
    )
    return f"""
WITH scored_checks AS (
    SELECT {alias}.*, {", ".join(flags)}
    FROM ({source_sql}) AS {alias}
)
SELECT *,
       ({invalid_expr}) AS _dq_is_invalid,
       {reasons_expr} AS _dq_reasons
FROM scored_checks
"""
