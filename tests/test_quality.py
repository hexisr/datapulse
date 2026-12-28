import json
from pathlib import Path

import duckdb
import pytest

from datapulse.quality import (
    Check,
    Contract,
    ContractLoadError,
    evaluate_contract,
    load_contracts,
    run_quality,
)


@pytest.fixture
def items_conn() -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect()
    conn.execute("CREATE SCHEMA silver")
    conn.execute("CREATE TABLE silver.users (user_id VARCHAR)")
    conn.execute("INSERT INTO silver.users VALUES ('u1'), ('u2')")
    conn.execute(
        """
        CREATE TABLE silver.items (
            id VARCHAR,
            user_id VARCHAR,
            category VARCHAR,
            amount INTEGER,
            status VARCHAR,
            created_at TIMESTAMP,
            paid_at TIMESTAMP,
            note VARCHAR
        )
        """
    )
    conn.execute(
        """
        INSERT INTO silver.items VALUES
            ('i1', 'u1', 'book', 100, 'paid',
             TIMESTAMP '2026-01-01 10:00:00', TIMESTAMP '2026-01-01 10:05:00', 'ok'),
            ('i2', 'u2', 'book', 200, 'cancelled',
             TIMESTAMP '2026-01-01 11:00:00', NULL, 'ok'),
            ('i3', 'ghost', 'unknown', 0, 'paid',
             TIMESTAMP '2026-01-01 12:00:00', NULL, 'bad'),
            ('i1', 'u2', 'book', 300, 'cancelled',
             TIMESTAMP '2026-01-01 13:00:00', NULL, 'ok'),
            (NULL, 'u1', 'book', NULL, 'cancelled',
             TIMESTAMP '2026-01-01 14:00:00', NULL, 'ok'),
            ('i6', 'u1', 'book', 50, 'paid',
             TIMESTAMP '2026-01-01 15:00:00', TIMESTAMP '2026-01-01 14:00:00', 'bad')
        """
    )
    try:
        yield conn
    finally:
        conn.close()


def _items_contract(min_rows: int = 1) -> Contract:
    return Contract(
        dataset="silver.items",
        description="test contract",
        checks=[
            Check(name="id_not_null", type="not_null", column="id"),
            Check(name="id_unique", type="unique", columns=["id"]),
            Check(
                name="category_valid",
                type="accepted_values",
                column="category",
                values=["book", "music"],
            ),
            Check(name="amount_range", type="range", column="amount", min=1, max=1000),
            Check(
                name="user_ref",
                type="referential_integrity",
                column="user_id",
                references="silver.users.user_id",
            ),
            Check(
                name="paid_at_required",
                type="required_when",
                column="paid_at",
                condition="src.\"status\" = 'paid'",
            ),
            Check(
                name="paid_not_before_created",
                type="custom",
                condition=(
                    'src."paid_at" IS NOT NULL AND src."paid_at" < src."created_at"'
                ),
            ),
            Check(name="items_min_rows", type="min_rows", min=min_rows),
        ],
    )


def test_row_checks_report_expected_failures(
    items_conn: duckdb.DuckDBPyConnection,
) -> None:
    result = evaluate_contract(items_conn, _items_contract(), sample_limit=1)
    checks = {check.name: check for check in result.checks}

    assert result.status == "fail"
    assert result.total_rows == 6
    assert result.error is None
    assert checks["id_not_null"].failed_rows == 1
    assert checks["id_unique"].failed_rows == 2
    assert checks["category_valid"].failed_rows == 1
    assert checks["amount_range"].failed_rows == 1
    assert checks["user_ref"].failed_rows == 1
    assert checks["paid_at_required"].failed_rows == 1
    assert checks["paid_not_before_created"].failed_rows == 1
    assert checks["items_min_rows"].status == "pass"
    assert checks["items_min_rows"].failed_rows is None
    assert checks["items_min_rows"].message == "row_count=6, min_rows=1"

    for name in (
        "id_not_null",
        "id_unique",
        "category_valid",
        "amount_range",
        "user_ref",
        "paid_at_required",
        "paid_not_before_created",
    ):
        assert checks[name].status == "fail"
        assert checks[name].error is None
        length = len(checks[name].samples)
        assert length == 1

    assert checks["user_ref"].samples[0]["id"] == "i3"
    assert checks["paid_not_before_created"].samples[0]["id"] == "i6"
    assert checks["id_unique"].samples[0]["id"] == "i1"


def test_min_rows_failure_is_reported(
    items_conn: duckdb.DuckDBPyConnection,
) -> None:
    result = evaluate_contract(items_conn, _items_contract(min_rows=10))
    check = {check.name: check for check in result.checks}["items_min_rows"]
    assert result.status == "fail"
    assert check.status == "fail"
    assert check.failed_rows is None
    assert check.message == "row_count=6, min_rows=10"


def test_warnings_do_not_fail_the_contract() -> None:
    conn = duckdb.connect()
    try:
        conn.execute("CREATE TABLE items (id VARCHAR)")
        conn.execute("INSERT INTO items VALUES (NULL), ('a')")
        contract = Contract(
            dataset="items",
            checks=[
                Check(
                    name="id_warn",
                    type="not_null",
                    column="id",
                    severity="warn",
                )
            ],
        )
        result = evaluate_contract(conn, contract)
    finally:
        conn.close()
    check = result.checks[0]
    assert check.status == "fail"
    assert check.failed_rows == 1
    assert check.severity == "warn"
    assert result.status == "pass"


def test_missing_relation_fails_contract(
    items_conn: duckdb.DuckDBPyConnection,
) -> None:
    contract = Contract(
        dataset="silver.does_not_exist",
        checks=[Check(name="min_rows", type="min_rows", min=1)],
    )
    result = evaluate_contract(items_conn, contract)
    assert result.status == "fail"
    assert result.total_rows == 0
    assert result.error is not None
    assert "does_not_exist" in result.error


def test_run_quality_writes_reports_and_warn_only_passes(
    tmp_path: Path,
) -> None:
    contracts_dir = tmp_path / "contracts"
    contracts_dir.mkdir()
    (contracts_dir / "items.yaml").write_text(
        """
version: 1
dataset: items
checks:
  - name: id_not_null
    type: not_null
    column: id
    severity: warn
""".strip()
        + "\n",
        encoding="utf-8",
    )
    conn = duckdb.connect()
    try:
        conn.execute("CREATE TABLE items (id VARCHAR)")
        conn.execute("INSERT INTO items VALUES (NULL), ('a')")
        report = run_quality(conn, contracts_dir, tmp_path / "reports", sample_limit=2)
    finally:
        conn.close()

    assert report.status == "pass"
    assert report.datasets[0].status == "pass"
    assert report.datasets[0].checks[0].samples[0]["id"] is None

    json_path = tmp_path / "reports" / "quality_report.json"
    md_path = tmp_path / "reports" / "quality_report.md"
    assert json_path.exists()
    assert md_path.exists()
    payload = json.loads(json_path.read_text(encoding="utf-8"))
    assert payload["status"] == "pass"
    assert payload["datasets"][0]["checks"][0]["status"] == "fail"
    markdown = md_path.read_text(encoding="utf-8")
    assert "Overall status: **PASS**" in markdown
    assert "id_not_null" in markdown


def test_contract_loader_validation(tmp_path: Path) -> None:
    contracts_dir = tmp_path / "contracts"
    contracts_dir.mkdir()
    (contracts_dir / "good.yaml").write_text(
        """
version: 1
dataset: silver.items
checks:
  - name: id_unique
    type: unique
    columns: [id]
""".strip()
        + "\n",
        encoding="utf-8",
    )
    loaded = load_contracts(contracts_dir)
    assert len(loaded) == 1
    assert loaded[0].dataset == "silver.items"

    (contracts_dir / "bad.yaml").write_text(
        """
version: 1
dataset: silver.other
checks:
  - name: category_valid
    type: accepted_values
    column: category
""".strip()
        + "\n",
        encoding="utf-8",
    )
    with pytest.raises(ContractLoadError):
        load_contracts(contracts_dir)


def test_contract_loader_rejects_duplicate_datasets(tmp_path: Path) -> None:
    contracts_dir = tmp_path / "contracts"
    contracts_dir.mkdir()
    body = """
version: 1
dataset: silver.items
checks:
  - name: id_unique
    type: unique
    columns: [id]
""".strip()
    (contracts_dir / "a.yaml").write_text(body + "\n", encoding="utf-8")
    (contracts_dir / "b.yaml").write_text(body + "\n", encoding="utf-8")
    with pytest.raises(ContractLoadError, match="duplicate contract"):
        load_contracts(contracts_dir)


def test_contract_loader_rejects_empty_directory(tmp_path: Path) -> None:
    with pytest.raises(ContractLoadError):
        load_contracts(tmp_path)


@pytest.mark.parametrize(
    ("check_kwargs", "message"),
    [
        ({"name": "x", "type": "accepted_values", "column": "c"}, "values"),
        ({"name": "x", "type": "range", "column": "c"}, "min"),
        ({"name": "x", "type": "unique"}, "columns"),
        ({"name": "x", "type": "custom", "condition": ""}, "condition"),
        ({"name": "Bad-Name", "type": "not_null", "column": "c"}, "check name"),
        ({"name": "x", "type": "not_null", "column": "c; drop"}, "invalid column"),
    ],
)
def test_invalid_check_definitions_are_rejected(
    check_kwargs: dict[str, object], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        Check(**check_kwargs)  # type: ignore[arg-type]
