from datetime import date
from pathlib import Path

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

from datapulse.db import connect  # noqa: E402
from datapulse.generate import GeneratorConfig, generate_dataset  # noqa: E402
from datapulse.gold import build_gold  # noqa: E402
from datapulse.ingest import ingest_landing  # noqa: E402
from datapulse.quality import run_quality  # noqa: E402
from datapulse.transform import transform_warehouse  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACTS_DIR = REPO_ROOT / "contracts"
GOLD_SQL_DIR = REPO_ROOT / "sql" / "gold"
DASHBOARD_APP = REPO_ROOT / "src" / "datapulse" / "dashboard" / "app.py"


@pytest.fixture
def dashboard_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> dict[str, object]:
    config = GeneratorConfig(
        out_dir=tmp_path / "raw",
        days=3,
        sessions_per_day=300,
        users=120,
        products=40,
        seed=31,
        duplicate_rate=0.03,
        late_rate=0.06,
        bad_rate=0.03,
        end_date=date(2026, 12, 20),
    )
    generate_dataset(config)
    store = tmp_path / "warehouse"
    db_path = tmp_path / "warehouse.duckdb"
    reports = tmp_path / "reports"
    ingest_landing(config.out_dir, store, db_path)
    transform_warehouse(store, db_path, CONTRACTS_DIR)
    build_gold(store, db_path, GOLD_SQL_DIR)
    conn = connect(db_path)
    try:
        report = run_quality(conn, CONTRACTS_DIR, reports, sample_limit=3)
        assert report.status == "pass"
        expected_start, expected_end, paid_orders, gmv_cents = conn.execute(
            """
            SELECT
                (SELECT MIN(date) FROM gold.daily_metrics
                 WHERE created_orders > 0 OR paid_orders > 0),
                (SELECT MAX(date) FROM gold.daily_metrics),
                (SELECT COUNT(*) FROM silver.orders WHERE status = 'paid'),
                (SELECT COALESCE(SUM(order_amount_cents), 0)::BIGINT
                 FROM silver.orders WHERE status = 'paid')
            """
        ).fetchone()
    finally:
        conn.close()
    monkeypatch.setenv("DATAPULSE_DB", str(db_path))
    monkeypatch.setenv(
        "DATAPULSE_QUALITY_REPORT", str(reports / "quality_report.json")
    )
    return {
        "db_path": db_path,
        "expected_start": expected_start,
        "expected_end": expected_end,
        "paid_orders": paid_orders,
        "gmv_cents": gmv_cents,
    }


def test_dashboard_renders_metrics_and_quality(
    dashboard_env: dict[str, object],
) -> None:
    at = AppTest.from_file(str(DASHBOARD_APP), default_timeout=30)
    at.run()
    assert not at.exception
    assert any("DataPulse" in title.value for title in at.title)

    metrics = {metric.label: metric.value for metric in at.metric}
    assert metrics["GMV"] == f"¥{int(dashboard_env['gmv_cents']) / 100:,.0f}"
    assert metrics["支付订单"] == f"{int(dashboard_env['paid_orders']):,}"
    assert metrics["门禁状态"] == "PASS"
    assert metrics["受检数据集"] == "8"
    assert metrics["检查项"] == "107"
    assert metrics["阻断失败 / 告警"] == "0 / 0"

    assert len(at.dataframe) >= 2
    assert at.sidebar.date_input[0].value == (
        dashboard_env["expected_start"],
        dashboard_env["expected_end"],
    )


def test_dashboard_date_filter_updates_metrics(
    dashboard_env: dict[str, object],
) -> None:
    at = AppTest.from_file(str(DASHBOARD_APP), default_timeout=30)
    at.run()
    end_date = dashboard_env["expected_end"]
    at.sidebar.date_input[0].set_value((end_date, end_date))
    at.run()
    assert not at.exception

    conn = connect(dashboard_env["db_path"])  # type: ignore[arg-type]
    try:
        expected_gmv, expected_orders = conn.execute(
            "SELECT gmv_cents, paid_orders FROM gold.daily_metrics WHERE date = ?",
            [end_date],
        ).fetchone()
    finally:
        conn.close()
    metrics = {metric.label: metric.value for metric in at.metric}
    assert metrics["GMV"] == f"¥{expected_gmv / 100:,.0f}"
    assert metrics["支付订单"] == f"{expected_orders:,}"


def test_dashboard_shows_helpful_error_when_db_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("DATAPULSE_DB", str(tmp_path / "missing.duckdb"))
    monkeypatch.setenv(
        "DATAPULSE_QUALITY_REPORT", str(tmp_path / "missing_report.json")
    )
    at = AppTest.from_file(str(DASHBOARD_APP), default_timeout=30)
    at.run()
    assert not at.exception
    assert any("无法读取 Gold 指标表" in error.value for error in at.error)
