from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

from datapulse.db import connect
from datapulse.generate import GeneratorConfig, generate_dataset
from datapulse.gold import build_gold
from datapulse.ingest import ingest_landing
from datapulse.transform import transform_warehouse

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACTS_DIR = REPO_ROOT / "contracts"
GOLD_SQL_DIR = REPO_ROOT / "sql" / "gold"


def _scalar(conn, sql: str) -> object:  # type: ignore[no-untyped-def]
    return conn.execute(sql).fetchone()[0]


@pytest.fixture(scope="module")
def gold_env(tmp_path_factory: pytest.TempPathFactory) -> SimpleNamespace:
    tmp = tmp_path_factory.mktemp("gold")
    config = GeneratorConfig(
        out_dir=tmp / "raw",
        days=4,
        sessions_per_day=300,
        users=150,
        products=40,
        seed=21,
        duplicate_rate=0.03,
        late_rate=0.06,
        bad_rate=0.03,
        end_date=date(2026, 12, 20),
    )
    manifest = generate_dataset(config)
    store = tmp / "warehouse"
    db_path = tmp / "warehouse.duckdb"
    ingest_landing(config.out_dir, store, db_path)
    transform_warehouse(store, db_path, CONTRACTS_DIR)
    summary = build_gold(store, db_path, GOLD_SQL_DIR)
    conn = connect(db_path)
    try:
        yield SimpleNamespace(
            conn=conn,
            manifest=manifest,
            summary=summary,
            store=store,
            db_path=db_path,
        )
    finally:
        conn.close()


def test_daily_metrics_reconcile_with_silver(gold_env: SimpleNamespace) -> None:
    conn = gold_env.conn
    manifest = gold_env.manifest
    assert gold_env.summary["paid_orders"] == manifest["orders"]["paid_rows"]
    assert gold_env.summary["gmv_cents"] == _scalar(
        conn,
        "SELECT COALESCE(SUM(order_amount_cents), 0)::BIGINT "
        "FROM silver.orders WHERE status = 'paid'",
    )

    gold_paid = {
        row[0]: tuple(row[1:])
        for row in conn.execute(
            "SELECT date, gmv_cents, paid_orders, paying_users, units_sold "
            "FROM gold.daily_metrics WHERE paid_orders > 0"
        ).fetchall()
    }
    silver_paid = {
        row[0]: tuple(row[1:])
        for row in conn.execute(
            "SELECT paid_date, SUM(order_amount_cents)::BIGINT, COUNT(*)::BIGINT, "
            "COUNT(DISTINCT user_id)::BIGINT, SUM(quantity)::BIGINT "
            "FROM silver.orders WHERE status = 'paid' AND paid_date IS NOT NULL "
            "GROUP BY paid_date"
        ).fetchall()
    }
    assert gold_paid == silver_paid

    assert _scalar(conn, "SELECT COUNT(*) FROM gold.daily_metrics") == _scalar(
        conn,
        """
        SELECT COUNT(*) FROM (
            SELECT event_date AS date FROM silver.events
            UNION
            SELECT paid_date FROM silver.orders WHERE paid_date IS NOT NULL
            UNION
            SELECT order_date FROM silver.orders
        )
        """,
    )
    assert _scalar(
        conn,
        "SELECT COUNT(*) FROM gold.daily_metrics "
        "WHERE aov_cents <> CASE WHEN paid_orders > 0 "
        "THEN ROUND(gmv_cents * 1.0 / paid_orders)::BIGINT ELSE 0 END",
    ) == 0
    assert _scalar(
        conn,
        "SELECT COALESCE(SUM(created_orders), 0) FROM gold.daily_metrics",
    ) == _scalar(conn, "SELECT COUNT(*) FROM silver.orders")
    assert _scalar(
        conn,
        "SELECT COALESCE(SUM(cancelled_orders), 0) FROM gold.daily_metrics",
    ) == _scalar(
        conn, "SELECT COUNT(*) FROM silver.orders WHERE status = 'cancelled'"
    )
    assert _scalar(
        conn,
        "SELECT COALESCE(SUM(sessions), 0) FROM gold.daily_metrics",
    ) == _scalar(conn, "SELECT COUNT(DISTINCT session_id) FROM silver.events")


def test_funnel_daily_reconcile_with_sessions(gold_env: SimpleNamespace) -> None:
    conn = gold_env.conn
    manifest = gold_env.manifest
    expected = conn.execute(
        """
        WITH session_flags AS (
            SELECT
                session_id,
                MAX(CASE WHEN event_type = 'page_view' THEN 1 ELSE 0 END) AS s1,
                MAX(CASE WHEN event_type = 'product_view' THEN 1 ELSE 0 END) AS s2,
                MAX(CASE WHEN event_type = 'add_to_cart' THEN 1 ELSE 0 END) AS s3,
                MAX(CASE WHEN event_type = 'checkout_started' THEN 1 ELSE 0 END)
                    AS s4,
                MAX(CASE WHEN event_type = 'order_paid' THEN 1 ELSE 0 END) AS s5
            FROM silver.events
            GROUP BY session_id
        ),
        funnel AS (
            SELECT
                s1 = 1 AS f1,
                (s1 = 1 AND s2 = 1) AS f2,
                (s1 = 1 AND s2 = 1 AND s3 = 1) AS f3,
                (s1 = 1 AND s2 = 1 AND s3 = 1 AND s4 = 1) AS f4,
                (s1 = 1 AND s2 = 1 AND s3 = 1 AND s4 = 1 AND s5 = 1) AS f5
            FROM session_flags
        )
        SELECT
            COUNT(*) FILTER (WHERE f1),
            COUNT(*) FILTER (WHERE f2),
            COUNT(*) FILTER (WHERE f3),
            COUNT(*) FILTER (WHERE f4),
            COUNT(*) FILTER (WHERE f5)
        FROM funnel
        """
    ).fetchone()
    stages = ["page_view", "product_view", "add_to_cart", "checkout_started", "order_paid"]
    gold = dict(
        conn.execute(
            "SELECT stage, SUM(sessions)::BIGINT FROM gold.funnel_daily GROUP BY stage"
        ).fetchall()
    )
    assert [gold[stage] for stage in stages] == list(expected)
    assert gold["page_view"] == _scalar(
        conn, "SELECT COUNT(DISTINCT session_id) FROM silver.events"
    )
    assert gold["order_paid"] == manifest["orders"]["paid_rows"]
    assert _scalar(
        conn,
        "SELECT COUNT(*) FROM ("
        "SELECT date FROM gold.funnel_daily GROUP BY date HAVING COUNT(*) <> 5)",
    ) == 0
    assert _scalar(
        conn,
        "SELECT COUNT(*) FROM ("
        "SELECT date, array_agg(stage_order ORDER BY stage_order) AS orders "
        "FROM gold.funnel_daily GROUP BY date) "
        "WHERE orders <> [1, 2, 3, 4, 5]",
    ) == 0
    assert _scalar(
        conn,
        """
        SELECT COUNT(*) FROM (
            SELECT
                conversion_from_previous,
                CASE
                    WHEN stage_order = 1 THEN 1.0
                    ELSE COALESCE(
                        ROUND(
                            sessions * 1.0
                            / NULLIF(
                                LAG(sessions) OVER (
                                    PARTITION BY date ORDER BY stage_order
                                ),
                                0
                            ),
                            6
                        ),
                        0.0
                    )
                END AS expected_rate
            FROM gold.funnel_daily
        )
        WHERE conversion_from_previous <> expected_rate
        """,
    ) == 0


def test_retention_cohort_reconcile(gold_env: SimpleNamespace) -> None:
    conn = gold_env.conn
    cohorts = conn.execute(
        "SELECT cohort_date, cohort_size FROM gold.retention_cohort "
        "WHERE day_number = 0 ORDER BY cohort_date"
    ).fetchall()
    expected_cohorts = conn.execute(
        """
        WITH paid AS (
            SELECT user_id, paid_date FROM silver.orders
            WHERE status = 'paid' AND paid_date IS NOT NULL
        ),
        first_paid AS (
            SELECT user_id, MIN(paid_date) AS cohort_date FROM paid GROUP BY user_id
        )
        SELECT cohort_date, COUNT(*) FROM first_paid GROUP BY cohort_date ORDER BY cohort_date
        """
    ).fetchall()
    assert cohorts == expected_cohorts
    assert sum(size for _, size in cohorts) == _scalar(
        conn,
        "SELECT COUNT(DISTINCT user_id) FROM silver.orders "
        "WHERE status = 'paid' AND paid_date IS NOT NULL",
    )
    assert _scalar(
        conn,
        "SELECT COUNT(*) FROM gold.retention_cohort "
        "WHERE day_number = 0 AND (retained_users <> cohort_size OR retention_rate <> 1.0)",
    ) == 0
    assert _scalar(
        conn,
        """
        WITH paid AS (
            SELECT user_id, paid_date FROM silver.orders
            WHERE status = 'paid' AND paid_date IS NOT NULL
        ),
        first_paid AS (
            SELECT user_id, MIN(paid_date) AS cohort_date FROM paid GROUP BY user_id
        ),
        activity AS (
            SELECT
                f.cohort_date,
                DATE_DIFF('day', f.cohort_date, p.paid_date) AS day_number,
                COUNT(DISTINCT p.user_id) AS retained_users
            FROM first_paid AS f
            JOIN paid AS p ON p.user_id = f.user_id
            GROUP BY 1, 2
        )
        SELECT COUNT(*) FROM gold.retention_cohort AS g
        LEFT JOIN activity AS a
            ON a.cohort_date = g.cohort_date AND a.day_number = g.day_number
        WHERE g.retained_users <> COALESCE(a.retained_users, 0)
           OR g.retention_rate <> ROUND(
               COALESCE(a.retained_users, 0) * 1.0 / g.cohort_size, 6
           )
        """,
    ) == 0
    assert _scalar(
        conn,
        "SELECT COUNT(*) FROM gold.retention_cohort AS g "
        "WHERE g.day_number > 0 AND g.cohort_date + g.day_number > "
        "(SELECT MAX(paid_date) FROM silver.orders WHERE status = 'paid')",
    ) == 0
    assert _scalar(conn, "SELECT COUNT(*) FROM gold.retention_cohort") > 0


def test_hourly_metrics_reconcile(gold_env: SimpleNamespace) -> None:
    conn = gold_env.conn
    assert _scalar(
        conn, "SELECT COALESCE(SUM(events), 0) FROM gold.hourly_metrics"
    ) == _scalar(conn, "SELECT COUNT(*) FROM silver.events")
    assert _scalar(
        conn, "SELECT COALESCE(SUM(paid_orders), 0) FROM gold.hourly_metrics"
    ) == _scalar(conn, "SELECT COUNT(*) FROM silver.orders WHERE status = 'paid'")
    assert _scalar(
        conn, "SELECT COALESCE(SUM(gmv_cents), 0) FROM gold.hourly_metrics"
    ) == _scalar(
        conn,
        "SELECT COALESCE(SUM(order_amount_cents), 0)::BIGINT "
        "FROM silver.orders WHERE status = 'paid'",
    )
    assert _scalar(
        conn,
        "SELECT COUNT(*) FROM ("
        "SELECT date, hour FROM gold.hourly_metrics GROUP BY date, hour "
        "HAVING COUNT(*) > 1)",
    ) == 0
    assert _scalar(
        conn,
        "SELECT COUNT(*) FROM gold.hourly_metrics WHERE hour < 0 OR hour > 23",
    ) == 0
    assert _scalar(
        conn,
        "SELECT COUNT(*) FROM gold.hourly_metrics "
        "WHERE (paid_orders > 0 AND gmv_cents = 0) OR (gmv_cents > 0 AND paid_orders = 0)",
    ) == 0


def test_build_gold_requires_silver(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="transform"):
        build_gold(tmp_path / "warehouse", tmp_path / "db.duckdb", GOLD_SQL_DIR)


def test_build_gold_requires_sql_models(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="Gold SQL"):
        build_gold(tmp_path / "warehouse", tmp_path / "db.duckdb", tmp_path / "missing")
