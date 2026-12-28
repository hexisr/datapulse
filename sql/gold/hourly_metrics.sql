WITH event_hours AS (
    SELECT
        event_date AS date,
        EXTRACT(
            HOUR FROM (event_time AT TIME ZONE 'Asia/Shanghai')
        )::INTEGER AS hour,
        COUNT(*)::BIGINT AS events,
        COUNT(DISTINCT user_id)::BIGINT AS active_users,
        COUNT(DISTINCT session_id)::BIGINT AS sessions
    FROM silver.events
    GROUP BY 1, 2
),
paid_hours AS (
    SELECT
        paid_date AS date,
        EXTRACT(
            HOUR FROM (paid_at AT TIME ZONE 'Asia/Shanghai')
        )::INTEGER AS hour,
        COUNT(*)::BIGINT AS paid_orders,
        COUNT(DISTINCT user_id)::BIGINT AS paying_users,
        SUM(order_amount_cents)::BIGINT AS gmv_cents
    FROM silver.orders
    WHERE status = 'paid' AND paid_date IS NOT NULL
    GROUP BY 1, 2
)
SELECT
    COALESCE(e.date, p.date) AS date,
    COALESCE(e.hour, p.hour)::INTEGER AS hour,
    COALESCE(e.events, 0)::BIGINT AS events,
    COALESCE(e.active_users, 0)::BIGINT AS active_users,
    COALESCE(e.sessions, 0)::BIGINT AS sessions,
    COALESCE(p.paid_orders, 0)::BIGINT AS paid_orders,
    COALESCE(p.paying_users, 0)::BIGINT AS paying_users,
    COALESCE(p.gmv_cents, 0)::BIGINT AS gmv_cents
FROM event_hours AS e
FULL OUTER JOIN paid_hours AS p
    ON e.date = p.date AND e.hour = p.hour
ORDER BY date, hour
