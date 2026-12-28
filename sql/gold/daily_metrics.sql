WITH event_daily AS (
    SELECT
        event_date AS date,
        COUNT(*)::BIGINT AS events,
        COUNT(DISTINCT session_id)::BIGINT AS sessions,
        COUNT(DISTINCT user_id)::BIGINT AS active_users,
        COUNT(DISTINCT CASE WHEN event_type = 'order_paid'
                            THEN session_id END)::BIGINT AS paid_sessions
    FROM silver.events
    GROUP BY event_date
),
paid_orders_daily AS (
    SELECT
        paid_date AS date,
        COUNT(*)::BIGINT AS paid_orders,
        COUNT(DISTINCT user_id)::BIGINT AS paying_users,
        SUM(quantity)::BIGINT AS units_sold,
        SUM(order_amount_cents)::BIGINT AS gmv_cents
    FROM silver.orders
    WHERE status = 'paid' AND paid_date IS NOT NULL
    GROUP BY paid_date
),
created_orders_daily AS (
    SELECT
        order_date AS date,
        COUNT(*)::BIGINT AS created_orders,
        COUNT(*) FILTER (WHERE status = 'cancelled')::BIGINT AS cancelled_orders
    FROM silver.orders
    GROUP BY order_date
),
all_dates AS (
    SELECT date FROM event_daily
    UNION
    SELECT date FROM paid_orders_daily
    UNION
    SELECT date FROM created_orders_daily
)
SELECT
    d.date,
    COALESCE(p.gmv_cents, 0)::BIGINT AS gmv_cents,
    COALESCE(p.paid_orders, 0)::BIGINT AS paid_orders,
    COALESCE(p.paying_users, 0)::BIGINT AS paying_users,
    COALESCE(p.units_sold, 0)::BIGINT AS units_sold,
    CASE WHEN COALESCE(p.paid_orders, 0) > 0
         THEN ROUND(COALESCE(p.gmv_cents, 0) * 1.0 / p.paid_orders)::BIGINT
         ELSE 0 END AS aov_cents,
    COALESCE(c.created_orders, 0)::BIGINT AS created_orders,
    COALESCE(c.cancelled_orders, 0)::BIGINT AS cancelled_orders,
    CASE WHEN COALESCE(c.created_orders, 0) > 0
         THEN ROUND(
             COALESCE(c.cancelled_orders, 0) * 1.0 / c.created_orders, 6
         )
         ELSE 0.0 END::DOUBLE AS cancel_rate,
    COALESCE(e.events, 0)::BIGINT AS events,
    COALESCE(e.sessions, 0)::BIGINT AS sessions,
    COALESCE(e.active_users, 0)::BIGINT AS active_users,
    CASE WHEN COALESCE(e.sessions, 0) > 0
         THEN ROUND(
             COALESCE(e.paid_sessions, 0) * 1.0 / e.sessions, 6
         )
         ELSE 0.0 END::DOUBLE AS session_conversion_rate
FROM all_dates AS d
LEFT JOIN paid_orders_daily AS p ON p.date = d.date
LEFT JOIN created_orders_daily AS c ON c.date = d.date
LEFT JOIN event_daily AS e ON e.date = d.date
ORDER BY d.date
