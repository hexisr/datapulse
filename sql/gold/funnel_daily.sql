WITH session_flags AS (
    SELECT
        event_date AS date,
        session_id,
        MAX(CASE WHEN event_type = 'page_view' THEN 1 ELSE 0 END) AS has_page_view,
        MAX(CASE WHEN event_type = 'product_view' THEN 1 ELSE 0 END) AS has_product_view,
        MAX(CASE WHEN event_type = 'add_to_cart' THEN 1 ELSE 0 END) AS has_add_to_cart,
        MAX(CASE WHEN event_type = 'checkout_started' THEN 1 ELSE 0 END)
            AS has_checkout_started,
        MAX(CASE WHEN event_type = 'order_paid' THEN 1 ELSE 0 END) AS has_order_paid
    FROM silver.events
    GROUP BY event_date, session_id
),
session_funnel AS (
    SELECT
        date,
        session_id,
        has_page_view = 1 AS s1,
        (has_page_view = 1 AND has_product_view = 1) AS s2,
        (has_page_view = 1 AND has_product_view = 1
            AND has_add_to_cart = 1) AS s3,
        (has_page_view = 1 AND has_product_view = 1
            AND has_add_to_cart = 1 AND has_checkout_started = 1) AS s4,
        (has_page_view = 1 AND has_product_view = 1
            AND has_add_to_cart = 1 AND has_checkout_started = 1
            AND has_order_paid = 1) AS s5
    FROM session_flags
),
stage_counts AS (
    SELECT date, 1 AS stage_order, 'page_view' AS stage,
           COUNT(*) FILTER (WHERE s1)::BIGINT AS sessions
    FROM session_funnel GROUP BY date
    UNION ALL
    SELECT date, 2, 'product_view', COUNT(*) FILTER (WHERE s2)
    FROM session_funnel GROUP BY date
    UNION ALL
    SELECT date, 3, 'add_to_cart', COUNT(*) FILTER (WHERE s3)
    FROM session_funnel GROUP BY date
    UNION ALL
    SELECT date, 4, 'checkout_started', COUNT(*) FILTER (WHERE s4)
    FROM session_funnel GROUP BY date
    UNION ALL
    SELECT date, 5, 'order_paid', COUNT(*) FILTER (WHERE s5)
    FROM session_funnel GROUP BY date
)
SELECT
    date,
    stage_order,
    stage,
    sessions,
    CASE
        WHEN stage_order = 1 THEN 1.0
        ELSE COALESCE(
            ROUND(
                sessions * 1.0
                / NULLIF(LAG(sessions) OVER (PARTITION BY date ORDER BY stage_order), 0),
                6
            ),
            0.0
        )
    END::DOUBLE AS conversion_from_previous,
    COALESCE(
        ROUND(
            sessions * 1.0
            / NULLIF(
                FIRST_VALUE(sessions) OVER (PARTITION BY date ORDER BY stage_order), 0
            ),
            6
        ),
        0.0
    )::DOUBLE AS conversion_from_first
FROM stage_counts
ORDER BY date, stage_order
