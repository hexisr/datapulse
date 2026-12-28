WITH paid AS (
    SELECT user_id, paid_date
    FROM silver.orders
    WHERE status = 'paid' AND paid_date IS NOT NULL
),
first_paid AS (
    SELECT user_id, MIN(paid_date) AS cohort_date
    FROM paid
    GROUP BY user_id
),
cohort_sizes AS (
    SELECT cohort_date, COUNT(*)::BIGINT AS cohort_size
    FROM first_paid
    GROUP BY cohort_date
),
max_paid AS (
    SELECT MAX(paid_date) AS max_date FROM paid
),
offsets AS (
    SELECT * FROM (VALUES (0), (1), (2), (3), (4), (5), (6), (7))
        AS t(day_number)
),
cohort_days AS (
    SELECT
        c.cohort_date,
        c.cohort_size,
        o.day_number
    FROM cohort_sizes AS c
    CROSS JOIN offsets AS o
    CROSS JOIN max_paid AS m
    WHERE c.cohort_date + o.day_number <= m.max_date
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
SELECT
    cd.cohort_date,
    cd.day_number::INTEGER AS day_number,
    cd.cohort_size,
    COALESCE(a.retained_users, 0)::BIGINT AS retained_users,
    ROUND(
        COALESCE(a.retained_users, 0) * 1.0 / cd.cohort_size, 6
    )::DOUBLE AS retention_rate
FROM cohort_days AS cd
LEFT JOIN activity AS a
    ON a.cohort_date = cd.cohort_date
   AND a.day_number = cd.day_number
ORDER BY cd.cohort_date, cd.day_number
