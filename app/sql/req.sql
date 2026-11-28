-- PostgreSQL dialect (same results as app/transformation.py).
-- Run: psql -v ON_ERROR_STOP=1 -h <host> -U <user> -d licenses_db -f app/sql/req.sql

-- changed_clean: if a license has several changes on the same day, keep the one with the highest id. This assumes ids increase in event order.
-- initial_state: turns each creation row into a state row, with id = -1 so it sorts before any real change.
-- filtered_initial: drops the creation row when a change happened on the same day, so the change wins.
-- states: the union of 1 and 3, giving each license’s timeline.
-- states_dedup: dedups again by (license, date). This is redundant, because steps 1 and 3 already guarantee one row per (license, date).
-- calendar: generate_series gives every day from the first event to the last.
-- 7–8. grid: every (day, license) pair from the license’s creation day on.
-- joined / daily_states: forward fill, giving each license’s state on every day.
-- 10–11. Counts and price per (day, type):
-- active = renewable
-- inactive = not renewable
-- price = sum of the active licenses’ prices
-- 12–13. Full (day × type) grid: missing combinations get 0 (COALESCE).
-- Daily diffs: LAG gives the change from the previous day. The first day is set to 0.

WITH

-- 1. Clean changes (keep last per license_id + date)
changed_clean AS (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (
                   PARTITION BY license_id, date
                   ORDER BY id DESC
               ) AS rn
        FROM license_changes
    ) ranked_changes
    WHERE rn = 1
),

-- 2. Initial states
initial_state AS (
    SELECT
        id AS license_id,
        creation_date::date AS date,
        renewable,
        price,
        type,
        -1 AS id
    FROM initial_licenses
),

-- 3. Remove initial rows if change exists same day
filtered_initial AS (
    SELECT *
    FROM initial_state i
    WHERE NOT EXISTS (
        SELECT 1
        FROM changed_clean c
        WHERE c.license_id = i.license_id
          AND c.date::date = i.date
    )
),

-- 4. Unified states
states AS (
    SELECT c.license_id, c.date::date AS date, c.renewable, c.price, c.type, c.id FROM changed_clean c
    UNION ALL
    SELECT license_id, date, renewable, price, type, id FROM filtered_initial
),

-- 5. Deduplicate (keep last per license/date)
states_dedup AS (
    SELECT *
    FROM (
        SELECT *,
               ROW_NUMBER() OVER (
                   PARTITION BY license_id, date
                   ORDER BY id DESC
               ) AS rn
        FROM states
    ) ranked_states
    WHERE rn = 1
),

-- 6. Calendar
date_bounds AS (
    SELECT MIN(date) AS min_date, MAX(date) AS max_date FROM states_dedup
),

calendar AS (
    SELECT d::date AS date
    FROM date_bounds,
         generate_series(min_date, max_date, interval '1 day') AS d
),

-- 7. Licenses with creation date
licenses AS (
    SELECT id AS license_id, creation_date::date AS creation_date
    FROM initial_licenses
),

-- 8. Full grid (date × license) AFTER creation
grid AS (
    SELECT
        c.date,
        l.license_id
    FROM calendar c
    JOIN licenses l
      ON c.date >= l.creation_date
),

-- 9. Forward-fill using latest known state
joined AS (
    SELECT
        g.license_id,
        g.date,
        s.renewable,
        s.type,
        s.price,
        ROW_NUMBER() OVER (
            PARTITION BY g.license_id, g.date
            ORDER BY s.date DESC, s.id DESC
        ) AS rn
    FROM grid g
    LEFT JOIN states_dedup s
        ON s.license_id = g.license_id
       AND s.date <= g.date
),

daily_states AS (
    SELECT
        license_id,
        date,
        renewable,
        type,
        price
    FROM joined
    WHERE rn = 1
      AND renewable IS NOT NULL
),

-- 10. Counts (active / inactive)
counts AS (
    SELECT
        date,
        type,
        SUM(CASE WHEN renewable THEN 1 ELSE 0 END) AS active_license_count,
        SUM(CASE WHEN NOT renewable THEN 1 ELSE 0 END) AS inactive_license_count
    FROM daily_states
    GROUP BY date, type
),

-- 11. Price
price AS (
    SELECT
        date,
        type,
        SUM(CASE WHEN renewable THEN price ELSE 0 END) AS active_license_price
    FROM daily_states
    GROUP BY date, type
),

-- 12. Build full date × type grid
types AS (
    SELECT DISTINCT type FROM daily_states
),

date_type_grid AS (
    SELECT c.date, t.type
    FROM calendar c
    CROSS JOIN types t
),

-- 13. Combine
final AS (
    SELECT
        g.date,
        g.type,
        COALESCE(c.active_license_count, 0) AS active_license_count,
        COALESCE(c.inactive_license_count, 0) AS inactive_license_count,
        COALESCE(p.active_license_price, 0) AS active_license_price
    FROM date_type_grid g
    LEFT JOIN counts c
        ON g.date = c.date AND g.type = c.type
    LEFT JOIN price p
        ON g.date = p.date AND g.type = p.type
),

-- 14. Diffs
final_with_diff AS (
    SELECT
        date,
        type,
        active_license_count,
        active_license_price,
        inactive_license_count,

        COALESCE(
            active_license_count
            - LAG(active_license_count) OVER (PARTITION BY type ORDER BY date),
            0
        ) AS daily_active_diff,

        COALESCE(
            active_license_price
            - LAG(active_license_price) OVER (PARTITION BY type ORDER BY date),
            0
        ) AS daily_price_diff,

        COALESCE(
            inactive_license_count
            - LAG(inactive_license_count) OVER (PARTITION BY type ORDER BY date),
            0
        ) AS daily_inactive_diff

    FROM final
)

-- 15. Final output
SELECT
    date,
    type,
    active_license_count,
    active_license_price,
    inactive_license_count,
    daily_active_diff,
    daily_price_diff,
    daily_inactive_diff
FROM final_with_diff
ORDER BY date, type;
