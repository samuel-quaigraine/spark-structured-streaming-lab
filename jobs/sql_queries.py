#!/usr/bin/env python3
"""Parameterized SQL statements and CTE queries for Kloud Kart batch writes and proofs.

Purpose:
  Centralizes multi-line PostgreSQL CTEs so `write_batch.py` and `reconcile_feed.py`
  remain compact (< 250 lines) and single-responsibility per `context/conventions.md`.
"""
from __future__ import annotations

STAGING_DDL = """
CREATE TEMP TABLE staging_events (
    event_id             TEXT,
    event_time           TIMESTAMPTZ,
    event_minute         TIMESTAMPTZ,
    session_id           TEXT,
    customer_id          TEXT,
    product_id           INTEGER,
    category             TEXT,
    event_type           TEXT,
    quantity             INTEGER,
    unit_price_ghs       NUMERIC(12, 2),
    raw_currency         TEXT,
    device               TEXT,
    city                 TEXT,
    ab_variant           TEXT,
    source_file          TEXT,
    source_row_num       INTEGER,
    landed_at            TIMESTAMPTZ,
    lateness_seconds     DOUBLE PRECISION,
    is_late_beyond_theta BOOLEAN
) ON COMMIT DROP;
"""

BULK_INSERT_EVENTS_AND_SCOREBOARD = """
WITH inserted AS (
    INSERT INTO events (
        event_id, event_time, event_minute, session_id, customer_id,
        product_id, category, event_type, quantity, unit_price_ghs,
        raw_currency, device, city, ab_variant, source_file,
        source_row_num, landed_at, lateness_seconds, is_late_beyond_theta
    )
    SELECT
        event_id, event_time, event_minute, session_id, customer_id,
        product_id, category, event_type, quantity, unit_price_ghs,
        raw_currency, device, city, ab_variant, source_file,
        source_row_num, landed_at, lateness_seconds, is_late_beyond_theta
    FROM staging_events
    ORDER BY source_file, source_row_num
    ON CONFLICT (event_id) DO NOTHING
    RETURNING event_id, event_minute, category, event_type,
              quantity, unit_price_ghs, is_late_beyond_theta, source_file
),
sb_deltas AS (
    SELECT
        event_minute AS window_minute,
        category,
        event_type,
        COUNT(*)::bigint AS delta_count,
        SUM(CASE WHEN event_type = 'purchase'
                 THEN quantity * unit_price_ghs ELSE 0 END)::numeric(14, 2) AS delta_rev,
        SUM(CASE WHEN is_late_beyond_theta THEN 1 ELSE 0 END)::bigint AS delta_late
    FROM inserted
    GROUP BY event_minute, category, event_type
),
sb_upsert AS (
    INSERT INTO scoreboard (
        window_minute, category, event_type,
        event_count, revenue_ghs, late_beyond_theta_count, updated_at
    )
    SELECT
        window_minute, category, event_type,
        delta_count, delta_rev, delta_late, clock_timestamp()
    FROM sb_deltas
    ON CONFLICT (window_minute, category, event_type) DO UPDATE SET
        event_count = scoreboard.event_count + EXCLUDED.event_count,
        revenue_ghs = scoreboard.revenue_ghs + EXCLUDED.revenue_ghs,
        late_beyond_theta_count = scoreboard.late_beyond_theta_count + EXCLUDED.late_beyond_theta_count,
        updated_at = clock_timestamp()
)
SELECT event_id, source_file FROM inserted;
"""

LOG_CONFLICT_DUPLICATES = """
INSERT INTO duplicate_events (event_id, source_file, source_row_num, reason, landed_at)
SELECT
    s.event_id,
    s.source_file,
    s.source_row_num,
    CASE
        WHEN s.source_file = e.source_file THEN 'same_file_repeat'
        WHEN (
            s.event_time = e.event_time
            AND s.session_id = e.session_id
            AND s.customer_id IS NOT DISTINCT FROM e.customer_id
            AND s.product_id = e.product_id
            AND s.category = e.category
            AND s.event_type = e.event_type
            AND s.quantity = e.quantity
            AND s.unit_price_ghs = e.unit_price_ghs
            AND s.device = e.device
            AND s.city = e.city
        ) THEN 'cross_file_replay'
        ELSE 'resent_id_different_payload'
    END AS reason,
    s.landed_at
FROM staging_events s
JOIN events e ON e.event_id = s.event_id
WHERE NOT (s.source_file = e.source_file AND s.source_row_num = e.source_row_num)
ON CONFLICT (source_file, source_row_num) DO NOTHING
RETURNING source_file;
"""

SCOREBOARD_INVARIANT_SQL = """
WITH derived AS (
    SELECT
        event_minute AS window_minute,
        category,
        event_type,
        COUNT(*)::bigint AS event_count,
        SUM(CASE WHEN event_type = 'purchase'
                 THEN quantity * unit_price_ghs ELSE 0 END)::numeric(14, 2) AS revenue_ghs
    FROM events
    GROUP BY event_minute, category, event_type
),
sb AS (
    SELECT window_minute, category, event_type, event_count, revenue_ghs
    FROM scoreboard
),
sb_minus_derived AS (
    SELECT 'scoreboard_not_in_derived' AS diff_side, * FROM sb
    EXCEPT ALL
    SELECT 'scoreboard_not_in_derived' AS diff_side, * FROM derived
),
derived_minus_sb AS (
    SELECT 'derived_not_in_scoreboard' AS diff_side, * FROM derived
    EXCEPT ALL
    SELECT 'derived_not_in_scoreboard' AS diff_side, * FROM sb
)
SELECT diff_side, window_minute::text, category, event_type, event_count, revenue_ghs::text
FROM sb_minus_derived
UNION ALL
SELECT diff_side, window_minute::text, category, event_type, event_count, revenue_ghs::text
FROM derived_minus_sb;
"""

FINANCE_DAILY_SQL = """
SELECT
    (event_time AT TIME ZONE 'UTC')::date::text AS utc_day,
    COUNT(*)::bigint AS purchase_orders,
    SUM(quantity)::bigint AS units_sold,
    COALESCE(SUM(quantity * unit_price_ghs), 0)::numeric(14, 2)::text AS purchase_revenue_ghs,
    SUM(CASE WHEN is_late_beyond_theta THEN 1 ELSE 0 END)::bigint AS late_purchases_included
FROM events
WHERE event_type = 'purchase'
GROUP BY (event_time AT TIME ZONE 'UTC')::date
ORDER BY utc_day;
"""
