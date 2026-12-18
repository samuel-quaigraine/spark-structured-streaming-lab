-- =============================================================================
-- Purpose   : Analytics & operational schema for Kloud Kart live shopper feed.
-- Inputs    : Applied once (idempotently) against PostgreSQL 16 (`kloudkart`).
-- Outputs   : Tables `events`, `scoreboard`, `quarantine`, `duplicate_events`,
--             `processed_batches`, `ingest_log`, and `pipeline_runs`.
-- Run order : Run before starting `jobs/stream_events.py` or `jobs/load_test.py`.
-- Edge cases:
--   1. Idempotent DDL (`CREATE TABLE IF NOT EXISTS`, `CREATE INDEX IF NOT EXISTS`).
--   2. Unbounded duplicate horizon via `events(event_id)` PRIMARY KEY.
--   3. Drill 2 batch_id=0 reset protection via `processed_batches(query_id, batch_id)`.
--   4. Drill 2 full-day file re-read idempotence via UNIQUE `(source_file, source_row_num)`
--      on `quarantine` and `duplicate_events`, and `source_file` PK on `ingest_log`.
--   5. Guest shoppers (`customer_id IS NULL`) allowed; malformed prices/quantities/times
--      blocked by CHECK constraints on `events` and routed to `quarantine`.
-- =============================================================================

-- Raw validated shopper events, normalized to UTC and Ghana cedis (GHS).
CREATE TABLE IF NOT EXISTS events (
    event_id               TEXT             PRIMARY KEY,
    event_time             TIMESTAMPTZ      NOT NULL,
    event_minute           TIMESTAMPTZ      NOT NULL,
    session_id             TEXT             NOT NULL CHECK (btrim(session_id) <> ''),
    customer_id            TEXT,
    product_id             INTEGER          NOT NULL CHECK (product_id > 0),
    category               TEXT             NOT NULL CHECK (
                               category IN (
                                   'Phones and Accessories',
                                   'Appliances',
                                   'Fashion',
                                   'Groceries'
                               )
                           ),
    event_type             TEXT             NOT NULL CHECK (
                               event_type IN ('view', 'add_to_cart', 'purchase')
                           ),
    quantity               INTEGER          NOT NULL CHECK (quantity > 0),
    unit_price_ghs         NUMERIC(12, 2)   NOT NULL CHECK (unit_price_ghs > 0),
    raw_currency           TEXT             NOT NULL CHECK (raw_currency IN ('GHS', 'GHp')),
    device                 TEXT             NOT NULL,
    city                   TEXT             NOT NULL,
    ab_variant             TEXT,
    source_file            TEXT             NOT NULL,
    source_row_num         INTEGER          NOT NULL CHECK (source_row_num > 0),
    landed_at              TIMESTAMPTZ      NOT NULL,
    lateness_seconds       DOUBLE PRECISION NOT NULL,
    is_late_beyond_theta   BOOLEAN          NOT NULL DEFAULT FALSE,
    ingested_at            TIMESTAMPTZ      NOT NULL DEFAULT clock_timestamp()
);

COMMENT ON TABLE events IS
    'Validated, deduplicated Kloud Kart shopper events keyed by event_id (unbounded dedupe horizon; prices normalized to GHS; timestamps in UTC).';
COMMENT ON COLUMN events.event_minute IS
    'UTC minute bucket date_trunc(''minute'', event_time) driving the live category scoreboard.';
COMMENT ON COLUMN events.unit_price_ghs IS
    'Unit price in Ghana cedis (GHS); GHp rows are divided by 100 on ingest.';
COMMENT ON COLUMN events.is_late_beyond_theta IS
    'True when (landed_at - event_time) exceeds the defended late-data threshold theta; kept in raw events so Finance daily totals stay exact.';

-- Index supporting Finance UTC daily purchase reconciliation and time-window queries.
CREATE INDEX IF NOT EXISTS idx_events_type_time
    ON events (event_type, event_time);

-- Index supporting fast scoreboard verification and Drill 2 scoreboard rebuilds.
CREATE INDEX IF NOT EXISTS idx_events_minute_cat_type
    ON events (event_minute, category, event_type);

-- Index supporting file-level reconciliation anti-joins.
CREATE INDEX IF NOT EXISTS idx_events_source_file
    ON events (source_file, source_row_num);


-- Live per-category minute scoreboard updated atomically from newly inserted events only.
CREATE TABLE IF NOT EXISTS scoreboard (
    window_minute            TIMESTAMPTZ    NOT NULL,
    category                 TEXT           NOT NULL,
    event_type               TEXT           NOT NULL CHECK (
                                 event_type IN ('view', 'add_to_cart', 'purchase')
                             ),
    event_count              BIGINT         NOT NULL CHECK (event_count >= 0),
    revenue_ghs              NUMERIC(14, 2) NOT NULL DEFAULT 0 CHECK (revenue_ghs >= 0),
    late_beyond_theta_count  BIGINT         NOT NULL DEFAULT 0 CHECK (late_beyond_theta_count >= 0),
    updated_at               TIMESTAMPTZ    NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (window_minute, category, event_type)
);

COMMENT ON TABLE scoreboard IS
    'Live per-minute, per-category funnel counts (views, cart adds, purchases) and purchase revenue in GHS, incremented strictly by newly inserted events (RETURNING).';


-- Malformed or contract-violating rows isolated with explicit rejection reasons.
CREATE TABLE IF NOT EXISTS quarantine (
    quarantine_id   BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_file     TEXT         NOT NULL,
    source_row_num  INTEGER      NOT NULL CHECK (source_row_num > 0),
    reason          TEXT         NOT NULL,
    raw_payload     TEXT         NOT NULL,
    landed_at       TIMESTAMPTZ  NOT NULL,
    quarantined_at  TIMESTAMPTZ  NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_quarantine_file_row UNIQUE (source_file, source_row_num)
);

COMMENT ON TABLE quarantine IS
    'Malformed CSV rows rejected during parsing or validation, keyed uniquely by (source_file, source_row_num) with explicit reason so nothing is silently dropped.';


-- Valid rows rejected because event_id already existed in `events` (H1, H2, H3).
CREATE TABLE IF NOT EXISTS duplicate_events (
    duplicate_id    BIGINT       GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id        TEXT         NOT NULL,
    source_file     TEXT         NOT NULL,
    source_row_num  INTEGER      NOT NULL CHECK (source_row_num > 0),
    reason          TEXT         NOT NULL CHECK (
                        reason IN (
                            'same_file_repeat',
                            'resent_id_different_payload',
                            'cross_file_replay'
                        )
                    ),
    landed_at       TIMESTAMPTZ  NOT NULL,
    detected_at     TIMESTAMPTZ  NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT uq_duplicate_file_row UNIQUE (source_file, source_row_num)
);

COMMENT ON TABLE duplicate_events IS
    'Audit log of duplicate event_id arrivals rejected from `events`, enabling exact 1-to-1 file-row reconciliation across intra-file copies, altered resends, and whole-file re-uploads.';


-- Micro-batch sentinel namespaced by (query_id, batch_id) to survive Drill 1 & Drill 2.
CREATE TABLE IF NOT EXISTS processed_batches (
    query_id          TEXT             NOT NULL,
    batch_id          BIGINT           NOT NULL CHECK (batch_id >= 0),
    files_in_batch    INTEGER          NOT NULL CHECK (files_in_batch >= 0),
    input_rows        INTEGER          NOT NULL CHECK (input_rows >= 0),
    inserted_rows     INTEGER          NOT NULL CHECK (inserted_rows >= 0),
    duplicate_rows    INTEGER          NOT NULL CHECK (duplicate_rows >= 0),
    quarantined_rows  INTEGER          NOT NULL CHECK (quarantined_rows >= 0),
    batch_duration_ms DOUBLE PRECISION NOT NULL DEFAULT 0,
    committed_at      TIMESTAMPTZ      NOT NULL,
    PRIMARY KEY (query_id, batch_id)
);

COMMENT ON TABLE processed_batches IS
    'Atomic micro-batch execution sentinel keyed by (query_id, batch_id); prevents duplicate side-effects on same-checkpoint crash replay while avoiding batch_id=0 collisions on new checkpoints.';


-- Per-file freshness and row-outcome ledger driving latency_report.md and freshness_check.py.
CREATE TABLE IF NOT EXISTS ingest_log (
    source_file       TEXT             PRIMARY KEY,
    query_id          TEXT             NOT NULL,
    batch_id          BIGINT           NOT NULL,
    landed_at         TIMESTAMPTZ      NOT NULL,
    committed_at      TIMESTAMPTZ      NOT NULL,
    freshness_seconds DOUBLE PRECISION NOT NULL,
    total_rows        INTEGER          NOT NULL CHECK (total_rows >= 0),
    inserted_rows     INTEGER          NOT NULL CHECK (inserted_rows >= 0),
    duplicate_rows    INTEGER          NOT NULL CHECK (duplicate_rows >= 0),
    quarantined_rows  INTEGER          NOT NULL CHECK (quarantined_rows >= 0)
);

COMMENT ON TABLE ingest_log IS
    'Per-file landed-to-queryable latency (committed_at via clock_timestamp() minus landed_at via file mtime) and reconciling row counts.';

CREATE INDEX IF NOT EXISTS idx_ingest_log_committed_at
    ON ingest_log (committed_at);


-- Operational run log for batch utilities, reconciliations, and load tests.
CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id        TEXT         NOT NULL,
    step          TEXT         NOT NULL,
    started_at    TIMESTAMPTZ  NOT NULL DEFAULT clock_timestamp(),
    finished_at   TIMESTAMPTZ,
    rows_affected BIGINT,
    status        TEXT         NOT NULL CHECK (status IN ('running', 'ok', 'failed')),
    error_detail  TEXT,
    PRIMARY KEY (run_id, step)
);

COMMENT ON TABLE pipeline_runs IS
    'Structured operational execution audit log recording start, end, row counts, and failure context without storing credentials or PII.';
