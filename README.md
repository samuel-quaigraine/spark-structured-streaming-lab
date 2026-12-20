# Kloud Kart — Live Shopper Activity Pipeline

Live shopper analytics pipeline for **Kloud Kart** built on **Spark 4.1.3** (`2 CPU / 4 GiB` container, `2 GiB` driver) and **PostgreSQL 16.16**, with optional **Redpanda (Kafka API)** and **Mailpit** profiles.

It delivers live shopper events (views, cart adds, purchases) and a per-category minute scoreboard under **≤ 30 s** freshness, isolates malformed records with explicit reasons, and proves exact duplicate-safety against whole-afternoon re-uploads and crash recovery drills.

---

## Key Outcomes (Measured on `2 CPU / 4 GiB`)

- **Freshness (`p95 ≤ 30 s` with zero sustained backlog growth):** Met on normal traffic, flash sales, `90-min` soak (`p95 = 8.40 s`, `99.89% ≤ 30 s`), and up to `3,000 ev/s` (`p95 = 27.61 s`, `99.76% ≤ 30 s`) (see [latency_report.md](latency_report.md) for all headline `p50`/`p95`/`max` figures and fitted parameters $a, b, c$).
- **Zero Double-Counting (Raw & Scoreboard):** Proven across `690` landed CSVs (`54,774` rows, including `230` re-uploaded afternoon files) with `0` anti-join differences and `0` scoreboard symmetric differences ([reconcile_report.html](reports/reconcile_report.html)).
- **Data Quality & Revenue Protection:** Eliminated **+GHS 3,229,028.55** in unconverted pesewa (`GHp`) overstatement, quarantined `1,532` malformed rows with explicit reasons, and retained all valid late events ($\theta = 25\text{ min}$, `99.591%` coverage) for Finance parity ([data_findings.md](data_findings.md)).
- **Architecture Verdict ("Is Spark justified?"):** Measured head-to-head against a simpler `5 s` Python polling script ([ADR-004](decisions/ADR-004-is-spark-justified-at-this-volume.md)); on a single `2 CPU / 4 GiB` machine, `simple_poller.py` wins on speed at every rate up to `6,000 ev/s` (`p95 = 7.12 s`) and breaks at **`12,000 ev/s`** (`processed = 9,837.6 ev/s`, `p95 = 68.29 s`), while Spark breaks at **`4,000 ev/s`** (`p95 = 98.69 s`, validating $\lambda^* \approx 3,683\text{ ev/s}$). Spark's value is checkpointed replay, schema contract, minimal-change queue swap ([ADR-006](decisions/ADR-006-queue-swap-redpanda.md)), and scale-out beyond one machine.
- **Operations & Drills:** External freshness monitor (`jobs/freshness_check.py`) catches stopped jobs within `~17 s` past SLA without flash-sale floods; both Drill 1 (`SIGKILL` mid-batch) and Drill 2 (checkpoint-breaking upgrade) recovered with `0` lost or doubled rows ([runbook.md](runbook.md), [postmortem.md](postmortem.md)).

---

## Quick Start

1. **Configure credentials locally** (copy `.env.example` to `.env` and fill `POSTGRES_PASSWORD` and `PGPASSWORD`; `.env` is gitignored and never committed):
   ```bash
   cp .env.example .env
   ```
2. **Start PostgreSQL and Spark** (plus Mailpit for alerts):
   ```bash
   docker compose up -d --build
   docker compose --profile alerts up -d
   ```
3. **Apply the database schema** ([sql/schema.sql](sql/schema.sql)):
   ```bash
   docker compose exec -T db psql -v ON_ERROR_STOP=1 -U kloudkart -d kloudkart < sql/schema.sql
   ```
4. **Run the continuous micro-batch streaming pipeline** (default trigger; `--available-now` is strictly for tests/backfills; scoreboard & late data use `event_time`, not arrival time — see [PIPELINE.md](PIPELINE.md)):
   ```bash
   docker compose exec -d spark spark-submit /opt/kloudkart/jobs/stream_events.py --query-id shopper_events_v1 --shuffle-partitions 4
   ```
5. **Generate a 3-minute test feed and verify reconciliation:**
   ```bash
   python event_generator.py --cohort cohort_1 --minutes 3
   docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile_feed.py
   ```
6. **Run the automated unit test suite:**
   ```bash
   PYTHONPATH=jobs python -m unittest discover -s tests -v
   ```

---

## Repository Map & Deliverables

```text
├── README.md                              # Project summary, quick start, and deliverables index
├── PIPELINE.md                            # End-to-end architecture, internals, and command guide
├── AGENTS.md                              # Project rules and working method
├── PHASES.md                              # Phase 0-6 + Stretch execution tracker
├── REQUIREMENTS.md                        # Brief-to-rubric traceability ledger
├── CLAIMS.md                              # Measured claims linked to evidence files
├── ASSUMPTIONS.md                         # Numbered assumptions and sensitivity checks
├── RISK_REGISTER.md                       # Ranked risk table and exclusion bias checks
├── data_findings.md                       # Ranked feed diagnosis and top-to-bottom reconciliation
├── latency_report.md                      # Single source of truth for latency and load benchmarks
├── runbook.md                             # Cold-followable on-call operations and drill runbook
├── postmortem.md                          # Blameless post-mortem for Drill 1 & Drill 2
├── client_memo.md                         # One-page business memo to Nana Adjei (no jargon)
├── improvement.md                         # Live cart-to-purchase drop detector justification
├── docker-compose.yml                     # PostgreSQL 16, Spark 4.1.3, optional Redpanda & Mailpit
├── spark/Dockerfile                       # Spark 4.1.3 image with JDBC, Kafka jars, and psycopg
├── event_generator.py                     # Storefront micro-batch CSV & Kafka event simulator
├── .env.example                           # Environment variable template (passwords blank)
├── .gitignore                             # Excludes .env, runtime data, and local scratch files
├── pyrightconfig.json                     # IDE extraPaths configuration for jobs/
├── sql/
│   └── schema.sql                         # Idempotent PostgreSQL DDL for all 7 tables & indexes
├── jobs/
│   ├── config.py                          # Env configuration, DB connection helper, shared logger
│   ├── feed_schema.py                     # Explicit 14-col schema, parsing, normalization, quarantine
│   ├── sql_queries.py                     # Parameterized staging, CTE upsert, and proof SQL
│   ├── write_batch.py                     # Single-transaction COPY + ON CONFLICT + scoreboard delta
│   ├── stream_events.py                   # Spark Structured Streaming job (folder & Kafka sources)
│   ├── simple_poller.py                   # Non-Spark Python + psycopg comparator (P=5s / P=60s)
│   ├── reconcile_feed.py                  # Three-proof verifier (anti-join, scoreboard, Finance)
│   ├── drill_tools.py                     # Checkpoint offsets/commits & DB fingerprint snapshots
│   ├── freshness_check.py                 # External uncommitted-file staleness monitor & alerter
│   ├── load_test.py                       # Freshness quantiles and D(n) = a + b*n + c*N(t) fitter
│   ├── cart_drop_alert.py                 # Rolling cart-to-purchase conversion drop detector
│   └── bench/                             # Reproducible profiling, A/B, load, soak, and HTML scripts
├── tests/
│   ├── test_feed_schema.py                # Unit tests for parsing, quarantine, late flag, and alerts
│   └── test_write_batch.py                # Unit tests for batch-sentinel and replay idempotence
├── decisions/
│   ├── ADR-001-postgresql-foreachbatch-bulk-copy.md
│   ├── ADR-002-duplicate-safety-raw-and-scoreboard.md
│   ├── ADR-003-late-data-threshold-and-settlement.md
│   ├── ADR-004-is-spark-justified-at-this-volume.md
│   ├── ADR-005-freshness-alert-hysteresis.md
│   └── ADR-006-queue-swap-redpanda.md
├── knowledge/
│   ├── incidents.yaml                     # Structured incident log (INC-001, INC-002)
│   ├── shopper_events.metadata.yaml       # Source and target table/column metadata catalog
│   └── shopper_events.odcs.yaml           # Open Data Contract Standard (ODCS) feed contract
├── reports/
│   ├── profile_report.html                # Visual feed profile and anomaly breakdown
│   ├── reconcile_report.html              # Visual three-proof reconciliation output
│   └── latency_report.html                # Visual drift curve, A/B tuning, and load test tables
├── evidence/                              # Raw JSON, CSV, and text outputs backing every claim
└── logs/                                  # Git-ignored mounted pipeline log folder (runtime)
```

---

## Known Limits

Only open, unresolved limits are listed below (resolved operational issues are logged in [knowledge/incidents.yaml](knowledge/incidents.yaml)):

- **External payment-processor check pending:** `27` quarantined purchase rows (`~GHS 59,094` at average order value) and `67` conflicting `event_id` payloads (`+GHS 2,702.68` difference) require Finance's payment-processor settlement report to confirm real customer charges ([phase1_profile_before_replay.json](evidence/phase1_profile_before_replay.json), [client_memo.md](client_memo.md)).
- **Single-machine PostgreSQL writer ceiling:** On `2 CPU / 4 GiB`, `simple_poller.py` (`P = 5 s`) breaks at `12,000 ev/s` (`9,837.6 ev/s` processed) and single-node Spark breaks at `4,000 ev/s` (`3,000.0 ev/s` processed) ([phase3_break_summary.json](evidence/phase3_break_summary.json), [latency_report.md](latency_report.md)).
- **No built-in archive rotation in `simple_poller.py`:** Unlike Spark's `cleanSource=archive`, `simple_poller.py` requires periodic folder archiving to avoid linear listing drift ([ADR-004](decisions/ADR-004-is-spark-justified-at-this-volume.md), [measurements.csv](evidence/measurements.csv)).
- **Simulator traffic & staged queue cutover:** All benchmarks used `event_generator.py` rather than live storefront traffic, and the Redpanda/Kafka source remains staged until `2027-04-01` or `>= 250 ev/s` ([kafka_reconcile.json](evidence/kafka_reconcile.json), [ADR-006](decisions/ADR-006-queue-swap-redpanda.md)).
