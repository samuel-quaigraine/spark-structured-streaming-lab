# Pipeline Architecture & Operations Guide

This guide documents how Kloud Kart's live shopper pipeline works end-to-end across ingestion, validation, atomic PostgreSQL persistence, external alerting, reconciliation, and Redpanda/Kafka Stretch mode.

---

## 1. End-to-End Architecture

```mermaid
flowchart LR
    G["event_generator.py\n(CSV or Kafka)"] -->|CSV micro-batches| L["CSV Drop Folder\n(/opt/kloudkart/landing)"]
    G -->|"--sink kafka"| K["Redpanda Topic\n(shopper-events, 3 parts)"]
    L -->|Spark file source| S["jobs/stream_events.py\n(Spark 4.1.3, 2 CPU / 4 GiB)"]
    K -->|"--source kafka"| S
    L -->|Comparator P=5s| P["jobs/simple_poller.py\n(Python + psycopg)"]
    S --> V["jobs/feed_schema.py\n(14-col schema + rules)"]
    P --> V
    V --> W["jobs/write_batch.py\n(1 Atomic PG Transaction)"]
    W --> DB[("PostgreSQL 16.16\nevents, scoreboard,\nquarantine, duplicate_events,\nprocessed_batches, ingest_log")]
    L -->|Uncommitted age| FA["jobs/freshness_check.py\n(External Monitor)"]
    DB -->|Committed files| FA
    FA -->|"k=2 >30s / m=2 <=30s"| M["Mailpit SMTP\n(:1025 / :8025)"]
    DB --> CA["jobs/cart_drop_alert.py\n(Promo Conversion Signal)"]
    DB --> RC["jobs/reconcile_feed.py\n(3 Proofs)"]
```

---

## 2. Module Responsibilities

| File | Role | Key Guarantees |
|---|---|---|
| [jobs/config.py](jobs/config.py) | Loads environment settings (`.env` on host, compose env in container), builds DSNs, and configures console + file logging. | Never logs passwords or PII. |
| [jobs/feed_schema.py](jobs/feed_schema.py) | Defines the explicit 14-column Spark CSV `StructType` and `validate_fields()`. | Zero schema inference; handles headerless files (`H4`), `ab_variant` (`H6`), `GHp ÷ 100` (`H9`), 4 UTC timestamp formats, 11 event spellings, 9 category spellings, and strict quarantine rules. |
| [jobs/sql_queries.py](jobs/sql_queries.py) | Holds parameterized SQL CTEs for staging `COPY`, `events` + `scoreboard` upsert, duplicate classification, and reconciliation proofs. | Single-expression CTEs; no `SELECT *`. |
| [jobs/write_batch.py](jobs/write_batch.py) | Executes `commit_microbatch()` inside **one PostgreSQL transaction** (`bulk` `COPY` default, or `row_loop` toggle for A/B benchmarks). | Atomic commit or full rollback across all 6 tables. |
| [jobs/stream_events.py](jobs/stream_events.py) | Continuous micro-batch streaming job (default trigger; `--available-now` only for tests/backfills; file source checked each batch, Kafka in Stretch is push-style) supporting `--source folder` and `--source kafka`, `StreamingQueryListener` JSONL metrics, and H5 partial-copy settle check. | Sets `spark.sql.shuffle.partitions` (`4` default) **before** creating the checkpoint. |
| [jobs/simple_poller.py](jobs/simple_poller.py) | Fair-hearing non-Spark comparator sharing `feed_schema.py` and `write_batch.py`. | Proves `P = 60 s` fails `≤ 30 s` while `P = 5 s` clears `170 ev/s` (`p95 = 4.90 s`) through `3,000 ev/s` (`p95 = 5.89 s`). |
| [jobs/reconcile_feed.py](jobs/reconcile_feed.py) | Runs the three correctness proofs and writes [reports/reconcile_report.html](reports/reconcile_report.html). | Left anti-join (`events ∪ duplicate_events ∪ quarantine`), `scoreboard ≡ GROUP BY events`, and UTC daily Finance totals. |
| [jobs/drill_tools.py](jobs/drill_tools.py) | Inspects Spark checkpoint `offsets/` vs `commits/` and computes deterministic DB MD5 fingerprints. | Identifies in-flight batch `N` during Drill 1 and verifies Drill 2 switch-overs. |
| [jobs/freshness_check.py](jobs/freshness_check.py) | External monitor polling `now - oldest uncommitted landed_at` every `c = 10 s`. | Catches dead Spark processes; fires at `k = 2` breaches, repeats every `R = 15 min`, clears at `m = 2` healthy checks. |
| [jobs/load_test.py](jobs/load_test.py) | Summarizes `ingest_log` freshness (`p50`, `p95`, `max`, `dL/dt`) and fits $D(n) = a + b \cdot n$ and drift $c$. | Appends hardware-tagged rows to [evidence/measurements.csv](evidence/measurements.csv). |
| [jobs/cart_drop_alert.py](jobs/cart_drop_alert.py) | Compares each category's rolling 15-minute cart-to-purchase rate against historical baseline. | Estimates missed orders and GHS at risk during live flash sales ([improvement.md](improvement.md)). |

---

## 3. Database Schema & Atomic Idempotency ([sql/schema.sql](sql/schema.sql))

Every micro-batch executes inside a single `psycopg` transaction in `jobs/write_batch.py`:

1. **Batch sentinel (`processed_batches`):** `INSERT ... ON CONFLICT (query_id, batch_id) DO NOTHING RETURNING batch_id`.
   - Protects **Drill 1** crash replays (same `query_id`, same `batch_id`).
   - Protects **Drill 2** checkpoint resets (a new checkpoint restarts `batch_id` at `0`, so changing `--query-id` from `shopper_events_v1` to `shopper_events_v2` avoids false skips).
2. **Quarantine & intra-batch duplicates (`quarantine`, `duplicate_events`):** Keyed by `UNIQUE (source_file, source_row_num)` so re-reading files during Drill 2 is a no-op.
3. **Raw events & scoreboard (`events`, `scoreboard`):**
   - Valid candidates stream via `COPY FROM STDIN` into `TEMP TABLE staging_events ON COMMIT DROP`.
   - `INSERT INTO events ... ON CONFLICT (event_id) DO NOTHING RETURNING ...` keeps **first-seen** payloads (`ADR-002`) with an unbounded deduplication horizon.
   - `scoreboard` upserts aggregate **only the rows returned by `RETURNING`** (`Δ = |B \ S|`), bucketed by **`event_time`** (`date_trunc('minute', event_time)`), and late-data classification (`is_late_beyond_theta`, $\theta = 25\text{ min}$) is also evaluated on **`event_time`**, not arrival time—so re-uploaded files (`--replay`) produce `Δ = 0` on both `events` and `scoreboard`.
4. **Freshness ledger (`ingest_log`):** Records `landed_at` (`_metadata.file_modification_time` in folder mode; Kafka message `CreateTime` in queue mode) and end-of-transaction `committed_at = clock_timestamp()`.
5. **Operational audit (`pipeline_runs`):** Logs run IDs, row counts, and status for `reconcile_feed.py`.

---

## 4. Command Reference

All Spark and DB commands assume you are at the repository root with `.env` configured. On Windows Git Bash, prefix `/opt/...` container paths with `MSYS_NO_PATHCONV=1`.

### 4.1 Stack & Schema Setup
```bash
# Start PostgreSQL 16 + Spark 4.1.3 (+ optional alerts / kafka profiles)
docker compose up -d --build
docker compose --profile alerts up -d

# Apply idempotent DDL
docker compose exec -T db psql -v ON_ERROR_STOP=1 -U kloudkart -d kloudkart < sql/schema.sql
```

### 4.2 Run Spark Structured Streaming (Folder Mode)
```bash
# Standard continuous micro-batch run (default trigger; --available-now is only for tests/backfills; shuffle partitions locked to 4 before checkpoint creation)
MSYS_NO_PATHCONV=1 docker compose exec -d spark \
  spark-submit /opt/kloudkart/jobs/stream_events.py \
  --query-id shopper_events_v1 --shuffle-partitions 4

# Bounded-directory mode for long runs (archives committed CSVs while preserving evidence)
MSYS_NO_PATHCONV=1 docker compose exec -d spark \
  spark-submit /opt/kloudkart/jobs/stream_events.py \
  --query-id shopper_events_v1 --shuffle-partitions 4 --clean-source archive
```

### 4.3 Run the Simpler Polling Comparator (`P = 5 s`)
```bash
MSYS_NO_PATHCONV=1 docker compose exec -d spark \
  python3 /opt/kloudkart/jobs/simple_poller.py \
  --query-id simple_poller_v1 --poll-seconds 5.0
```

### 4.4 Run Redpanda / Kafka Queue Mode (Stretch)
```bash
# Start Redpanda and create 3-partition topic
docker compose --profile kafka up -d
docker compose exec -T redpanda rpk topic create shopper-events -p 3

# Stream from topic using the exact same validation and PostgreSQL writer
MSYS_NO_PATHCONV=1 docker compose exec -d spark \
  spark-submit /opt/kloudkart/jobs/stream_events.py \
  --source kafka --query-id shopper_events_kafka_v1 --shuffle-partitions 4

# Publish live events or replay landed CSVs onto the topic
python event_generator.py --cohort cohort_1 --sink kafka --bootstrap localhost:19092 --topic shopper-events --minutes 3
python event_generator.py --replay ./landing --sink kafka --bootstrap localhost:19092 --topic shopper-events
```

### 4.5 Monitoring, Reconciliation & Drills
```bash
# External freshness alert monitor (Mailpit UI at http://localhost:8025)
MSYS_NO_PATHCONV=1 docker compose exec -d -e MAILPIT_HOST=mailpit spark \
  python3 /opt/kloudkart/jobs/freshness_check.py --threshold-s 30 --interval-s 10 --fire-checks 2 --clear-checks 2 --repeat-minutes 15

# Three-proof reconciliation (use --skip-files for pure Kafka mode)
MSYS_NO_PATHCONV=1 docker compose exec -T spark python3 /opt/kloudkart/jobs/reconcile_feed.py

# Capture checkpoint offsets/commits and DB MD5 fingerprints
MSYS_NO_PATHCONV=1 docker compose exec -T spark python3 /opt/kloudkart/jobs/drill_tools.py --query-id shopper_events_v1

# Promotion cart-abandonment signal check
MSYS_NO_PATHCONV=1 docker compose exec -T -e MAILPIT_HOST=mailpit spark \
  python3 /opt/kloudkart/jobs/cart_drop_alert.py --window-minutes 15 --min-carts 10

# Run unit tests
PYTHONPATH=jobs python -m unittest discover -s tests -v
```

For step-by-step on-call recovery procedures (Drill 1 mid-batch `SIGKILL`, Drill 2 checkpoint-breaking upgrade, and checkpoint deletion rules), see [runbook.md](runbook.md).
