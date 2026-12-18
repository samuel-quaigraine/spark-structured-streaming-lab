# ADR-006: Defer swapping the CSV folder feed for a Redpanda/Kafka queue until 2027 Q2 or 250+ events/s

- **Status:** Accepted (Stretch verified; folder/poller remains active for 2026-12 fashion sale)
- **Date:** 2026-12-18
- **Decision owner:** Data Engineering

## Context

Nana Adjei has been burned by systems rewritten from scratch and asked what swapping Kloud Kart's folder drop for a message queue (Redpanda / Kafka API) really costs. We started the `kafka` profile (`redpandadata/redpanda:v26.2.3`), created topic `shopper-events` with `3` partitions (`evidence/kafka_broker_state.txt`), pointed the exact same streaming job (`jobs/stream_events.py --source kafka`) at it, streamed live `cohort_1` events, and ran `--replay ./landing --sink kafka` twice (`evidence/kafka_before_replay.json`, `evidence/kafka_after_replay.json`, `evidence/kafka_reconcile.json`).

## Decision

We keep the file/poller pipeline for Kloud Kart's upcoming fashion flash sale and **defer the production queue swap until `2027-04-01` (or the first month sustained peak traffic crosses `250 events/s`, whichever comes first)**. When that trigger arrives, Kloud Kart switches with a single `--source kafka` flag using the exact same validation, database schema, and duplicate-safety code verified here.

## What Changed in Code vs. What Stayed Identical

- **What changed (~35 lines in `jobs/stream_events.py`):** Replaced `readStream.format("csv")` with `readStream.format("kafka")` (`subscribe = shopper-events`, `startingOffsets = earliest`, `includeHeaders = true`) and added `_parse_kafka_batch` to split each Kafka message `value` via `parse_csv_line` and read `batch_file` from message headers.
- **What did NOT change (0 lines touched):** `sql/schema.sql`, `jobs/feed_schema.py` (`validate_fields`, quarantine rules, `GHp ÷ 100`, 4 time formats), `jobs/write_batch.py` (atomic `COPY` + `ON CONFLICT DO NOTHING RETURNING` + `scoreboard` delta), and `jobs/reconcile_feed.py` ran completely unmodified.

## Stream Position, Partitions, and Retention

1. **Where the job's position is recorded (Spark checkpoint vs. broker consumer-group offsets):**
   - `rpk group list` returned **zero consumer groups** (`evidence/kafka_broker_state.txt`) because Spark Structured Streaming's `kafka` source manages `(topic, partition, offset)` ranges inside its own checkpoint (`checkpoints/shopper_events_kafka_v1/offsets/` & `commits/`), **not** via Kafka broker `__consumer_offsets`.
   - **Why this matters on restart or checkpoint loss:** Normal restarts resume cleanly from the Spark checkpoint's last committed partition offsets. However, if the Spark checkpoint is deleted or lost, Spark falls back to `startingOffsets = earliest` and re-reads all retained messages from offset `0`—so our PostgreSQL `events(event_id)` primary key and `RETURNING`-only `scoreboard` deltas remain mandatory. In our live `--replay --sink kafka` test (`evidence/kafka_before_replay.json` vs. `evidence/kafka_after_replay.json`), re-uploading `357` afternoon files onto `shopper-events` left `events` (`22,094` rows, MD5 `744372e754fd01dc39f6a4b7f4572b0c`) and `scoreboard` (`533` buckets, `GHS 1,269,511.85`, MD5 `5478d5bc288fb6f67d1963e1eb152c0e`) bit-for-bit identical with `0` symmetric diff.
2. **What the number of partitions (`3`) means for ordering and scaling:**
   - `event_generator.py` keys each message by `session_id` (no key when blank). With `3` partitions, events for a given shopper session hash deterministically to one partition, preserving **per-session ordering** (view → cart → purchase) while allowing up to `3` parallel Spark tasks/executors to read concurrently (`max` consumer parallelism = partition count). Global ordering across different sessions is neither guaranteed nor needed because `events` and `scoreboard` key by `event_id` and `event_minute`.
3. **Broker retention (`7 days` / `604,800,000 ms`) and recovery:**
   - Redpanda's default `retention.ms = 604800000` (`7 days`, `evidence/kafka_broker_state.txt`) lets a stopped or upgraded consumer replay up to 7 days of raw messages directly from the broker without touching disk archives—while eliminating filesystem listing drift (`c = 0` by construction). Any outage or checkpoint rebuild older than 7 days requires either increasing `retention.ms` or falling back to archived cold storage.

## Alternatives considered

### Alternative A: Swap the storefront directly to Redpanda/Kafka immediately before the fashion flash sale

- **How it would work:** Run Redpanda (`1 CPU / 1.5 GiB` broker) + `stream_events.py --source kafka` in production starting this month.
- **Why it is attractive:** Eliminates CSV folder-listing drift (`c = 0`) and decouples storefront writes from analytics disk I/O.
- **Why rejected:** Adds a stateful message broker (`+1.5 GiB` RAM and operational monitoring of broker disk/retention/rebalances) five weeks before a make-or-break trial when `simple_poller.py` (`P = 5 s`) already clears `170 ev/s` at `p95 = 4.90 s` (`latency_report.md`).

## Consequences

- **What this buys:** Proven, zero-rewrite insurance against rework—Kloud Kart knows the exact cost (`~35` lines in `stream_events.py`, `1` broker container) and has verified duplicate-safety on Kafka replays before committing to it.
- **What this costs:** `~1.5 GiB` extra container RAM and broker operations once enabled; `ingest_log` timestamps reflect broker `timestamp` (`CreateTime`) rather than filesystem `mtime`, and `freshness_check.py` must switch from file mtimes to broker consumer-lag checks when activated.
- **What it costs the client if I am wrong:** If storefront traffic jumps past `250–300 ev/s` earlier than `2027-04-01` or the web team switches to event-by-event publishing first, we activate `--source kafka` in under an hour with zero database schema changes.
- **What would make me revisit this:** Sustained traffic `>= 250 ev/s`, multi-consumer fan-out (e.g., fraud + recommendations reading the same live stream), or deprecation of storefront CSV batch drops.

## Dated Recommendation

**Stay on the CSV folder feed (`simple_poller.py` at `P = 5 s`) through the `2026-12` / `2027-01` fashion flash sale; schedule a 1-day migration sprint to Redpanda (`--source kafka`, `3+` partitions, `retention.ms >= 7 days`, external lag monitor) on `2027-04-01` or as soon as monthly peak traffic reaches `250 events/s`.**
