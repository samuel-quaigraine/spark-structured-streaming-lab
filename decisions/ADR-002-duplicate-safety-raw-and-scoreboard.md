# ADR-002: Enforce unbounded duplicate-safety for raw events and scoreboard inside one PostgreSQL transaction

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Data Engineering

## Context

Nana Adjei's top operational fear is double counting. During last month's outage, the web team re-uploaded an entire afternoon's CSV batches under new filenames. Profiling `690` landed `cohort_1` files (`54,774` rows in `data_findings.md`) revealed three distinct duplicate paths:

- `17,903` valid rows re-sent under new filenames during a `230`-file `--replay` (`32.69%` of total rows).
- `356` exact duplicate rows repeated inside the same CSV file (`H1`).
- `4,714` rows carrying an already-seen `event_id` with altered timestamps or payloads (`67` intra-run `H2` conflicts plus `4,595` cross-run PRNG-reseed collisions and `52` replayed conflicts).

A pipeline that deduplicates raw events while incrementing the category scoreboard from *arriving* batch rows still doubles the scoreboard on every afternoon re-upload. Furthermore, a new Spark checkpoint resets `batch_id` back to `0`, creating a sentinel collision risk during state-breaking upgrades.

## Decision

We enforce duplicate-safety in PostgreSQL inside one atomic transaction per micro-batch (`jobs/write_batch.py`). Raw `events` uses `event_id` as its `PRIMARY KEY` with `INSERT ... ON CONFLICT (event_id) DO NOTHING RETURNING` under a first-seen-wins rule, `scoreboard` increments strictly from the `RETURNING` CTE of newly inserted rows, and `processed_batches` guards crash replays under the composite key `(query_id, batch_id)`.

## Alternatives considered

### Alternative A: Spark stateful `dropDuplicates(["event_id"])` with a watermark

- **How it would work:** Hold recent `event_id`s in Spark's state store for a watermark window such as 25 minutes or 2 hours before writing to PostgreSQL.
- **Why it is attractive:** Deduplicates inside Spark memory before rows touch the database.
- **Why rejected:** A bounded watermark forgets morning `event_id`s by the afternoon. When `--replay` re-uploads `230` files hours later, every forgotten ID slips past the watermark and doubles both raw purchases and scoreboard counts. Removing the watermark makes Spark's JVM heap grow without bound on a 2 GiB driver.

### Alternative B: Full SQL `GROUP BY` recomputation of affected scoreboard minutes from `events`

- **How it would work:** After inserting new `events`, recompute `COUNT(*)` and `SUM(quantity * unit_price_ghs)` from `events` for every `(event_minute, category, event_type)` touched by the batch and overwrite `scoreboard`.
- **Why it is attractive:** Self-healing and trivially idempotent because `scoreboard` is recalculated directly from the raw set $S$.
- **Why rejected:** As `events` grows to ~2.3 M rows/day, rescanning historical minutes on every 3-second micro-batch adds index-read I/O per batch, whereas aggregating the in-flight `RETURNING` delta $\Delta = |B \setminus S|$ touches only newly inserted rows (`0` rows on `--replay`) while remaining mathematically equivalent inside the same transaction. We retain full `GROUP BY` recomputation in `runbook.md` Section 6 for deliberate Drill 2 schema migrations.

### Alternative C: Last-seen wins (`ON CONFLICT (event_id) DO UPDATE`) on altered resends (`H2`)

- **How it would work:** Overwrite existing `events` columns whenever an `event_id` arrives again with different values.
- **Why it is attractive:** Supports mutable upstream records if the storefront reuses `event_id` for order edits.
- **Why rejected:** In `cohort_1`, `67` intra-run `H2` rows attached old `event_id`s to unrelated sessions and products. Applying last-seen wins would shift clean purchase revenue by `+GHS 2,702.68` (`evidence/phase1_profile_before_replay.json`) and require retracting previously settled scoreboard minutes.

## Consequences

- **What this buys:** Unbounded duplicate-safety across arbitrary replay horizons for both `events` and `scoreboard`. Live verification across `230` re-uploaded files (`18,399` rows) left `events` (`30,452` rows, MD5 `bfd709c3d315a5c8fc26106870b0d477`) and `scoreboard` (`547` buckets, `GHS 1,884,427.03`, MD5 `67957e736b3a7655075b0d6aad41554c`) bit-for-bit unchanged while logging `+17,903` rejected duplicates (`evidence/snapshot_before_replay.json`, `evidence/snapshot_after_replay.json`).
- **What this costs:** Every micro-batch checks the `events_pkey` B-tree index (~120 MB/day at 2.3 M events/day) and writes rejected duplicate audit rows to `duplicate_events`.
- **What it costs the client if I am wrong:** If the storefront legitimately mutates purchase quantities under the same `event_id` rather than emitting new event IDs, first-seen wins will under- or over-report amended orders (~`GHS 2,702.68` observed spread across `67` `H2` conflicts), and we would switch to an explicit `(event_id, event_version)` key with retract-and-add scoreboard deltas.
- **What would make me revisit this:** Sustained `events` table retention past 90 days (~200 M keys) slowing B-tree index maintenance, or upstream introduction of versioned order-amendment events.

## What this survives

- Whole-afternoon or full-day folder re-uploads under new filenames (`--replay`).
- Intra-file repeated rows (`H1`) and out-of-order file delivery.
- Process kills mid-transaction (`Drill 1`): PostgreSQL rolls back uncommitted writes, and `processed_batches(query_id, batch_id)` skips already-committed batches on Spark restart.
- Checkpoint-breaking upgrades (`Drill 2`): namespacing `query_id` (`shopper_events_v2`) avoids `batch_id = 0` sentinel collisions while `events(event_id)` prevents historical re-reads from doubling counts.
