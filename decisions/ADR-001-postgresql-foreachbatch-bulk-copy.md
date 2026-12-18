# ADR-001: Write micro-batches to PostgreSQL via foreachBatch bulk COPY staging and bounded-folder archiving

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Data Engineering

## Context

PostgreSQL 16 on ordinary hardware is Kloud Kart's fixed analytics database (`docker-compose.yml`). Every micro-batch must update six tables consistently (`processed_batches`, `quarantine`, `events`, `scoreboard`, `duplicate_events`, and `ingest_log`) while sustaining sub-30-second freshness on a pinned `2 CPU / 4 GiB` Spark container.

Two write-path traps appeared in profiling and Phase 3 (`latency_report.md`):
1. Spark's built-in JDBC DataFrame writer cannot express `INSERT ... ON CONFLICT DO NOTHING RETURNING` or update `scoreboard` atomically in the same transaction.
2. In Spark's file streaming source, fixed batch overhead grows linearly with directory file count ($a(t) = a_0 + c \cdot N(t)$). On Windows 11 + WSL 2 bind mounts, 20-minute drift reached $c = 17.33\text{ ms/file}$ (`p95 = 11.65 s`, `slope = +0.486 s/min` at `400` files); even on in-Docker Linux storage without archiving (`cleanSource=off`), accumulating `640` files in 5 minutes at `170 ev/s` pushed listing drift to $c = 23.55\text{ ms/file}$ (`p95 = 25.96 s`, `slope = +5.661 s/min`). Hard Rule 6 requires landed CSVs to remain preserved for reconciliation.

## Decision

1. **Atomic bulk `COPY` transaction:** Inside `foreachBatch` (`jobs/write_batch.py`), `psycopg` 3.3.6 opens **one PostgreSQL transaction**, streams validated rows via `COPY FROM STDIN` into an `ON COMMIT DROP` temp table, and executes one set-based CTE (`jobs/sql_queries.py`) inserting deduplicated `events` and upserting `scoreboard` deltas before stamping `committed_at = clock_timestamp()`.
2. **Bounded landing storage:** Production deployments run on native Linux storage (or Docker named volume `spark_landing`) with `--clean-source archive` moving committed files to `SPARK_ARCHIVE_DIR` on the same filesystem, while `jobs/reconcile_feed.py` scans both `LANDING_DIR` and `SPARK_ARCHIVE_DIR` so zero evidence is lost.

## Alternatives considered

### Alternative A: Row-by-row parameterized `INSERT` loops inside one `psycopg` transaction

- **How it would work:** Execute individual `INSERT ... ON CONFLICT DO NOTHING RETURNING` and `scoreboard` upserts per row inside one transaction.
- **Why it is attractive:** Preserves single-transaction atomicity without a temp table.
- **Why rejected:** Controlled alternated A/B trials at `340 ev/s` (`AB1a–AB1d` in `latency_report.md`) showed bulk `COPY` cut per-row cost $b$ by **2.9×** (`0.84 → 0.29 ms/row`) and reduced `p95` freshness by **27%** (`3.04 s → 2.22 s`).

### Alternative B: Spark native JDBC writer + external cron merge, or `cleanSource = off` / `delete`

- **How it would work:** Append via JDBC and merge every 60 s; leave files accumulating (`cleanSource=off`) or delete them (`cleanSource=delete`).
- **Why it is attractive:** Simpler Spark configuration with zero custom `COPY` code or archive folder.
- **Why rejected:** A 60 s merge breaks `≤ 30 s` SLA by design; `cleanSource=off` breaks `≤ 30 s` via listing drift `c` (`AB3a` bind mount `p50 = 7.53 s` vs. `AB3b` `cleanSource=archive` `p50 = 1.09 s`, −85.5%); `cleanSource=delete` destroys audit evidence required by Proof 1.

## Consequences

- **What this buys:** All-or-nothing transactional atomicity, low per-row database cost ($b = 0.26\text{ ms/row}$ in `flash_sale_5min`), and bounded active directory size ($N \le 200$) eliminating multi-hour listing drift while retaining 100% of CSV evidence.
- **What this costs:** `batch_df.collect()` buffers up to `maxFilesPerTrigger = 200` (`~16,000` rows $\approx 4\text{ MB}$) on the `2 GiB` driver heap, and `cleanSource=archive` adds one atomic `rename()` per committed file.
- **What it costs the client if I am wrong:** If `SPARK_ARCHIVE_DIR` were placed on a different mount than `LANDING_DIR`, `rename()` falls back to slow copy+unlink; both must share one filesystem. If payload sizes or rates ever exceed single-connection `COPY` (>5,000 ev/s), we switch to partitioned `foreachPartition` `COPY` writes.
- **What would make me revisit this:** Migration to Redpanda/Kafka (`ADR-006`, where $c = 0$ by construction) or throughput exceeding `5,000 events/s`.

## What this survives

- Mid-batch `SIGKILL` (`Drill 1`): PostgreSQL discards uncommitted temp tables automatically (`half_written_visible = false`).
- Multi-hour flash sales (`28,800+` files/day) without directory listing creep, and full feed-to-DB anti-join reconciliation (`reconcile_feed.py` reads both active and archived folders).
