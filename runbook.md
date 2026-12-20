# Kloud Kart Live Shopper Pipeline — On-Call Operations Runbook

This runbook is written for an on-call engineer who has never read the pipeline source code. Every command runs from the repository root (`spark-structured-streaming-lab/`). On **Windows Git Bash (`UCRT64` / `MINGW64`)**, prefix container paths starting with `/opt/...` using `MSYS_NO_PATHCONV=1` as shown below. On **Windows PowerShell**, omit `MSYS_NO_PATHCONV=1` and put each multi-line `\` command on a single line (or use `` ` ``).

**Zero-secret rule:** Passwords live only in `.env` (never committed). Never pass `PGPASSWORD` on a command line or paste `.env` into tickets or logs.

---

## 1. Architecture at a Glance

- **Database (`db` / `kloudkart_analytics`):** PostgreSQL 16 storing `events` (keyed by `event_id`), `scoreboard` (live per-minute category views/carts/purchases), `quarantine` (malformed rows + reason), `duplicate_events` (rejected duplicate audit), `processed_batches` (`(query_id, batch_id)` sentinel), and `ingest_log` (per-file landed-to-queryable freshness).
- **Streaming engine (`spark`):** Spark 4.1.3 pinned to `2 CPU / 4 GiB` (`2 GiB` driver), running **continuous micro-batch streaming** (the drop-folder file source `/opt/kloudkart/landing` is checked each batch; Kafka in Stretch mode is push-style) and keeping state in `/opt/kloudkart/checkpoints/<query_id>`. Both `scoreboard` (`window_minute`) and late-data classification (`is_late_beyond_theta`) use **`event_time`**, not arrival time.
- **External freshness monitor (`jobs/freshness_check.py`):** Runs **outside** Spark so a dead Spark process is detected within $\le 30\text{ s}$ of breaching the 30-second SLA and delivered to Mailpit (`http://localhost:8025`).

---

## 2. Start, Check, and Stop Commands
*(Rehearsal status: **Rehearsed** — verified in `evidence/phase0_setup.txt` and `evidence/soak_90m_summary.json`.)*

### 2.1 Start the infrastructure and apply schema (idempotent)
```bash
# Ensure Lab 05A is stopped first so CPU, RAM, and port 4040 are uncontested
docker compose up -d
docker compose --profile alerts up -d

# Apply DDL safely (all statements use IF NOT EXISTS)
docker compose exec -T db psql -v ON_ERROR_STOP=1 -U kloudkart -d kloudkart < sql/schema.sql
```

### 2.2 Start the streaming pipeline (continuous micro-batch mode)
Starts `stream_events.py` with its **default continuous trigger** (do **not** pass `--available-now` in production; `--available-now` is strictly for one-shot tests and historical backfills):
```bash
MSYS_NO_PATHCONV=1 docker compose exec -d spark \
  spark-submit /opt/kloudkart/jobs/stream_events.py \
  --query-id shopper_events_v1 \
  --shuffle-partitions 4
```

### 2.3 Start the external freshness alert monitor
```bash
MSYS_NO_PATHCONV=1 docker compose exec -d -e MAILPIT_HOST=mailpit spark \
  python3 /opt/kloudkart/jobs/freshness_check.py
```
*(Or run interactively during an incident check:)*
```bash
MSYS_NO_PATHCONV=1 docker compose exec -e MAILPIT_HOST=mailpit spark \
  python3 /opt/kloudkart/jobs/freshness_check.py --interval-s 10 --fire-checks 2 --clear-checks 2
```

### 2.4 Stop the streaming pipeline cleanly
```bash
# Send SIGTERM to the spark-submit driver so the current batch finishes cleanly
MSYS_NO_PATHCONV=1 docker compose exec spark sh -c 'pkill -TERM -f "stream_events.py" || true'
```
Wait 5 seconds and confirm no `stream_events.py` process remains:
```bash
MSYS_NO_PATHCONV=1 docker compose exec spark sh -c 'pgrep -af "[s]tream_events.py" || echo "stopped"'
```
To pause the entire Docker stack without losing database volumes:
```bash
docker compose stop
```
*(Never run `docker compose down -v`; `-v` destroys the PostgreSQL `pgdata` volume.)*

---

## 3. Healthy vs. Stuck — How to Tell in 15 Seconds
*(Rehearsal status: **Rehearsed** — verified cold in `evidence/runbook_cold_test.md`.)*

Run these three read-only checks:

```bash
# 1. Container & driver process check
docker compose ps
MSYS_NO_PATHCONV=1 docker compose exec spark sh -c 'pgrep -af "[s]tream_events.py" || echo "NO_DRIVER_RUNNING"'

# 2. Checkpoint & database snapshot (shows in-flight uncommitted batches and recent commits)
MSYS_NO_PATHCONV=1 docker compose exec spark python3 /opt/kloudkart/jobs/drill_tools.py --query-id shopper_events_v1

# 3. Single-shot staleness check
MSYS_NO_PATHCONV=1 docker compose exec -e MAILPIT_HOST=mailpit spark \
  python3 /opt/kloudkart/jobs/freshness_check.py --max-checks 1 --dry-run
```

| Signal | Healthy | Stuck / Failing |
|---|---|---|
| `docker compose ps` | `db` is `Up (healthy)`, `spark` is `Up` | Container `Exited`, `Restarting`, or `unhealthy` |
| `pgrep -af stream_events.py` | Shows active Java `SparkSubmit` PID | Prints `NO_DRIVER_RUNNING` |
| `freshness_check.py` `staleness_s` | `0.0 s` to `< 15 s` (always `<= 30 s`) | `> 30 s` and rising by +10 s every 10 s check |
| `drill_tools.py` `inflight_uncommitted_batches` | `[]` (empty) or briefly `[N]` for `< 5 s` | Same batch `[N]` stuck uncommitted for `> 30 s`, or driver dead with `[N]` left open |
| `ingest_log` recent `freshness_seconds` | `p95 <= 30 s`, flat trend over time | Rising linearly (`dL/dt > 0`, folder-listing or DB bottleneck) |

---

## 4. When the Freshness Alert Fires
*(Rehearsal status: **Rehearsed** — verified in `evidence/phase4_mailpit_evidence.json` and `evidence/soak_90m_summary.json`.)*

- **Who acts:** On-Call Data / Operations Engineer (primary); Head of Operations (`nana.adjei@kloudkart.local`) is CC'd for visibility during active promotions.
- **Alert rule:** Fires when `now - oldest uncommitted CSV landed_at > 30 s` for $k = 2$ consecutive 10-second checks (worst-case staleness at alert time $\approx 30 + (k + 1) \cdot c = 60\text{ s}$, accepted trade-off against false alarms), repeats at most once every $R = 15\text{ min}$ while unresolved, and auto-sends `[RESOLVED]` after $m = 2$ healthy checks ($\le 30\text{ s}$). Verified on the `90-min` soak (`evidence/soak_90m_summary.json`): `0` false alerts during `--flash-sale` (`19:50:57Z–20:00:59Z`); on forced Spark pause (`20:41:13.69Z`), `[ALERT]` fired at `2026-12-19T20:42:01.04Z`, and after resume (`20:42:23.88Z`), `[RESOLVED]` cleared at `2026-12-19T20:43:11.35Z`.
- **First response steps (in exact order):**
  1. Run the three commands in **Section 3** (`docker compose ps`, `pgrep`, `drill_tools.py`).
  2. **If `NO_DRIVER_RUNNING`:** Follow **Section 5 (Drill 1 recovery)** immediately—do **not** delete the checkpoint.
  3. **If driver is running and `uncommitted_files` is growing:** Check `tail -n 30 logs/kloudkart_pipeline.log` (or `/opt/kloudkart/logs/kloudkart_pipeline.log` inside `spark`) and check active DB locks (`docker compose exec db psql -U kloudkart -d kloudkart -c "SELECT pid, state, wait_event_type, query FROM pg_stat_activity WHERE datname='kloudkart';"`). If folder listing drifted above thousands of files, schedule an archive restart (`--clean-source archive`).

---

## 5. Drill 1 Recovery — Streaming Job Killed Mid-Batch
*(Rehearsal status: **Rehearsed** — verified in `evidence/drill1_reconcile.json` and cold-tested in `evidence/runbook_cold_test.md`.)*

**Scenario:** The `stream_events.py` process died or was killed (`kill -9`) while writing a micro-batch.

1. **Record the incident timestamp and DO NOT delete anything** (especially `checkpoints/` or `landing/`).
2. **Capture the failed/in-flight state before restarting:**
   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec spark \
     python3 /opt/kloudkart/jobs/drill_tools.py \
     --query-id shopper_events_v1 \
     --out /opt/kloudkart/checkpoints/drill1_failed_snapshot.json
   cp checkpoints/drill1_failed_snapshot.json evidence/drill1_failed_snapshot.json
   ```
   - Read `checkpoint.inflight_uncommitted_batches` in the output: batch `N` has `offsets/N` without `commits/N`. (If `inflight_uncommitted_batches` is `[]` while `freshness_check.py` reports `backlog > 0`, the driver died between batches or before writing `offsets/0`; restarting with the same `--query-id` picks up all uncommitted files cleanly.)
   - Read `database.recent_processed_batches`:
     - If batch `N` is **absent**, PostgreSQL automatically rolled back the interrupted transaction (zero half-written rows visible).
     - If batch `N` is **present**, PostgreSQL committed right before Spark wrote `commits/N`; on restart, the `(query_id, batch_id)` sentinel in `processed_batches` will skip re-executing batch `N` cleanly.
3. **Restart the job pointing at the EXACT SAME `--query-id` and checkpoint:**
   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec -d spark \
     spark-submit /opt/kloudkart/jobs/stream_events.py \
     --query-id shopper_events_v1 \
     --shuffle-partitions 4
   ```
4. **Wait for backlog drain (`backlog=0`), then verify recovery and run all three reconciliation proofs (`0` differences required):**
   *(Default `--max-files-per-trigger` is `200` files/batch, so allow ~10–20 s for Spark JVM startup and catch-up before running `reconcile_feed.py`—reconciling while `backlog > 0` fails Proof 1.)*
   ```bash
   # Poll until backlog=0 (and staleness_s=0.00):
   MSYS_NO_PATHCONV=1 docker compose exec -e MAILPIT_HOST=mailpit spark \
     python3 /opt/kloudkart/jobs/freshness_check.py --max-checks 1 --dry-run

   MSYS_NO_PATHCONV=1 docker compose exec spark \
     python3 /opt/kloudkart/jobs/drill_tools.py \
     --query-id shopper_events_v1 \
     --out /opt/kloudkart/checkpoints/drill1_recovered_snapshot.json
   cp checkpoints/drill1_recovered_snapshot.json evidence/drill1_recovered_snapshot.json

   MSYS_NO_PATHCONV=1 docker compose exec spark \
     python3 /opt/kloudkart/jobs/reconcile_feed.py \
     --json-out /opt/kloudkart/checkpoints/drill1_reconcile.json
   cp checkpoints/drill1_reconcile.json evidence/drill1_reconcile.json
   ```
   Confirm `"all_proofs_passed": true` (`Raw: yes. Scoreboard: yes.`).

---

## 6. Drill 2 Procedure — Shipping a Checkpoint-Breaking Scoreboard Change
*(Rehearsal status: **Rehearsed** — verified in `evidence/drill2_reconcile.json` across `714` files.)*

**Scenario:** Business asks for a change to how the scoreboard is aggregated or keyed that an existing checkpoint cannot absorb.

**Trap to avoid:** A fresh checkpoint resets Spark's `batch_id` back to `0`. Always give the new deployment a **new `--query-id`** (e.g., `shopper_events_v2`), which namespaces both its checkpoint folder (`checkpoints/shopper_events_v2`) and `processed_batches(query_id, batch_id)` so batches `0, 1, 2...` are not skipped!

1. **Snapshot current state and stop the old query cleanly:**
   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec spark \
     python3 /opt/kloudkart/jobs/drill_tools.py \
     --query-id shopper_events_v1 \
     --out /opt/kloudkart/checkpoints/drill2_before_snapshot.json
   cp checkpoints/drill2_before_snapshot.json evidence/drill2_before_snapshot.json

   MSYS_NO_PATHCONV=1 docker compose exec spark sh -c 'pkill -TERM -f "stream_events.py" || true'
   ```
2. **Archive (do NOT delete) the old checkpoint:**
   ```bash
   cp -r checkpoints/shopper_events_v1 checkpoints/archive_shopper_events_v1_$(date -u +%Y%m%dT%H%M%S)
   ```
3. **Apply the new scoreboard DDL / rebuild SQL** (if migrating the existing `scoreboard` table in place, rebuild or truncate-and-repopulate inside one SQL transaction from `events`, or deploy the new scoreboard table/columns). Because `events` is keyed on `event_id` (`ON CONFLICT DO NOTHING`) and `scoreboard` only increments on *newly inserted* `events` (`RETURNING`), if you rebuild `scoreboard` under a new definition when `events` already holds today's history, backfill `scoreboard` from `events` in the same DDL transaction before starting `v2` (or let `v2` write into the new scoreboard target):
   ```bash
   # Example atomic backfill from `events` after altering `scoreboard` definition:
   docker compose exec -T db psql -v ON_ERROR_STOP=1 -U kloudkart -d kloudkart -c "
   BEGIN;
   TRUNCATE TABLE scoreboard;
   INSERT INTO scoreboard (window_minute, category, event_type, event_count, revenue_ghs, late_beyond_theta_count, updated_at)
   SELECT event_minute, category, event_type, COUNT(*),
          SUM(CASE WHEN event_type='purchase' THEN quantity*unit_price_ghs ELSE 0 END),
          SUM(CASE WHEN is_late_beyond_theta THEN 1 ELSE 0 END),
          clock_timestamp()
   FROM events
   GROUP BY event_minute, category, event_type;
   COMMIT;"
   ```
4. **Start the new query with a NEW `--query-id` (`shopper_events_v2`):**
   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec -d spark \
     spark-submit /opt/kloudkart/jobs/stream_events.py \
     --query-id shopper_events_v2 \
     --shuffle-partitions 4
   ```
   Spark re-reads the landed CSVs in `./landing` from batch `0`: already-present `event_id`s hit `ON CONFLICT DO NOTHING` (`0` rows returned, so `0` double-increments on `scoreboard`), while any files that landed during the brief stop window insert cleanly and increment `scoreboard` once!
5. **Prove the switch-over (`0` data lost, `0` doubled):**
   ```bash
   MSYS_NO_PATHCONV=1 docker compose exec spark \
     python3 /opt/kloudkart/jobs/reconcile_feed.py \
     --json-out /opt/kloudkart/checkpoints/drill2_reconcile.json
   cp checkpoints/drill2_reconcile.json evidence/drill2_reconcile.json
   ```
   Confirm `events_md5` on historical IDs is unchanged and `"all_proofs_passed": true`.
6. **Retire the old checkpoint archive** only after all three proofs pass.

---

## 7. When a Checkpoint May and May NOT Be Deleted

| Situation | Delete Checkpoint? | Why |
|---|---|---|
| Job crashed, OOM'd, or was killed mid-batch (Drill 1) | **NEVER** | The checkpoint's `offsets/N` vs `commits/N` tells Spark which files were in flight so it replays cleanly without rescanning everything. |
| PostgreSQL restarted or briefly lost connection | **NEVER** | Uncommitted transactions rolled back automatically; restarting from the existing checkpoint resumes at the exact failed batch. |
| Changing `--max-files-per-trigger` or batch writer SQL (`write_batch.py`) | **NO (Not needed)** | Sink logic inside `foreachBatch` is not serialized into Spark's stateful plan; restart with the same checkpoint. |
| Changing stateful query structure or `spark.sql.shuffle.partitions` on stateful operators (Drill 2) | **Archive first; delete ONLY AFTER new checkpoint & 3 proofs pass** | Spark locks stateful partition metadata in the checkpoint; archive old checkpoint for rollback, start under a **new `--query-id`**, verify all 3 reconciliation proofs, and only then delete the archived copy. |
| Changing `cleanSource=archive` after old files were moved out of `landing/` | **NEVER without restoring archived CSVs first** | Once `cleanSource=archive` moves old CSVs out of `landing/`, a wiped checkpoint cannot re-read them unless they are copied back or already committed in PostgreSQL. |
