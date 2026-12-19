# Post-Mortem — Incident Drill 1 (Mid-Batch Process Termination)

- **Incident ID:** `INC-001` (`knowledge/incidents.yaml`)
- **Date:** `2026-12-18`
- **Severity:** High (Live streaming ingestion halted mid-batch; automated recovery drill)
- **Author:** Data Engineering (Blameless Review)

---

## Summary

During a planned failure-recovery rehearsal (`Drill 1` rehearsal), the `stream_events.py` streaming process (`query_id = shopper_events_v1`) was terminated abruptly with `SIGKILL` (`kill -9`) while PostgreSQL transaction `batch_id = 16` was actively in flight. Because all database updates run inside a single atomic PostgreSQL transaction and the checkpoint retained uncommitted `offsets/16` without `commits/16`, zero half-written data was ever visible to analysts. Following `runbook.md` Section 5 cold restored full streaming operation in `~24 seconds` (`17:51:19Z → 17:51:43Z`), and three-proof reconciliation (`evidence/drill1_reconcile.json`) confirmed **0 lost rows and 0 doubled events or cedis**.

*(Separately, our `Drill 2` rehearsal tested a checkpoint-breaking upgrade from `shopper_events_v1` to `shopper_events_v2` across `714` landed files in `73.7 s`, confirming zero gaps and zero `batch_id = 0` sentinel collisions in `evidence/drill2_reconcile.json`.)*

---

## Timeline (All Timestamps UTC)

| Timestamp (UTC) | Event | Evidence |
|---|---|---|
| `17:50:29.26` | `shopper_events_v1` commits `batch_id = 15` cleanly (`events = 33,038`, `scoreboard = 633` buckets, `GHS 2,029,934.45`, `708` files in `ingest_log`). | `evidence/drill1_failed_snapshot.json` |
| `17:51:15.05` | Spark writes `checkpoints/shopper_events_v1/offsets/16` for 3 newly landed files (`263` rows) and opens the PostgreSQL transaction for `batch_id = 16`. | `evidence/drill1_failed_snapshot.json` |
| `17:51:17` *(approx.)* | **Failure injected:** `SIGKILL` terminates the `stream_events.py` JVM/Python process mid-transaction before `COMMIT` or `commits/16` write. PostgreSQL automatically aborts and rolls back the open transaction. | `evidence/drill1_failed_snapshot.json` |
| `17:51:19.43` | **Snapshot captured:** `jobs/drill_tools.py` confirms `inflight_uncommitted_batches = [16]` (`offsets/16` exists, `commits/16` absent), `batch_id = 16` absent from `processed_batches`, and `events_md5` (`83acb403a2515daa30ff0b3c1d84aee9`) / `scoreboard_md5` (`6f72e431700a888cce79e6ffc43cadb4`) intact. | `evidence/drill1_failed_snapshot.json` |
| `17:51:20` | **Recovery started:** Operator executes `runbook.md` Section 5 restart command using the exact same `shopper_events_v1` checkpoint (no files deleted). | `runbook.md` §5 |
| `17:51:41.59` | Spark replays `batch_id = 16` (`3` files, `263` rows: `0` new, `255` duplicates, `8` quarantined) and commits atomically (`ingest_files_count = 711`). | `evidence/drill1_recovered_snapshot.json` |
| `17:51:43.50` | Recovery snapshot and `reconcile_feed.py` confirm `inflight_uncommitted_batches = []`, `anti_join_missing = 0`, `scoreboard_symmetric_diff = 0`. | `evidence/drill1_reconcile.json` |

---

## Detection & Impact

- **Detection & Time-to-Detect:** In our Phase 4 external alert verification (`evidence/phase4_mailpit_evidence.json`), stopping the Spark job at `17:48:53.94Z` while files continued landing triggered `[ALERT] Kloud Kart Shopper Feed Stale (47.2s > 30s)` at `17:49:45.28Z` (`51.3 s` after job stop; **`17.2 s` after breaching the 30-second SLA**, within the defended $\le (k + 1) \cdot c = 30\text{ s}$ bound) and auto-cleared `[RESOLVED]` at `17:50:48.94Z`. In Drill 1, recovery took `~24 s` from failure snapshot to committed `batch_id = 16`.
- **Impact on Nana's Numbers:** **Zero data loss, zero double-counting, and zero partial/half-written rows exposed.** `events` (`33,038` rows) and `scoreboard` (`GHS 2,029,934.45`) stayed bit-for-bit accurate throughout; live freshness paused for `~24 s` while the 3 in-flight files waited for restart.

---

## Contributing Factors & What Went Well

- **What the system prevented:** Single-transaction PostgreSQL atomicity (`ON COMMIT DROP` staging + `processed_batches` sentinel) rolled back the interrupted write automatically, while Spark's `offsets/16` preserved the exact file list for deterministic replay.
- **What went well:** `jobs/drill_tools.py` pinpointed the exact in-flight batch (`16`) in under 2 seconds, `runbook.md` Section 5 worked cold without touching any checkpoint file, and `jobs/reconcile_feed.py` proved end-to-end exactness immediately.
- **Gap found during preparation:** Pre-drill runbook review caught a flag typo (`-- env MAILPIT_HOST=mailpit` instead of `-e MAILPIT_HOST=mailpit`) in `runbook.md` Section 2.3 and fixed it before execution.

---

## Follow-Up Actions

| Action | Owner | Target | Status |
|---|---|---|---|
| Enable Docker `restart: unless-stopped` on the streaming service and external `freshness_check.py` service so transient process deaths auto-recover even before on-call logs in. | Infrastructure / Ops | Before fashion flash sale (5 weeks out) | Planned |
| Add a scheduled daily run of `jobs/reconcile_feed.py` at `00:15 UTC` to archive daily Finance reconciliation proofs automatically. | Data Engineering | Week 2 of trial | Planned |
| Document archived checkpoint retention (`24 h` post-reconciliation before cleanup) explicitly in `runbook.md` Section 7. | Data Engineering | Week 1 | Done in `runbook.md` |
