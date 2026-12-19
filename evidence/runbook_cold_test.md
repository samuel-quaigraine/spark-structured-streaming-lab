# Runbook Cold Test Log (Drill 1 Recovery)

- **Date (UTC):** `2026-12-19T20:47Z–20:50Z`
- **Operator:** Fresh `self` subagent (`77c82223-3050-440e-943d-e501f67c7f15`) given **only** `runbook.md` and the running Docker stack (`db`, `mailpit`, `spark` pinned to `2 CPU / 4 GiB`, Lab 05A stopped).
- **Scenario injected:** Database truncated, `checkpoints/shopper_events_v1` wiped, `stream_events.py` started and killed via `SIGKILL` (`pkill -9`) before batch `0` completed (`714` uncommitted files / `58,641` rows waiting in `landing/`).

## 1. Execution Summary (Cold Operator)

1. Checked `docker compose ps` -> `db` (`Up (healthy)`), `mailpit` (`Up (healthy)`), `spark` (`Up`).
2. Checked driver process and snapshot (`drill_tools.py --query-id shopper_events_v1` -> `evidence/drill1_failed_snapshot.json`): `checkpoint.exists=true`, `offset_count=0`, `commit_count=0`, `inflight_uncommitted_batches=[]`, `events_count=0`; `freshness_check.py --max-checks 1 --dry-run` showed `backlog=714`.
3. Restarted `stream_events.py --query-id shopper_events_v1 --shuffle-partitions 4` (`docker compose exec -d spark spark-submit ...`).
4. Verified recovery (`evidence/drill1_recovered_snapshot.json` & `evidence/drill1_reconcile.json`):
   - Batches `0–3` committed (`200 + 200 + 200 + 114 = 714` files).
   - `reconcile_feed.py` -> **`"all_proofs_passed": true`** (`"Raw: yes. Scoreboard: yes. Reason: anti-join missing=0, extra=0, scoreboard_symmetric_diff=0."`).
   - Counts: `landed_file_rows=58,641` = `33,038` inserted + `23,950` duplicates + `1,653` quarantined (`0` missing, `0` extra, `0` scoreboard symmetric diff).
   - `freshness_check.py --max-checks 1 --dry-run` -> `staleness_s=0.00 backlog=0`.

## 2. Hesitations & Friction Points Found -> Fixes Applied to `runbook.md`

| # | Friction / hesitation observed | Fix applied in `runbook.md` |
|---|---|---|
| 1 | `MSYS_NO_PATHCONV=1` and `\` line continuations threw `CommandNotFoundException` in Windows PowerShell 5.1 | Added explicit PowerShell note at top of `runbook.md` (omit `MSYS_NO_PATHCONV=1`, single-line commands) |
| 2 | `pgrep -af "stream_events.py"` matched its own `sh -c` wrapper and never printed `NO_DRIVER_RUNNING` | Changed pattern to `pgrep -af "[s]tream_events.py"` in Sections 2.4 & 3 |
| 3 | No wait/catch-up guidance between Step 3 (`exec -d`) and Step 4 (`reconcile_feed.py`) | Added explicit instruction to poll `freshness_check.py --max-checks 1 --dry-run` until `backlog=0` (noting default `200` files/batch) before reconciling |
| 4 | Section 5 Step 2 did not explain `inflight_uncommitted_batches: []` when `backlog > 0` | Added note explaining death between batches or before `offsets/0` |
| 5 | `stream_events.py` trigger mode was implicit in Section 2.2 | Explicitly documented continuous micro-batch default trigger (and `--available-now` for tests/backfills only) |
