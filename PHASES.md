# Lab 5B phases

Work in order; each phase has a finish line. Before a phase, explain what it's for; after it, summarise what was learned and update **Status**. Before marking any phase done, run `graded-project-guard`, check the evidence against `context/grading_rubric.md`, and re-run the "done when" checks.

Efficiency: develop with short runs (`--minutes 3`); run long only to measure. Grep to line ranges rather than reading whole files; keep outputs short. **Lab 05A's containers must be stopped for any reported number.**

## Phase 0: Setup
**Graded under:** all of them indirectly (pinned machine, no secrets).
**No Docker until the student confirms Lab 05A's run has finished and its stack is stopped.** Non-Docker steps can start now.

1. Non-Docker: check `.gitignore` (`.env`, `landing/`, `checkpoints/`); create `.env` from `.env.example` (the student types the passwords; never echo them); confirm `spark/Dockerfile` exists; copy the global skills (`context/skills_map.md`); create `jobs/`, `sql/` and `CLAIMS.md` (`claim | value | how measured | evidence file | used in`; every number in reports, ADRs and the memo gets a row).
2. Docker (after 05A stops): `docker compose up -d --build`; check `docker compose ps`, the pinned 2 CPU / 4 GB (`docker inspect`), the database health check, and the Spark UI on `SPARK_UI_PORT`.
3. Clock skew: compare Windows time, the Spark container's `date` and PostgreSQL's `now()`.
4. Short generator run (`--cohort <name> --minutes 3`); confirm files land and the container sees them.

**Done when:** stack healthy, limits verified, skew known, files landing. **Status:** done (2026-12-18; see `evidence/phase0_setup.txt`)

## Phase 1: Diagnose
**Graded under:** 1 Analyze.
1. `profile-feed` on a 20-minute normal run plus one `--replay`. Settle every item in `context/data_hypotheses.md`; add new findings.
2. Measure the real λ₀ (events/s) and the lateness distribution.
3. Draft `data_findings.md`: ranked by danger to revenue and trust, with reconciling counts, decoys and what couldn't be verified.

**Done when:** every hypothesis settled with counts; λ₀ and the lateness distribution recorded. **Status:** done (2026-12-18; $\lambda_0 = 26.324\text{ ev/s}$, $\theta = 1500\text{ s}$ covering $99.591\%$; see `data_findings.md` & `reports/profile_report.html`)

## Phase 2: Build the pipeline
**Graded under:** 2 Ingestion; 3 Processing.
1. `sql/schema.sql`: events, quarantine, scoreboard, processed_batches (query_id, batch_id), ingest_log, with comments.
2. The streaming query (file source, explicit schema, all the parsing rules; set `spark.sql.shuffle.partitions` small at 4–8 **before** the first run with a checkpoint, since stateful checkpoints lock it) → `foreachBatch` → **one transaction**: sentinel, raw `ON CONFLICT DO NOTHING RETURNING`, quarantine, scoreboard by inserted rows only (`correctness_model.md`).
3. Late-data threshold θ chosen from the measured lateness, with the count of rows beyond it reported.
4. `reconcile-feed` after a normal run **and** after `--replay`: the three proofs return zero differences. Build Phase 5 drill tools early (kill script + before/after snapshot of checkpoint `offsets/`/`commits/` and table counts).

**Done when:** runs continuously; the re-upload test proves raw and scoreboard exact. **Status:** done (2026-12-18; 460 normal + 230 `--replay` files reconciled with 0 diffs & identical MD5s; see `evidence/reconcile_before_replay.json`, `evidence/reconcile_after_replay.json`, `reports/reconcile_report.html`)

## Phase 3: Freshness and load
**Graded under:** 2 Ingestion; 5 Load test and the ADR.
1. `measure-latency`: landed → queryable p50/p95/max on a normal 20-minute run and a flash-sale run; `latency_report.md` (headline numbers live only here; other docs link to it). For timed runs: restart the Spark container first, alternate A/B pairs, note drift over long runs, 05A stopped.
2. Fit D = a + b·n, and c (listing drift); measure `spark.sql.shuffle.partitions` 4 vs 8, bulk inserts vs. row loops, and `cleanSource=archive` or the in-Docker landing volume, one change at a time.
3. Load test steps (`math_model.md` §4) to the breaking point or the generator's ceiling.
4. Build and time the simpler design (a polling script) at the same rates, for a fair hearing.

**Done when:** 30 s shown held (or honestly missed) at today's rate, with the breaking point and flip volume known. **Status:** done (2026-12-19; Spark normal `p95=11.65 s`, flash `p95=0.70 s`, submitted `cleanSource=archive` holds through `3,000 ev/s` `p95=26.60–27.61 s` and `90-min` soak `p95=8.40 s`, `slope=+0.018 s/min`; `P=5 s` poller holds `p95=4.90 s` at `170 ev/s` and `5.89 s` at `3,000 ev/s` — no flip below `3,000 ev/s`; see `latency_report.md` & `reports/latency_report.html`)

## Phase 4: Freshness alert
**Graded under:** 6 Alert.
1. `freshness_check.py` **outside** the job: staleness = oldest landed-but-uncommitted file; fire after k checks, clear after m, repeat at most every R minutes (`math_model.md` §5).
2. Deliver to Mailpit (`--profile alerts`). Show it firing (pause the job) and clearing; no flood during a flash-sale run.
3. Write who acts on it and their first step (into `runbook.md`).

**Done when:** firing and clearing captured, with the parameters defended. **Status:** done (2026-12-19; `0` alerts during `90-min` soak + flash sale; forced pause `[ALERT]` `20:42:01Z` -> `[RESOLVED]` `20:43:11Z`; see `evidence/soak_90m_summary.json` & `decisions/ADR-005-freshness-alert-hysteresis.md`)

## Phase 5: Drills (ready as soon as Phase 2 works; they're unannounced)
**Graded under:** 7 Operate.
1. `runbook.md` for a teammate who has never seen the code: start, stop, check, healthy vs. stuck, when the alert fires, both drills, and when a checkpoint may and may not be deleted.
2. Rehearse both: kill mid-batch; ship an aggregation change with a new checkpoint, re-read the day's files, and prove the switch-over. Use `stream-incident`.
3. Real drills: recover, prove, and write `postmortem.md` (blameless, timeline from logs, detection time, impact, owned actions). Update the runbook.

**Done when:** both rehearsed successfully with the proofs. **Status:** done (2026-12-18; Drill 1 batch `16` `SIGKILL` & Drill 2 `v1 -> v2` `714`-file switch-over both closed with `0` diffs; see `postmortem.md`, `runbook.md`, `knowledge/incidents.yaml`)

## Phase 6: Write-up
**Graded under:** 4 Reasoning; 5; 8 Client.
1. ADRs in `decisions/`: writing to PostgreSQL; duplicate-safety (raw and scoreboard); late data; "Is Spark justified at this volume?"; plus one for each other judgement call (alert parameters, landing location, scoreboard design).
2. `client_memo.md`: one page, no tool names. What she hoped for, **yes or no on re-upload risk (raw and scoreboard)**, whether it's the right size, what couldn't be verified.
3. One improvement beyond the brief, built, plus `improvement.md` (candidate: a cart-to-purchase ratio alert per category during a sale, the exact signal Nana missed).
4. Final check against the rubric and the brief, plus an independent grading pass by a fresh agent given only `context/grading_rubric.md` and the repo; fix everything it finds.

**Done when:** every deliverable is present and checked. **Status:** done (2026-12-18; 6 ADRs `ADR-001`..`ADR-006`, `client_memo.md`, `improvement.md` + `jobs/cart_drop_alert.py`, `CLAIMS.md`, `REQUIREMENTS.md` verified)

## Stretch: queue swap (only after Phase 6)
**Graded under:** 9. Same job on the Redpanda topic with minimal change, replay onto the topic proven safe, and an ADR on offsets, consumer groups, partitions, retention, and a dated recommendation. **Status:** done (2026-12-18; 3-partition `shopper-events` topic, `--replay --sink kafka` left `events=22,094` & `scoreboard=533` MD5s unchanged with `0` diffs; see `decisions/ADR-006-queue-swap-redpanda.md`, `evidence/kafka_*`)
