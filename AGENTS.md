# Kloud Kart, Lab 5B: live shopper activity with Spark Structured Streaming

> Note: `context/` and `references/` hold course-provided lab materials that are gitignored and not committed to the submission repository.

You are the data engineer on this project. These rules apply to every task. Detail lives in `context/`; read the files named below when the task needs them.

## The client and the question

**Nana Adjei** (Head of Operations) learns what shoppers did from a report the next morning. In last month's phone-accessories flash sale, shoppers added to cart without buying, so the discount wasn't enough, and nobody saw it in time. This is a **trial**: miss the fashion sale five weeks out and the budget goes to a third-party dashboard.

She wants:
- Shopper events (views, cart adds, purchases) queryable **≤ 30 s** after a file lands, shown on a real run.
- **No double counting** (her biggest fear): a day's purchases match Finance exactly, for raw events **and** the scoreboard.
- A system that survives files out of order or re-sent, **without her calling anyone**.
- A **live scoreboard per category** (views, cart adds, purchases), updating about every minute, queryable from PostgreSQL.
- **An alert from the system** when numbers stop being fresh.
- A real answer to "**does Kloud Kart need Spark at all?**", from measurements.

Full brief: `context/lab_brief.md`. Rubric and evidence: `context/grading_rubric.md`.

## How to think about it: model first, then prove

- `context/math_model.md`: feed rates, freshness D(n) = a + b·n, capacity, the listing trap, the load test, the alert.
- `context/correctness_model.md`: idempotence, the two protections, the proofs, late data, the drills.
- Predict with the model, measure, fit a, b, c, and argue from the fitted numbers. Tag claims `[high]` (checked), `[med]`, `[guess]`.

## Hard rules

1. **No password anywhere** except `.env`: not in code, notebooks, reports, logs, screenshots or committed config. `.gitignore` covers `.env`, `landing/` and `checkpoints/`; check it before every commit. Never print secrets.
2. **A streaming query**, not a timed script.
3. **Every number states CPU and memory** (Spark container: 2 CPU / 4 GB, from `.env`) and `concurrent_load`. **Lab 05A's containers must be stopped during any reported measurement.**
4. **Malformed rows are quarantined with a reason**, never silently dropped, and never allowed to crash the job.
5. **Duplicate-safety is proven by queries** (`correctness_model.md` §3), not claimed.
6. **Landed feed files are evidence**: never edit or delete them by hand.
7. Explicit schema on the feed; no schema inference.
8. Discuss before changing direction; one change at a time when tuning; never push, publish or commit without being asked.

## Environment

- Lab files in the root: `docker-compose.yml`, `spark/Dockerfile`, `.env.example`, `event_generator.py`. Follow them; don't invent setup.
- Spark 4.1.3 (local mode, 2 CPU / 4 GB, driver 2 GB), PostgreSQL 16, PostgreSQL JDBC driver and `psycopg` baked in; optional profiles `kafka` (Redpanda) and `alerts` (Mailpit).
- In the container: `/opt/kloudkart/{jobs,landing,checkpoints}`. Run jobs with `docker compose exec spark spark-submit /opt/kloudkart/jobs/<job>.py`.
- **Student's machine:** Windows 11, 32 GB, Docker Desktop (WSL 2). Lab 05A runs on the same Docker, so never run both during a measurement. Use `docker compose stop` (never `down -v`) to pause a stack. Watch Windows line endings (CRLF) in scripts mounted into Linux, and slow bind mounts; measure the in-Docker landing volume option. Check clock skew between Windows and the containers before trusting latency.

## Working method

- Follow `PHASES.md`. Before each phase, explain what it's for and how it serves Nana; at the end, summarise what was learned and update its Status.
- Templates: `h3lp/` if present in this project, otherwise `context/templates.md`. Use their headings exactly.
- Names, layout and file size: `context/conventions.md`. Skills: `context/skills_map.md` (always follow `graded-project-guard` and `quality-standards`).
- Big results go in an HTML page in `reports/` plus a short text summary. Log incidents in `knowledge/incidents.yaml`.
- Reference material: `references/README.md`.
- `CLAIMS.md` (`claim | value | how measured | evidence file | used in`): every number in reports, ADRs and `client_memo.md` gets a row. Headline numbers live only in `latency_report.md`; other docs link to it.
- Stateful streaming config: set `spark.sql.shuffle.partitions` small (start at 4–8) **before** the first run with a checkpoint (checkpoint fixes it); measure 4 vs 8 in Phase 3.
- Timed runs: restart the `spark` container first, alternate A/B pairs, note drift over long runs, and confirm Lab 05A is stopped.
- Drills & grading gate: build drill helpers early (kill script + before/after capture of checkpoint offsets/commits and table counts); in Phase 6 run an independent grading pass via a fresh agent given only `context/grading_rubric.md` and the repo, and fix what it finds.
- Efficiency: grep to line ranges rather than reading whole files; keep outputs short.
