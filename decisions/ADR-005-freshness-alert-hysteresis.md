# ADR-005: Monitor uncommitted-file staleness outside Spark with hysteresis (c = 10 s, k = 2, m = 2, R = 15 min)

- **Status:** Accepted
- **Date:** 2026-12-18
- **Decision owner:** Data Engineering

## Context

Nana Adjei wants to hear from the system—not from a shopper—whenever live numbers stop being fresh (`> 30 s`), and the brief warns that an alert firing every minute of a two-hour flash sale is as useless as none. Two structural traps defeat naive streaming alerts:

1. **The dead-job blind spot:** An alert check placed inside `foreachBatch` or a Spark `StreamingQueryListener` executes only while the Spark JVM is alive and completing batches. If the driver crashes, hangs on a database lock, or is killed (`Drill 1`), an internal alert dies silently with it.
2. **Spike flapping and promotion floods:** Single slow folder-listing cycles on a shared host briefly push one batch near threshold, while an unresolved outage checked every 10 seconds without rate limiting sends `360` emails/hour (`720` emails across a two-hour flash sale), training on-call engineers to mute the inbox.

## Decision

We run `jobs/freshness_check.py` as an independent external process outside Spark, measuring staleness as:

$$\text{staleness}(\text{now}) = \text{now} - \min\{\text{mtime}(f) : f \in \text{landing/} \setminus \text{ingest\_log}\}$$

(`0` when every landed CSV is committed in PostgreSQL `ingest_log`). We sample every **$c = 10\text{ s}$**, fire `[ALERT]` to Mailpit after **$k = 2$** consecutive checks above `30.0 s`, repeat at most once every **$R = 15\text{ min}$** while unresolved, and send `[RESOLVED]` after **$m = 2$** consecutive checks at or below `30.0 s`.

## Alternatives considered

### Alternative A: Alert inside Spark `foreachBatch` when `committed_at - landed_at > 30 s`

- **How it would work:** Have `write_batch.py` send an SMTP email whenever any file's `freshness_seconds` exceeds `30.0`.
- **Why it is attractive:** Zero external process to schedule or monitor.
- **Why rejected:** When Spark is stopped or killed (`Drill 1`), zero batches commit, so `write_batch.py` never executes and **never alerts**. Nana sees a frozen scoreboard with zero warning.

### Alternative B: Query `now() - MAX(committed_at)` in `ingest_log` alone

- **How it would work:** Fire whenever no new commit has landed in PostgreSQL for 30 seconds.
- **Why it is attractive:** Requires only a SQL query with no filesystem access to `landing/`.
- **Why rejected:** During a quiet overnight minute when no shoppers are active and zero new CSV files land, `now() - MAX(committed_at)` exceeds 30 seconds even though the pipeline is healthy and `0` files are waiting. Comparing `landing/` file mtimes against `ingest_log` fires *only* when real landed data is waiting uncommitted.

### Alternative C: Immediate single-sample firing ($k = 1$, no repeat throttle $R = 0$)

- **How it would work:** Send an email on every 10-second check where staleness exceeds `30 s`.
- **Why it is attractive:** Shaves 10 seconds off worst-case detection latency.
- **Why rejected:** Any isolated single-check transient spike triggers a false page, and a 20-minute incident floods on-call with `120` duplicate emails instead of `2` (`[ALERT]` at `t = 0` and one reminder at `t = 15 min`, followed by `[RESOLVED]`).

## Consequences

- **What this buys:** Guaranteed detection of both slow *and* dead jobs—worst-case staleness at alert time is $\approx 30 + (k + 1) \cdot c = 30 + (2 + 1) \times 10\text{ s} = 60\text{ s}$ (accepted trade-off against false alarms)—immunity to single-sample spikes (since normal batch cycle time documented in `latency_report.md` is well under $k \cdot c = 20\text{ s}$), clean `[RESOLVED]` closure once `m = 2` healthy checks pass, and at most `8` reminder emails across an entire 2-hour unresolved incident ($R = 15\text{ min}$). Verified on the `90-minute` submitted-config soak (`evidence/soak_90m_summary.json`, `2 CPU / 4 GiB`, Lab 05A stopped): `0` alerts during the `10-min` `--flash-sale` window (`19:50:57Z–20:00:59Z`) and `0` across all `90 min`; on forced Spark pause (`20:41:13.69Z`), `[ALERT]` fired at `2026-12-19T20:42:01.04Z` (`44.74 s`, `3` uncommitted files, `1` email), and after resume (`20:42:23.88Z`), `[RESOLVED]` cleared at `2026-12-19T20:43:11.35Z`.
- **What this costs:** One lightweight Python process polling `landing/` directory entries and `SELECT source_file FROM ingest_log` every 10 seconds, plus an additional `10–20 s` hysteresis confirmation window before paging on-call.
- **What it costs the client if I am wrong:** If `freshness_check.py` itself stops without a process supervisor (`systemd` or Docker `restart: unless-stopped`), alert coverage goes dark; in production `freshness_check.py` must run as its own supervised Compose service with a daily heartbeat email. Conversely, if $c = 10\text{ s}, k = 2$ proves too sensitive on shared storage with 20-second I/O stalls, raising $k$ from `2` to `3` increases worst-case detection delay from `30 s` to `40 s`.
- **What would make me revisit this:** Migration from the CSV folder source to Redpanda/Kafka (`Stretch`), where uncommitted staleness must be measured from broker consumer-lag timestamps (`end_offset - committed_offset`) rather than `landing/` file mtimes.

## What this survives

- Complete Spark driver crash, `SIGKILL`, or JVM OOM (`staleness` climbs by `+10 s` per check and fires on check 2 past `30 s`).
- Flash-sale traffic surges (`2×` baseline traffic stays well below `30 s` in `latency_report.md`, producing `0` false alerts; even under sustained overload past breaking point, $R = 15\text{ min}$ suppresses inbox flooding).
- Idle periods with zero new files landing (`uncommitted` set is empty, so `staleness = 0.0 s`).
