# ADR-004: Is Spark justified at this volume? Not on one 2 CPU / 4 GiB machine — no flip below 3,000 events/s (114× today's volume)

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Data Engineering

## Context

Nana Adjei asked directly whether Kloud Kart has "big data" or needs Spark at all on its pinned `2 CPU / 4 GiB` hardware (`Lab 05A` stopped). From `data_findings.md` and `latency_report.md`:

- **Measured normal traffic ($\lambda_0$):** `26.324 events/s` (~`2.27 M events/day`).
- **Flash sale (`~2.1×`):** `~57–64 events/s`.
- **3× annual growth:** `~81 events/s` normal, `~170 events/s` during a flash sale.
- **Stepped load ceiling tested:** `340 → 700 → 1,500 → 3,000 events/s` (`114×` today's volume) on Spark's submitted config (`cleanSource=archive`, in-Docker Linux, `bulk COPY`, `p=4`) and `jobs/simple_poller.py` (`P = 5 s`).

## Decision

**Kloud Kart does NOT need Spark on one `2 CPU / 4 GiB` machine at today's volume (`26.3 ev/s`), 3× flash-sale volume (`170 ev/s`), or anywhere below `3,000 events/s` (`114×` today's volume).** Measured head-to-head through `3,000 ev/s` (`latency_report.md`), **there is no flip below `3,000 events/s`** (the top tested step, where `event_generator.py` still achieved `3,000/3,000 ev/s`): `simple_poller.py` (`P = 5 s`) delivered `p95 = 5.89 s` (`max = 6.39 s`) vs. Spark's `p95 = 26.60–27.61 s` (`max = 30.61 s` on the 8-min hold).

We **reject** the developer's `P = 60 s` polling interval (`p95 = 59.19 s`, failing `≤ 30 s` by construction), run `simple_poller.py` (`P = 5 s`) for single-node file drops, and retain `jobs/stream_events.py` ready to activate **when Kloud Kart scales past `~3,500–4,000+ events/s` across multiple workers or adopts Redpanda/Kafka (`ADR-006`)**.

## Alternatives considered

### Alternative A: Run Spark Structured Streaming (`jobs/stream_events.py`) in production now

- **How it would work:** Keep Spark 4.1.3 running continuously in local mode (`2 CPU / 4 GiB`, `2 GiB` driver heap) with `cleanSource=archive` and `bulk COPY`.
- **Why it is attractive:** With `cleanSource=archive` enabled on native Linux storage, Spark held `≤ 30 s` all the way to **`3,000 ev/s`** (`p95 = 26.60 s` over 5 min; `p95 = 27.61 s` over 8 min, `1.44 M` rows, matching the model's $\lambda^* \approx 3,683\text{ ev/s}$ prediction), and provides built-in checkpointed recovery plus a `--source kafka` toggle (`ADR-006`).
- **Why rejected for today's single-node deployment:** Spark's JVM + Catalyst planning incurs **$a = 1.57\text{–}1.85\text{ s}$** fixed overhead at `3,000 ev/s` (vs. `0.083 s` for Python) and consumes `~1.5–2.0 GiB` RAM just to stay resident, making it **4.7× slower** (`p95 = 27.61 s` vs. `5.89 s`) on a single `2 CPU / 4 GiB` box.

### Alternative B: Developer's 1-minute polling script (`P = 60 s`)

- **How it would work:** Run `simple_poller.py --poll-seconds 60` via cron or a 60-second sleep loop.
- **Why it is attractive:** Simple and low resource usage.
- **Why rejected:** Measured `poller_P60s_normal` in `latency_report.md` yielded **`p50 = 35.31 s`, `p95 = 59.19 s`, `max = 59.52 s`**, breaking Nana's `≤ 30 s` SLA on over half of all files by construction.

### Quantitative Head-to-Head Across Planning & Load Steps (`2 CPU / 4 GiB`, Lab 05A Stopped)

| Step / Planning Point | Target Rate | Spark Submitted `cleanSource=archive` (`p95` / `max`) | Simpler Poller `P = 5 s` (`p95` / `max`) | Winner on `2 CPU / 4 GiB` |
|---|---|---|---|---|
| Today's normal (`λ₀`) | `26.3 ev/s` | `11.65 s` / `14.43 s` *(bind mount, `off`)* | `4.96 s` / `5.11 s` | Poller `P = 5 s` (2.3× lower p95) |
| Flash sale (`~2.1×`) | `~57–64 ev/s` | `0.70 s` / `3.06 s` *(`docker_linux`)* | `4.96 s` / `5.03 s` | Spark (`N ≤ 100`); Poller scales flat |
| 3× growth + flash sale | `170 ev/s` | *(covered by `340 ev/s` below)* | `4.90 s` / `5.14 s` | **Poller `P = 5 s`** |
| `340 ev/s` (`13×`) | `340 ev/s` | `8.28 s` / `10.55 s` | `4.91 s` / `5.20 s` | **Poller `P = 5 s` (1.7× lower p95)** |
| `700 ev/s` (`27×`) | `700 ev/s` | `9.20 s` / `11.34 s` | `5.06 s` / `5.38 s` | **Poller `P = 5 s` (1.8× lower p95)** |
| `1,500 ev/s` (`57×`) | `1,500 ev/s` | `11.85 s` / `15.76 s` | `5.33 s` / `5.69 s` | **Poller `P = 5 s` (2.2× lower p95)** |
| `3,000 ev/s` (`114×`, 5m / 8m) | `3,000 ev/s` | `26.60 s` / `28.20 s` (`8m`: `27.61 s` / `30.61 s`) | `5.89 s` / `6.39 s` | **Poller `P = 5 s` (4.7× lower p95)** |

### Flip Volume ($\lambda_{\text{flip}}$)

- **Measured result:** **No flip occurred anywhere up to `3,000 events/s` (`114×` today's volume)** on `2 CPU / 4 GiB`—neither engine hit the generator ceiling (`3,000/3,000 ev/s` achieved) and both passed `p95 ≤ 30 s`, with `simple_poller.py` maintaining a `4.7×` freshness advantage (`5.89 s` vs. `27.61 s`).
- **Where Spark wins ($\lambda_{\text{flip}}$):** Spark is justified only **above `~3,500–4,000+ events/s`** (where single-node Spark reaches $\lambda^* \approx 3,683\text{–}4,116\text{ ev/s}$ and needs multi-worker scaling) or when Kloud Kart adopts **Redpanda/Kafka (`ADR-006`)** or stateful multi-hour streaming joins.

## Consequences

- **What this buys:** Saves `~1.5+ GiB` of JVM RAM on Nana's ordinary server while keeping `p95 ≤ 5.9 s` all the way through `3,000 ev/s`, sharing the exact same `sql/schema.sql`, `feed_schema.py`, and `write_batch.py` transaction guarantees.
- **What this costs:** `simple_poller.py` lacks Spark's built-in `cleanSource=archive` rotation and Kafka offset tracking; pair it with periodic folder archiving or switch to `stream_events.py` if moving to Redpanda/Kafka.
- **What it costs the client if I am wrong:** If traffic unexpectedly jumps past single-node Python or PostgreSQL limits (`> 3,500+ ev/s`) or the storefront switches to Kafka, activating `stream_events.py` takes under 5 minutes via `runbook.md` with zero schema changes.
- **What would make me revisit this:** Sustained traffic above `3,000 ev/s`, adoption of Redpanda/Kafka (`ADR-006`), or multi-node stateful sessionization.

## What this survives

- Today's traffic (`26.3 ev/s`), `3×` flash sales (`170 ev/s`), and extreme burst testing up to **`3,000 ev/s` (`114×`)** well under the `30 s` SLA (`5.89 s` poller `p95`, `27.61 s` Spark `p95`).
