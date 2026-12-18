# Freshness & Load Test report

## Target

Deliver shopper events (views, cart adds, purchases) landed in CSV micro-batches to PostgreSQL queryability in **≤ 30 seconds** (`landed_at` to `committed_at`), holding through normal traffic ($\lambda_0 = 26.324\text{ events/s}$), flash sales (`~2.1×`, `~57–61 events/s`), `3×` annual growth (`81 events/s`), and `3×` growth during a flash sale (`170 events/s`), and compare Spark Structured Streaming against a simpler Python + `psycopg` polling script at identical hardware limits.

This document is the **single source of truth** for all headline latency, throughput, and fitted model parameters $(a, b, c)$.

## Method

- **Hardware / container spec:** Spark 4.1.3 local mode inside Docker pinned to **`2 CPU` / `4 GiB` RAM** (`NanoCpus=2000000000`, `Memory=4294967296`, `SPARK_DRIVER_MEMORY=2g`), writing to PostgreSQL 16.16 (`kloudkart_analytics`) on Windows 11 (`32 GB` host, Docker Desktop WSL 2).
- **Concurrent load:** **Lab 05A stopped** (`docker compose -p distributed-batch-processing-kloudkart stop`) before every single run (`evidence/phase0_setup.txt`).
- **What was timed:** `landed_at` = file modification time from Spark `_metadata.file_modification_time` (or `stat().st_mtime` for the poller); `committed_at` = PostgreSQL `clock_timestamp()` recorded at transaction end in `ingest_log`. Three-way UTC clock skew was measured at `+0.11 s` (`spark`) / `+0.12 s` (`db`) vs. Windows host (`< 0.15 s` bounded RTT, `< 0.5%` of the 30 s SLA).
- **Runs & protocol:** Cold container restart (`docker compose restart spark`) before every timed run, alternated `A/B` pairs for tuning experiments (`1.5 min` each), a `20-minute` normal run on the raw Windows bind mount (`0 → 400` files), a `5-minute` flash-sale run, `5-minute` stepped `--rate` holds (`81`, `170` events/s) stopping on sustained queue growth (`p95 > 15 s` and `slope > 2.0 s/min`), and `2.5–3.0 min` matched holds for the simpler polling script (`P = 60 s` and `P = 5 s`).
- **How to reproduce:**
  - `python scratch/run_phase3_ab.py` → `evidence/ab_measurements.csv`
  - `python scratch/run_phase3_load.py --phase spark_only --storage docker_linux --partitions 4` → `evidence/measurements.csv`
  - `python scratch/run_phase3_load.py --phase poller_only --storage docker_linux --poller-minutes 3.0` → `evidence/measurements.csv`
  - `python scratch/render_latency_html.py` → `reports/latency_report.html`

## Results

All runs below executed on **`2 CPU / 4 GiB` (`2 GiB` driver)** with **Lab 05A stopped**:

| Scenario | Engine & Storage | Asked (ev/s) | Achieved (ev/s) | Processed (ev/s) | Median (p50) | p95 | Worst (max) | Slope (s/min) | Target met? (p95 ≤ 30 s) |
|---|---|---|---|---|---|---|---|---|---|
| `normal_20min_bind_mount` | Spark 4.1.3 (`p=4`, Windows bind mount, `cleanSource=off`) | `26.3` | `26.3` | `26.2` | `8.05 s` | `11.65 s` | `14.43 s` | `+0.486` | **Yes** (drifting) |
| `flash_sale_5min` | Spark 4.1.3 (`p=4`, in-Docker Linux, `cleanSource=off`) | `57.0` | `61.3` | `61.8` | `0.46 s` | `0.70 s` | `3.06 s` | `-0.056` | **Yes** |
| `spark_step_81eps` | Spark 4.1.3 (`p=4`, in-Docker Linux, `cleanSource=off`) | `81.0` | `81.0` | `79.1` | `4.91 s` | `8.41 s` | `9.92 s` | `+1.675` | **Yes** (drifting) |
| `spark_step_170eps` | Spark 4.1.3 (`p=4`, in-Docker Linux, `cleanSource=off`) | `170.0` | `170.0` | `159.9` | `13.28 s` | `25.96 s` | `28.92 s` | `+5.661` | **Breaking** (`slope > 2 s/m`) |
| `poller_P60s_normal` | Simpler Poller (`P = 60 s`, in-Docker Linux) | `26.3` | `26.5` | `22.2` | `35.31 s` | `59.19 s` | `59.52 s` | `-2.544` | **No** (fails by design) |
| `poller_P5s_normal` | Simpler Poller (`P = 5 s`, in-Docker Linux) | `26.3` | `26.1` | `26.3` | `2.83 s` | `4.96 s` | `5.11 s` | `+0.136` | **Yes** |
| `poller_P5s_flash` | Simpler Poller (`P = 5 s`, in-Docker Linux) | `57.0` | `63.7` | `64.3` | `2.77 s` | `4.96 s` | `5.03 s` | `+0.073` | **Yes** |
| `poller_P5s_81eps` | Simpler Poller (`P = 5 s`, in-Docker Linux) | `81.0` | `81.0` | `81.5` | `2.65 s` | `4.85 s` | `5.07 s` | `-0.053` | **Yes** |
| `poller_P5s_170eps` | Simpler Poller (`P = 5 s`, in-Docker Linux) | `170.0` | `166.4` | `166.4` | `2.64 s` | `4.90 s` | `5.14 s` | `+0.028` | **Yes** |

### Fitted Latency Model Parameters ($D(n) = a + b \cdot n$, $a(t) = a_0 + c \cdot N(t)$)

- **Spark Structured Streaming (`bulk` COPY, `in-Docker Linux`):**
  - Baseline steady-state (`flash_sale_5min`, `100` files): $a = 0.648\text{ s}$, $b = 0.260\text{ ms/row}$ (`0.000260 s/row`), yielding theoretical steady-state capacity $\lambda^* = (1 - 2a/30)/b \approx 3,683\text{ ev/s}$ **when $N(t)$ is kept bounded**.
  - **File-accumulation drift (`cleanSource=off`):** On the 20-min Windows bind mount (`0 → 400` files), listing drift was **$c = 17.33\text{ ms/file}$** ($R^2 = 0.751$), driving total slope `+0.486 s/min`. Even on in-Docker Linux storage without archiving, high file arrival rates (`307` files at `81 ev/s`, `640` files at `170 ev/s`) exposed $c = 18.45\text{–}23.55\text{ ms/file}$ (`R² = 0.78–0.79`) and effective $b_{\text{eff}} = 6.02\text{–}11.91\text{ ms/row}$, pulling Spark's capacity down to $\lambda^* = 165.3\text{ ev/s}$ and causing unbounded queue growth (`+5.66 s/min`) at **`170 events/s`**.
- **Simpler Polling Script (`jobs/simple_poller.py`, `P = 5 s`, `in-Docker Linux`):**
  - Across `normal` → `170 ev/s` (`387` files): **$a_{\text{script}} = 0.039\text{–}0.055\text{ s}$** (~12× lower fixed overhead than Spark's JVM/Catalyst planning), **$b_{\text{script}} = 0.091\text{–}0.291\text{ ms/row}$**, and **$c_{\text{script}} = 0.005\text{–}0.026\text{ ms/file}$** (~900× lower directory-listing overhead than Spark `FileStreamSource` at `387` files), predicting $\lambda^*_{\text{script}} > 3,400\text{ ev/s}$ (`p95 = 4.90 s` at `170 ev/s`).

## Before / after

Controlled alternated `A/B` tuning trials (`1.5 min` each, Spark restarted before every run, `2 CPU / 4 GiB`, Lab 05A stopped, `evidence/ab_measurements.csv`):

| Experiment / Stage | Before (A) | After (B) | Change |
|---|---|---|---|
| **Write strategy (`340 ev/s`, alternated `A1/B1/A2/B2`)** | `row_loop` (`b = 0.778 / 0.896 ms/row`, `p95 = 3.13 / 2.95 s`) | `bulk COPY + CTE` (`b = 0.423 / 0.163 ms/row`, `p95 = 2.58 / 1.86 s`) | **2.9× lower `b`**, **27% lower `p95`** (`3.04 s → 2.22 s`) |
| **Shuffle partitions (`170 ev/s`, alternated `4/8/4/8`)** | `partitions = 4` (`p50 = 1.22 / 1.16 s`, `p95 = 2.63 / 2.06 s`) | `partitions = 8` (`p50 = 1.07 / 1.15 s`, `p95 = 1.85 / 2.10 s`) | **Negligible (~0.1 s)** on 2 CPUs (2-core saturation); kept `4` |
| **Listing trap (`81 ev/s`, `500` pre-seeded files)** | Raw Windows bind mount (`p50 = 7.53 s`, `p95 = 9.98 s`, `slope = +0.79 s/m`) | `bind + cleanSource=archive` (`p50 = 1.09 s`, `p95 = 2.98 s`) / `docker_linux` (`p50 = 0.65 s`, `p95 = 1.85 s`) | **−85.5% to −91.4% `p50`**; eliminates `500`-file bind-mount stall |

## Caveats

1. **Why `spark_step_170eps` hit breaking point even inside Docker:** Both `AB3c` (`docker_linux`, `94` files) and `flash_sale_5min` (`docker_linux`, `100` files) ran fast (`p95 ≤ 1.85 s`), whereas `spark_step_170eps` accumulated `640` files in `5` minutes with `cleanSource=off`, pushing Spark's `FileStreamSource` listing cost up by `+23.55 ms/file` and forcing Spark's breaking point at `170 ev/s`. With `cleanSource=archive` enabled, active directory size stays bounded per batch (`N <= 200`), preventing that accumulation.
2. **Generator file-count distortion under `--rate`:** To hit `170 ev/s` while writing `~80` rows per CSV, `event_generator.py` emits `~2.1 files/s` (`640` files in 5 min) instead of larger files every 3 seconds—stressing metadata listing harder than real 3-second storefront micro-batches.
3. **Host OS overhead:** Windows 11 + WSL 2 `9p` bind mounts add `~17 ms/file` listing drift (`normal_20min_bind_mount`); production Linux servers avoid cross-OS bind mounts, though `cleanSource=archive` remains essential over multi-day runs.
