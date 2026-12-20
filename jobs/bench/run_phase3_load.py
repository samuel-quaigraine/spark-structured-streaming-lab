#!/usr/bin/env python3
"""Phase 3 baseline runs, stepped --rate load test, and simpler polling comparison.

Runs (all with Lab 05A verified stopped and `spark` container restarted before each timed run):
  1. Spark 20-minute normal run (`cohort_1`, ~26.3 ev/s) on Windows bind mount -> measures
     steady-state p50/p95/max AND 20-minute bind-mount listing drift c as N grows 0..400.
  2. Spark 5-minute `--flash-sale` run (~56 ev/s) on winning storage config.
  3. Spark stepped `--rate` load test: 81 -> 170 -> 340 -> 700 -> 1500 -> 3000 ev/s
     (5 minutes per step), stopping at p95 > 30 s, sustained positive slope, or generator ceiling.
  4. Simpler Python + psycopg polling script (`jobs/simple_poller.py`) on identical 2 CPU / 4 GiB
     container:
       - Developer's `P = 60 s` proposal (2.5 min at normal rate) proving L_max >= 60 s > 30 s.
       - Fair-hearing `P = 5 s` across matching rate steps up to breaking point / ceiling.
"""
from __future__ import annotations

import argparse
import datetime as dt
import json
import re
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
ACHIEVED_RE = re.compile(r"achieved\s+([\d,]+)\s+events/s")
WRITTEN_RE = re.compile(r"(\d+)\s+file\(s\),\s+(\d+)\s+row\(s\)\s+written")


def sh(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True, check=check)


def assert_05a_stopped() -> None:
    ps = sh(["docker", "ps", "--format", "{{.Names}}"]).stdout.splitlines()
    bad = [n for n in ps if "distributed-batch-processing" in n or n.startswith("kk-")]
    if bad:
        raise RuntimeError(f"Lab 05A containers running during measurement: {bad}")


def clear_all_tables() -> None:
    sh([
        "docker", "compose", "exec", "-T", "db", "psql", "-U", "kloudkart", "-d", "kloudkart",
        "-c", "TRUNCATE events, scoreboard, quarantine, duplicate_events, processed_batches, ingest_log, pipeline_runs RESTART IDENTITY;"
    ])


def run_step(
    scenario: str,
    engine_kind: str,
    qid: str,
    minutes: float,
    rate: int = 0,
    flash_sale: bool = False,
    storage_mode: str = "bind_archive",
    shuffle_parts: int = 4,
    poll_seconds: float = 5.0,
    notes: str = "",
) -> dict:
    print(f"\n=== [{dt.datetime.now(dt.timezone.utc).strftime('%H:%M:%SZ')}] {scenario} ({engine_kind}, rate={rate or ('flash' if flash_sale else 'normal')}, min={minutes}, storage={storage_mode}) ===", flush=True)
    assert_05a_stopped()
    sh(["docker", "compose", "restart", "spark"])
    clear_all_tables()

    host_ckpt = ROOT / "checkpoints" / qid
    host_prog = ROOT / "checkpoints" / f"{qid}_progress.jsonl"
    shutil.rmtree(host_ckpt, ignore_errors=True)
    host_prog.unlink(missing_ok=True)

    if storage_mode == "docker_linux":
        container_landing = f"/tmp/{qid}_landing"
        sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", f"rm -rf {container_landing} && mkdir -p {container_landing}"])
        clean_flag, archive_arg = "off", ""
    else:
        host_bind_dir = ROOT / "checkpoints" / f"{qid}_landing"
        host_arch_dir = ROOT / "checkpoints" / f"{qid}_archive"
        shutil.rmtree(host_bind_dir, ignore_errors=True)
        shutil.rmtree(host_arch_dir, ignore_errors=True)
        host_bind_dir.mkdir(parents=True, exist_ok=True)
        container_landing = f"/opt/kloudkart/checkpoints/{qid}_landing"
        clean_flag = "archive" if storage_mode == "bind_archive" else "off"
        archive_arg = f"--archive-dir /opt/kloudkart/checkpoints/{qid}_archive" if clean_flag == "archive" else ""

    if engine_kind == "spark":
        start_cmd = (
            f"spark-submit /opt/kloudkart/jobs/stream_events.py "
            f"--query-id {qid} --shuffle-partitions {shuffle_parts} "
            f"--landing-dir {container_landing} --clean-source {clean_flag} {archive_arg} "
            f"> /tmp/{qid}_driver.log 2>&1"
        )
        sh(["docker", "compose", "exec", "-d", "spark", "sh", "-c", start_cmd])
        for _ in range(45):
            out = sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", f"grep -c 'query_started' /tmp/{qid}_driver.log || true"], check=False).stdout.strip()
            if out and out != "0":
                break
            time.sleep(1)
        engine_label = f"spark_4.1.3_p{shuffle_parts}_{storage_mode}"
    else:
        start_cmd = (
            f"python3 /opt/kloudkart/jobs/simple_poller.py "
            f"--query-id {qid} --poll-seconds {poll_seconds} --max-files 500 "
            f"--landing-dir {container_landing} "
            f"--progress-out /opt/kloudkart/checkpoints/{qid}_progress.jsonl "
            f"> /tmp/{qid}_driver.log 2>&1"
        )
        sh(["docker", "compose", "exec", "-d", "spark", "sh", "-c", start_cmd])
        time.sleep(1.0)
        engine_label = f"simple_poller_P{poll_seconds:g}s_{storage_mode}"

    since_utc = dt.datetime.now(dt.timezone.utc).isoformat()
    gen_args = ["--cohort", "cohort_1", "--minutes", str(minutes)]
    if rate > 0:
        gen_args += ["--rate", str(rate)]
    if flash_sale:
        gen_args += ["--flash-sale"]

    t0 = time.perf_counter()
    if storage_mode == "docker_linux":
        gen_res = sh([
            "docker", "compose", "exec", "-T", "spark", "python3", "/opt/kloudkart/event_generator.py",
            "--out", container_landing, *gen_args,
        ])
    else:
        gen_res = sh([
            sys.executable, "event_generator.py",
            "--out", str(ROOT / "checkpoints" / f"{qid}_landing"), *gen_args,
        ])
    elapsed = max(time.perf_counter() - t0, 1e-3)

    m_ach = ACHIEVED_RE.search(gen_res.stdout)
    m_wrt = WRITTEN_RE.search(gen_res.stdout)
    files_written = int(m_wrt.group(1)) if m_wrt else 0
    rows_written = int(m_wrt.group(2)) if m_wrt else 0
    achieved_eps = float(m_ach.group(1).replace(",", "")) if m_ach else round(rows_written / elapsed, 2)
    asked_eps = float(rate) if rate > 0 else (57.0 if flash_sale else 26.32)

    # Wait up to 65s for final batch(es) to drain (allows P=60s poller to complete its cycle)
    wait_cap = 70 if (engine_kind != "spark" and poll_seconds >= 30) else 40
    for _ in range(wait_cap):
        cnt = sh([
            "docker", "compose", "exec", "-T", "db", "psql", "-U", "kloudkart", "-d", "kloudkart",
            "-tAc", f"SELECT COUNT(*) FROM ingest_log WHERE query_id='{qid}';"
        ]).stdout.strip()
        if cnt.isdigit() and int(cnt) >= files_written:
            break
        time.sleep(1)

    json_name = f"load_{qid}.json"
    lt_res = sh([
        "docker", "compose", "exec", "-T", "spark", "python3", "/opt/kloudkart/jobs/load_test.py",
        "--scenario", scenario,
        "--engine", engine_label,
        "--query-id", qid,
        "--since-utc", since_utc,
        "--rate-asked", str(asked_eps),
        "--rate-achieved", str(achieved_eps),
        "--progress-jsonl", f"/opt/kloudkart/checkpoints/{qid}_progress.jsonl",
        "--notes", notes,
        "--csv-out", "/opt/kloudkart/checkpoints/measurements.csv",
        "--json-out", f"/opt/kloudkart/checkpoints/{json_name}",
    ])
    sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", "pkill -TERM -f '[s]tream_events.py|[s]imple_poller.py' || true"], check=False)

    if storage_mode != "docker_linux":
        shutil.rmtree(ROOT / "checkpoints" / f"{qid}_landing", ignore_errors=True)
        shutil.rmtree(ROOT / "checkpoints" / f"{qid}_archive", ignore_errors=True)
    else:
        sh(["docker", "compose", "exec", "-T", "spark", "rm", "-rf", container_landing])
    shutil.rmtree(host_ckpt, ignore_errors=True)

    src_json = ROOT / "checkpoints" / json_name
    dst_json = ROOT / "evidence" / json_name
    shutil.copy2(src_json, dst_json)
    shutil.copy2(ROOT / "checkpoints" / "measurements.csv", ROOT / "evidence" / "measurements.csv")
    print(lt_res.stdout, flush=True)
    data = json.loads(dst_json.read_text(encoding="utf-8"))
    data["rate_asked_eps"] = asked_eps
    data["rate_achieved_eps"] = achieved_eps
    data["files_written"] = files_written
    data["rows_written"] = rows_written
    return data


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--storage", choices=["bind_archive", "docker_linux"], default="docker_linux")
    ap.add_argument("--partitions", type=int, default=4)
    ap.add_argument("--phase", choices=["spark_only", "poller_only", "all"], default="all")
    ap.add_argument("--poller-minutes", type=float, default=3.5)
    args = ap.parse_args()

    if args.phase in ("spark_only", "all"):
        (ROOT / "checkpoints" / "measurements.csv").unlink(missing_ok=True)
    all_runs = []
    spark_steps_tested = [81, 170, 340, 700, 1500, 3000]

    if args.phase in ("spark_only", "all"):
        # 1. Mandatory 20-minute normal run on raw Windows bind mount (exposes real 20-min freshness + bind-mount listing drift c)
        all_runs.append(run_step(
            scenario="normal_20min_bind_mount",
            engine_kind="spark",
            qid="p3_norm20m",
            minutes=20.0,
            storage_mode="bind_raw",
            shuffle_parts=args.partitions,
            notes="20-min normal cohort_1 feed on Windows bind mount (0->400 files)",
        ))

        # 2. Flash-sale 5-minute run (~56 ev/s)
        all_runs.append(run_step(
            scenario="flash_sale_5min",
            engine_kind="spark",
            qid="p3_flash5m",
            minutes=5.0,
            flash_sale=True,
            storage_mode=args.storage,
            shuffle_parts=args.partitions,
            notes="Flash-sale (~2.1x normal) 5-min hold",
        ))

        # 3. Stepped --rate load test (5 minutes per step per measure-latency SKILL.md)
        spark_steps_tested = []
        for rate in [81, 170, 340, 700, 1500, 3000]:
            spark_steps_tested.append(rate)
            res = run_step(
                scenario=f"spark_step_{rate}eps",
                engine_kind="spark",
                qid=f"p3_spk_{rate}",
                minutes=5.0,
                rate=rate,
                storage_mode=args.storage,
                shuffle_parts=args.partitions,
                notes=f"Stepped load test target {rate} ev/s (5-min hold)",
            )
            all_runs.append(res)
            p95 = res["window"]["p95_s"]
            slope = res["window"]["slope_s_per_min"]
            ach = res["rate_achieved_eps"]
            if p95 > 30.0:
                print(f"!!! Spark broke 30s SLA at rate={rate} (p95={p95}s)", flush=True)
                break
            if p95 > 15.0 and slope > 2.0:
                print(f"!!! Spark backlog growing unboundedly at rate={rate} (slope={slope}s/min)", flush=True)
                break
            if ach < 0.65 * rate:
                print(f"!!! Generator ceiling reached at rate={rate} (achieved {ach} vs asked {rate} ev/s)", flush=True)
                break
        (ROOT / "evidence" / "phase3_spark_load_summary.json").write_text(json.dumps(all_runs, indent=2), encoding="utf-8")

    if args.phase in ("poller_only", "all"):
        prev_spark_path = ROOT / "evidence" / "phase3_spark_load_summary.json"
        if args.phase == "poller_only" and prev_spark_path.exists():
            prev = json.loads(prev_spark_path.read_text(encoding="utf-8"))
            spark_steps_tested = [
                int(r["rate_asked_eps"]) for r in prev
                if r["scenario"].startswith("spark_step_")
            ] or spark_steps_tested

        # 4. Simpler polling design: (a) Developer's P=60s proposal at normal rate (2.5 min)
        all_runs.append(run_step(
            scenario="poller_P60s_normal",
            engine_kind="poller",
            qid="p3_pol60_norm",
            minutes=2.5,
            poll_seconds=60.0,
            storage_mode=args.storage,
            notes="Developer 1-minute polling proposal: fails <=30s SLA by construction",
        ))

        # 5. Simpler polling design: (b) Fair hearing P=5s across the exact same steps
        poller_rates = [0, -1] + spark_steps_tested
        for r in poller_rates:
            is_flash = (r == -1)
            rate_val = 0 if r <= 0 else r
            label = "normal" if r == 0 else ("flash" if is_flash else f"{r}eps")
            res = run_step(
                scenario=f"poller_P5s_{label}",
                engine_kind="poller",
                qid=f"p3_pol5_{label}",
                minutes=args.poller_minutes,
                rate=rate_val,
                flash_sale=is_flash,
                poll_seconds=5.0,
                storage_mode=args.storage,
                notes=f"Fair-hearing Python+psycopg poller (P=5s) at {label}",
            )
            all_runs.append(res)
            if res["window"]["p95_s"] > 30.0 or (rate_val > 0 and res["rate_achieved_eps"] < 0.65 * rate_val):
                break
        (ROOT / "evidence" / "phase3_poller_load_summary.json").write_text(json.dumps(all_runs, indent=2), encoding="utf-8")

    print("\nPHASE 3 RUN COMPLETE -> evidence/measurements.csv")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
