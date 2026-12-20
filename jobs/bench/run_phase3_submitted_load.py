#!/usr/bin/env python3
"""Phase 3 Follow-up: Submitted-config load test (cleanSource=archive, in-Docker landing, bulk COPY, 4 partitions).

Runs Spark AND simple_poller.py (P = 5 s) through 340, 700, 1,500, 3,000 ev/s (5 min each;
plus an 8-min longer hold at Spark's last stable step), stopping on p95 > 30 s, sustained
positive slope (> 2.0 s/min), or generator ceiling (achieved < 0.65 * asked).
All runs: 2 CPU / 4 GiB (2 GiB driver), Lab 05A verified stopped, spark restarted before each run.
"""
from __future__ import annotations

import datetime as dt
import json
import re
import shutil
import subprocess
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


def run_step(scenario: str, engine_kind: str, qid: str, rate: int, minutes: float, notes: str) -> dict:
    print(f"\n=== [{dt.datetime.now(dt.timezone.utc).strftime('%H:%M:%SZ')}] {scenario} ({engine_kind}, rate={rate}, min={minutes}) ===", flush=True)
    assert_05a_stopped()
    sh(["docker", "compose", "restart", "spark"])
    clear_all_tables()

    host_ckpt = ROOT / "checkpoints" / qid
    host_prog = ROOT / "checkpoints" / f"{qid}_progress.jsonl"
    shutil.rmtree(host_ckpt, ignore_errors=True)
    host_prog.unlink(missing_ok=True)

    landing_dir = f"/tmp/{qid}_landing"
    archive_dir = f"/tmp/{qid}_archive"
    sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", f"rm -rf {landing_dir} {archive_dir} && mkdir -p {landing_dir} {archive_dir}"])

    if engine_kind == "spark":
        start_cmd = (
            f"spark-submit /opt/kloudkart/jobs/stream_events.py "
            f"--query-id {qid} --shuffle-partitions 4 "
            f"--landing-dir {landing_dir} --clean-source archive --archive-dir {archive_dir} "
            f"> /tmp/{qid}_driver.log 2>&1"
        )
        sh(["docker", "compose", "exec", "-d", "spark", "sh", "-c", start_cmd])
        for _ in range(45):
            out = sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", f"grep -c 'query_started' /tmp/{qid}_driver.log || true"], check=False).stdout.strip()
            if out and out != "0":
                break
            time.sleep(1)
        engine_label = "spark_4.1.3_p4_bulk_docker_linux_archive"
    else:
        start_cmd = (
            f"python3 /opt/kloudkart/jobs/simple_poller.py "
            f"--query-id {qid} --poll-seconds 5.0 --max-files 500 "
            f"--landing-dir {landing_dir} "
            f"--progress-out /opt/kloudkart/checkpoints/{qid}_progress.jsonl "
            f"> /tmp/{qid}_driver.log 2>&1"
        )
        sh(["docker", "compose", "exec", "-d", "spark", "sh", "-c", start_cmd])
        time.sleep(1.0)
        engine_label = "simple_poller_P5s_docker_linux"

    since_utc = dt.datetime.now(dt.timezone.utc).isoformat()
    t0 = time.perf_counter()
    gen_res = sh([
        "docker", "compose", "exec", "-T", "spark", "python3", "/opt/kloudkart/event_generator.py",
        "--cohort", "cohort_1", "--out", landing_dir, "--rate", str(rate), "--minutes", str(minutes),
    ])
    elapsed = max(time.perf_counter() - t0, 1e-3)

    m_ach = ACHIEVED_RE.search(gen_res.stdout)
    m_wrt = WRITTEN_RE.search(gen_res.stdout)
    files_written = int(m_wrt.group(1)) if m_wrt else 0
    rows_written = int(m_wrt.group(2)) if m_wrt else 0
    achieved_eps = float(m_ach.group(1).replace(",", "")) if m_ach else round(rows_written / elapsed, 2)

    for _ in range(45):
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
        "--rate-asked", str(rate),
        "--rate-achieved", str(achieved_eps),
        "--progress-jsonl", f"/opt/kloudkart/checkpoints/{qid}_progress.jsonl",
        "--notes", notes,
        "--csv-out", "/opt/kloudkart/checkpoints/submitted_measurements.csv",
        "--json-out", f"/opt/kloudkart/checkpoints/{json_name}",
    ])
    sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", "pkill -TERM -f '[s]tream_events.py|[s]imple_poller.py' || true"], check=False)
    sh(["docker", "compose", "exec", "-T", "spark", "rm", "-rf", landing_dir, archive_dir], check=False)
    shutil.rmtree(host_ckpt, ignore_errors=True)

    shutil.copy2(ROOT / "checkpoints" / json_name, ROOT / "evidence" / json_name)
    shutil.copy2(ROOT / "checkpoints" / "submitted_measurements.csv", ROOT / "evidence" / "submitted_measurements.csv")
    print(lt_res.stdout, flush=True)
    data = json.loads((ROOT / "evidence" / json_name).read_text(encoding="utf-8"))
    data["rate_asked_eps"] = rate
    data["rate_achieved_eps"] = achieved_eps
    data["files_written"] = files_written
    data["rows_written"] = rows_written
    return data


def main() -> int:
    (ROOT / "checkpoints" / "submitted_measurements.csv").unlink(missing_ok=True)
    results = []

    spark_stable = []
    for rate in [340, 700, 1500, 3000]:
        res = run_step(
            scenario=f"spark_submitted_{rate}eps",
            engine_kind="spark",
            qid=f"sub_spk_{rate}",
            rate=rate,
            minutes=5.0,
            notes=f"Submitted config (cleanSource=archive, docker_linux, bulk, p=4) at {rate} ev/s",
        )
        results.append(res)
        p95 = res["window"]["p95_s"]
        slope = res["window"]["slope_s_per_min"]
        ach = res["rate_achieved_eps"]
        if p95 <= 30.0 and not (p95 > 15.0 and slope > 2.0) and ach >= 0.65 * rate:
            spark_stable.append(rate)
        if p95 > 30.0 or (p95 > 15.0 and slope > 2.0) or ach < 0.65 * rate:
            print(f"!!! Spark stop condition at rate={rate}: p95={p95}s slope={slope}s/m ach={ach}/{rate}", flush=True)
            break

    if spark_stable:
        last_stable = spark_stable[-1]
        results.append(run_step(
            scenario=f"spark_submitted_longhold_{last_stable}eps",
            engine_kind="spark",
            qid=f"sub_spk_hold_{last_stable}",
            rate=last_stable,
            minutes=8.0,
            notes=f"Longer 8-min stability hold at last stable Spark step ({last_stable} ev/s)",
        ))

    for rate in [340, 700, 1500, 3000]:
        res = run_step(
            scenario=f"poller_P5s_{rate}eps",
            engine_kind="poller",
            qid=f"sub_pol_{rate}",
            rate=rate,
            minutes=5.0,
            notes=f"Simpler poller (P=5s, docker_linux) at {rate} ev/s",
        )
        results.append(res)
        p95 = res["window"]["p95_s"]
        slope = res["window"]["slope_s_per_min"]
        ach = res["rate_achieved_eps"]
        if p95 > 30.0 or (p95 > 15.0 and slope > 2.0) or ach < 0.65 * rate:
            print(f"!!! Poller stop condition at rate={rate}: p95={p95}s slope={slope}s/m ach={ach}/{rate}", flush=True)
            break

    (ROOT / "evidence" / "phase3_submitted_load_summary.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    print("\nSUBMITTED-CONFIG LOAD TESTS COMPLETE -> evidence/submitted_measurements.csv", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
