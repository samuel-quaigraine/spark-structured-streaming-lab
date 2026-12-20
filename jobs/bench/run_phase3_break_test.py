#!/usr/bin/env python3
"""Step 1 (4k->6k->12k breaking/ceiling test) & Step 2 (15-min Spark holds at 700 & 1,500 ev/s)."""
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


def ols_slope(series: list[dict], min_elapsed_min: float = 0.0) -> float:
    pts = [(float(p["elapsed_min"]), float(p["freshness_s"])) for p in series if float(p["elapsed_min"]) >= min_elapsed_min]
    if len(pts) < 2:
        return 0.0
    n = len(pts)
    mx = sum(x for x, _ in pts) / n
    my = sum(y for _, y in pts) / n
    den = sum((x - mx) ** 2 for x, _ in pts)
    if den <= 0:
        return 0.0
    return sum((x - mx) * (y - my) for x, y in pts) / den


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
            f"--query-id {qid} --poll-seconds 5.0 --max-files 2000 "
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

    for _ in range(90):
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
        "--csv-out", "/opt/kloudkart/checkpoints/break_measurements.csv",
        "--json-out", f"/opt/kloudkart/checkpoints/{json_name}",
    ])
    sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", "pkill -TERM -f '[s]tream_events.py|[s]imple_poller.py' || true"], check=False)
    sh(["docker", "compose", "exec", "-T", "spark", "rm", "-rf", landing_dir, archive_dir], check=False)
    shutil.rmtree(host_ckpt, ignore_errors=True)

    shutil.copy2(ROOT / "checkpoints" / json_name, ROOT / "evidence" / json_name)
    shutil.copy2(ROOT / "checkpoints" / "break_measurements.csv", ROOT / "evidence" / "break_measurements.csv")
    data = json.loads((ROOT / "evidence" / json_name).read_text(encoding="utf-8"))
    series = data["window"].get("series", [])
    slope_post_2m = round(ols_slope(series, 2.0), 4)
    gt30 = [p for p in series if float(p["freshness_s"]) > 30.0]
    data["rate_asked_eps"] = rate
    data["rate_achieved_eps"] = achieved_eps
    data["files_written"] = files_written
    data["rows_written"] = rows_written
    data["slope_post_2m_s_per_min"] = slope_post_2m
    data["gt30_count"] = len(gt30)
    data["gt30_pct"] = round(100.0 * len(gt30) / max(len(series), 1), 3)
    print(lt_res.stdout.strip(), f"post2m_slope={slope_post_2m:+.3f} gt30={len(gt30)}/{len(series)}", flush=True)
    return data


def main() -> int:
    (ROOT / "checkpoints" / "break_measurements.csv").unlink(missing_ok=True)
    results = []

    for rate in [4000, 6000, 12000]:
        res = run_step(
            scenario=f"spark_submitted_{rate}eps",
            engine_kind="spark",
            qid=f"brk_spk_{rate}",
            rate=rate,
            minutes=5.0,
            notes=f"Breaking test Spark submitted config at {rate} ev/s",
        )
        results.append(res)
        p95 = res["window"]["p95_s"]
        slope = res["slope_post_2m_s_per_min"]
        ach = res["rate_achieved_eps"]
        if p95 > 30.0 or (p95 > 15.0 and slope > 1.0) or ach < 0.70 * rate:
            print(f"!!! Spark stopped at {rate}: p95={p95}s post2m_slope={slope}s/m ach={ach}/{rate}", flush=True)
            break

    for rate in [4000, 6000, 12000]:
        res = run_step(
            scenario=f"poller_P5s_{rate}eps",
            engine_kind="poller",
            qid=f"brk_pol_{rate}",
            rate=rate,
            minutes=5.0,
            notes=f"Breaking test simple_poller (P=5s) at {rate} ev/s",
        )
        results.append(res)
        p95 = res["window"]["p95_s"]
        slope = res["slope_post_2m_s_per_min"]
        ach = res["rate_achieved_eps"]
        if p95 > 30.0 or (p95 > 15.0 and slope > 1.0) or ach < 0.70 * rate:
            print(f"!!! Poller stopped at {rate}: p95={p95}s post2m_slope={slope}s/m ach={ach}/{rate}", flush=True)
            break

    for rate in [700, 1500]:
        results.append(run_step(
            scenario=f"spark_submitted_15m_{rate}eps",
            engine_kind="spark",
            qid=f"brk_spk_15m_{rate}",
            rate=rate,
            minutes=15.0,
            notes=f"15-min Spark steady-state slope check at {rate} ev/s (post-2m warmup)",
        ))

    (ROOT / "evidence" / "phase3_break_summary.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    print("\nBREAK & 15-MIN SLOPE TESTS COMPLETE -> evidence/phase3_break_summary.json", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
