#!/usr/bin/env python3
"""Step 1 (4k->6k->12k breaking/ceiling test) & Step 2 (15-min Spark holds at 700 & 1,500 ev/s)."""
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


def _find_repo_root(start: Path) -> Path:
    """Walk upward from start until docker-compose.yml is found."""
    for candidate in (start, *start.parents):
        if (candidate / "docker-compose.yml").is_file():
            return candidate
    raise RuntimeError(f"Could not locate repository root above {start}")


ROOT = _find_repo_root(Path(__file__).resolve())
if str(ROOT / "jobs") not in sys.path:
    sys.path.insert(0, str(ROOT / "jobs"))

from load_test import ols_fit  # noqa: E402

ACHIEVED_RE = re.compile(r"achieved\s+([\d,]+)\s+events/s")
WRITTEN_RE = re.compile(r"(\d+)\s+file\(s\),\s+(\d+)\s+row\(s\)\s+written")
# Lab 05A Compose project prefixes on this shared Docker host (must stay stopped during measurements).
LAB_05A_CONTAINER_PREFIXES = ("distributed-batch-processing", "kk-")


def sh(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, cwd=ROOT, text=True, capture_output=True, check=check)


def assert_05a_stopped() -> None:
    ps = sh(["docker", "ps", "--format", "{{.Names}}"]).stdout.splitlines()
    bad = [n for n in ps if any(n.startswith(pfx) for pfx in LAB_05A_CONTAINER_PREFIXES)]
    if bad:
        raise RuntimeError(f"Lab 05A containers running during measurement: {bad}")


def clear_all_tables() -> None:
    sh([
        "docker", "compose", "exec", "-T", "db", "psql", "-U", "kloudkart", "-d", "kloudkart",
        "-c", "TRUNCATE events, scoreboard, quarantine, duplicate_events, processed_batches, ingest_log, pipeline_runs RESTART IDENTITY;"
    ])


def _wait_for_driver_ready(qid: str, timeout_s: int = 45) -> None:
    for _ in range(timeout_s):
        out = sh(
            ["docker", "compose", "exec", "-T", "spark", "sh", "-c", f"grep -c 'query_started' /tmp/{qid}_driver.log || true"],
            check=False,
        ).stdout.strip()
        if out and out != "0":
            return
        time.sleep(1)
    raise RuntimeError(f"Spark driver for {qid} did not emit query_started within {timeout_s} s")


def _wait_for_ingest_complete(qid: str, files_written: int, timeout_s: int = 90) -> None:
    for _ in range(timeout_s):
        cnt = sh([
            "docker", "compose", "exec", "-T", "db", "psql", "-U", "kloudkart", "-d", "kloudkart",
            "-tAc", f"SELECT COUNT(*) FROM ingest_log WHERE query_id='{qid}';",
        ]).stdout.strip()
        if cnt.isdigit() and int(cnt) >= files_written:
            return
        time.sleep(1)
    raise RuntimeError(f"Ingest stalled for {qid}: did not commit all {files_written} files within {timeout_s} s")


def _stop_and_confirm_driver_exit(timeout_s: int = 15) -> None:
    sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", "pkill -TERM -f '[s]tream_events.py|[s]imple_poller.py' || true"], check=False)
    for _ in range(timeout_s):
        alive = sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", "pgrep -af '[s]tream_events.py|[s]imple_poller.py' || true"], check=False).stdout.strip()
        if not alive:
            return
        time.sleep(1)
    sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", "pkill -9 -f '[s]tream_events.py|[s]imple_poller.py' || true"], check=False)
    still = sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", "pgrep -af '[s]tream_events.py|[s]imple_poller.py' || true"], check=False).stdout.strip()
    if still:
        raise RuntimeError(f"Driver process failed to exit: {still}")


def _post_warmup_slope(series: list[dict], min_elapsed_min: float = 2.0) -> float:
    pts = [(float(p["elapsed_min"]), float(p["freshness_s"])) for p in series if float(p["elapsed_min"]) >= min_elapsed_min]
    _, slope, _ = ols_fit([x for x, _ in pts], [y for _, y in pts])
    return round(slope, 4)


def run_step(
    scenario: str,
    engine_kind: str,
    qid: str,
    rate: int,
    minutes: float,
    notes: str,
    landing_base: str,
    container_out_dir: str,
    evidence_dir: Path,
) -> dict:
    print(f"\n=== [{dt.datetime.now(dt.timezone.utc).strftime('%H:%M:%SZ')}] {scenario} ({engine_kind}, rate={rate}, min={minutes}) ===", flush=True)
    assert_05a_stopped()
    sh(["docker", "compose", "restart", "spark"])
    clear_all_tables()

    host_ckpt = ROOT / "checkpoints" / qid
    host_prog = ROOT / "checkpoints" / f"{qid}_progress.jsonl"
    shutil.rmtree(host_ckpt, ignore_errors=True)
    host_prog.unlink(missing_ok=True)

    landing_dir = f"{landing_base.rstrip('/')}/{qid}_landing"
    archive_dir = f"{landing_base.rstrip('/')}/{qid}_archive"
    sh(["docker", "compose", "exec", "-T", "spark", "sh", "-c", f"rm -rf {landing_dir} {archive_dir} && mkdir -p {landing_dir} {archive_dir}"])

    if engine_kind == "spark":
        start_cmd = (
            f"spark-submit /opt/kloudkart/jobs/stream_events.py "
            f"--query-id {qid} --shuffle-partitions 4 "
            f"--landing-dir {landing_dir} --clean-source archive --archive-dir {archive_dir} "
            f"> /tmp/{qid}_driver.log 2>&1"
        )
        sh(["docker", "compose", "exec", "-d", "spark", "sh", "-c", start_cmd])
        _wait_for_driver_ready(qid)
        engine_label = "spark_4.1.3_p4_bulk_docker_linux_archive"
    else:
        start_cmd = (
            f"python3 /opt/kloudkart/jobs/simple_poller.py "
            f"--query-id {qid} --poll-seconds 5.0 --max-files 2000 "
            f"--landing-dir {landing_dir} "
            f"--progress-out {container_out_dir}/{qid}_progress.jsonl "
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

    _wait_for_ingest_complete(qid, files_written)

    json_name = f"load_{qid}.json"
    lt_res = sh([
        "docker", "compose", "exec", "-T", "spark", "python3", "/opt/kloudkart/jobs/load_test.py",
        "--scenario", scenario,
        "--engine", engine_label,
        "--query-id", qid,
        "--since-utc", since_utc,
        "--rate-asked", str(rate),
        "--rate-achieved", str(achieved_eps),
        "--progress-jsonl", f"{container_out_dir}/{qid}_progress.jsonl",
        "--notes", notes,
        "--csv-out", f"{container_out_dir}/break_measurements.csv",
        "--json-out", f"{container_out_dir}/{json_name}",
    ])
    _stop_and_confirm_driver_exit()
    sh(["docker", "compose", "exec", "-T", "spark", "rm", "-rf", landing_dir, archive_dir], check=False)
    shutil.rmtree(host_ckpt, ignore_errors=True)

    evidence_dir.mkdir(parents=True, exist_ok=True)
    shutil.copy2(ROOT / "checkpoints" / json_name, evidence_dir / json_name)
    shutil.copy2(ROOT / "checkpoints" / "break_measurements.csv", evidence_dir / "break_measurements.csv")
    data = json.loads((evidence_dir / json_name).read_text(encoding="utf-8"))
    series = data["window"].get("series", [])
    slope_post_2m = _post_warmup_slope(series, 2.0)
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


def run_rate_sweep(
    engine_kind: str,
    rates: list[int],
    minutes: float,
    scenario_fmt: str,
    qid_fmt: str,
    notes_fmt: str,
    stop_on_break: bool,
    landing_base: str,
    container_out_dir: str,
    evidence_dir: Path,
) -> list[dict]:
    """Run a sequence of stepped rate holds, optionally stopping on SLA/slope/generator limits."""
    sweep_results: list[dict] = []
    for rate in rates:
        res = run_step(
            scenario=scenario_fmt.format(rate=rate),
            engine_kind=engine_kind,
            qid=qid_fmt.format(rate=rate),
            rate=rate,
            minutes=minutes,
            notes=notes_fmt.format(rate=rate),
            landing_base=landing_base,
            container_out_dir=container_out_dir,
            evidence_dir=evidence_dir,
        )
        sweep_results.append(res)
        if stop_on_break:
            p95 = res["window"]["p95_s"]
            slope = res["slope_post_2m_s_per_min"]
            ach = res["rate_achieved_eps"]
            if p95 > 30.0 or (p95 > 15.0 and slope > 1.0) or ach < 0.70 * rate:
                print(f"!!! {engine_kind} stopped at {rate}: p95={p95}s post2m_slope={slope}s/m ach={ach}/{rate}", flush=True)
                break
    return sweep_results


def main() -> int:
    ap = argparse.ArgumentParser(description="Run 4k->12k breaking tests and 15-min Spark steady-state holds.")
    ap.add_argument("--landing-base", default="/tmp")
    ap.add_argument("--container-out-dir", default="/opt/kloudkart/checkpoints")
    ap.add_argument("--evidence-dir", type=Path, default=ROOT / "evidence")
    args = ap.parse_args()

    (ROOT / "checkpoints" / "break_measurements.csv").unlink(missing_ok=True)
    results: list[dict] = []
    results.extend(run_rate_sweep(
        "spark", [4000, 6000, 12000], 5.0,
        "spark_submitted_{rate}eps", "brk_spk_{rate}", "Breaking test Spark submitted config at {rate} ev/s",
        True, args.landing_base, args.container_out_dir, args.evidence_dir,
    ))
    results.extend(run_rate_sweep(
        "poller", [4000, 6000, 12000], 5.0,
        "poller_P5s_{rate}eps", "brk_pol_{rate}", "Breaking test simple_poller (P=5s) at {rate} ev/s",
        True, args.landing_base, args.container_out_dir, args.evidence_dir,
    ))
    results.extend(run_rate_sweep(
        "spark", [700, 1500], 15.0,
        "spark_submitted_15m_{rate}eps", "brk_spk_15m_{rate}", "15-min Spark steady-state slope check at {rate} ev/s (post-2m warmup)",
        False, args.landing_base, args.container_out_dir, args.evidence_dir,
    ))

    (args.evidence_dir / "phase3_break_summary.json").write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(f"\nBREAK & 15-MIN SLOPE TESTS COMPLETE -> {args.evidence_dir / 'phase3_break_summary.json'}", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
