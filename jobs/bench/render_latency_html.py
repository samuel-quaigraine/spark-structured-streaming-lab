#!/usr/bin/env python3
"""Render reports/latency_report.html from Phase 3 JSON/CSV measurement artefacts."""
from __future__ import annotations

import csv
import html
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent


def _svg_polyline(series: list[dict], width: int = 980, height: int = 240) -> str:
    if not series:
        return "<p>No time-series points recorded.</p>"
    max_x = max(float(p["elapsed_min"]) for p in series) or 1.0
    max_y = max(35.0, max(float(p["freshness_s"]) for p in series) * 1.1)
    pad_l, pad_r, pad_t, pad_b = 52, 24, 20, 34
    pw, ph = width - pad_l - pad_r, height - pad_t - pad_b

    def xy(x: float, y: float) -> tuple[float, float]:
        px = pad_l + (x / max_x) * pw
        py = pad_t + ph - (y / max_y) * ph
        return round(px, 1), round(py, 1)

    pts = " ".join(f"{xy(float(p['elapsed_min']), float(p['freshness_s']))[0]},{xy(float(p['elapsed_min']), float(p['freshness_s']))[1]}" for p in series)
    _, sla_y = xy(0, 30.0)
    return (
        f"<svg viewBox='0 0 {width} {height}' style='width:100%;height:auto;background:#1a1230;border-radius:10px;padding:8px'>"
        f"<line x1='{pad_l}' y1='{sla_y}' x2='{width-pad_r}' y2='{sla_y}' stroke='#ff8a73' stroke-width='1.5' stroke-dasharray='6 5'/>"
        f"<text x='{pad_l+6}' y='{sla_y-6}' fill='#ff8a73' font-size='12' font-family='monospace'>30.0 s SLA ceiling</text>"
        f"<line x1='{pad_l}' y1='{pad_t+ph}' x2='{width-pad_r}' y2='{pad_t+ph}' stroke='rgba(236,231,248,.25)'/>"
        f"<polyline fill='none' stroke='#8a63f2' stroke-width='2' points='{pts}'/>"
        f"<text x='{pad_l}' y='{height-8}' fill='rgba(236,231,248,.7)' font-size='12' font-family='monospace'>0 min</text>"
        f"<text x='{width-pad_r-60}' y='{height-8}' fill='rgba(236,231,248,.7)' font-size='12' font-family='monospace'>{max_x:.1f} min</text>"
        f"<text x='8' y='{pad_t+12}' fill='rgba(236,231,248,.7)' font-size='12' font-family='monospace'>{max_y:.0f}s</text>"
        f"<text x='14' y='{pad_t+ph}' fill='rgba(236,231,248,.7)' font-size='12' font-family='monospace'>0s</text>"
        f"</svg>"
    )


def _read_csv_rows(path: Path) -> list[dict]:
    if not path.exists():
        return []
    with path.open("r", encoding="utf-8", newline="") as fh:
        return list(csv.DictReader(fh))


def main() -> int:
    load_rows = (
        _read_csv_rows(ROOT / "evidence" / "measurements.csv")
        + _read_csv_rows(ROOT / "evidence" / "submitted_measurements.csv")
        + _read_csv_rows(ROOT / "evidence" / "soak_measurements.csv")
        + _read_csv_rows(ROOT / "evidence" / "break_measurements.csv")
    )
    ab_rows = _read_csv_rows(ROOT / "evidence" / "ab_measurements.csv")
    norm_path = ROOT / "evidence" / "load_p3_norm20m.json"
    norm_series = json.loads(norm_path.read_text(encoding="utf-8"))["window"]["series"] if norm_path.exists() else []

    def render_table(rows: list[dict]) -> str:
        out = []
        for r in rows:
            p95 = float(r.get("freshness_p95_s", 0) or 0)
            cls = "color:#5fe3a1" if p95 <= 30.0 else "color:#ff8a73;font-weight:700"
            out.append(
                f"<tr><td>{html.escape(r['scenario'])}</td>"
                f"<td class='m'>{html.escape(r['engine'])}</td>"
                f"<td class='num'>{float(r['rate_asked_eps']):,.1f}</td>"
                f"<td class='num'>{float(r['rate_achieved_eps']):,.1f}</td>"
                f"<td class='num'>{float(r['rate_processed_eps']):,.1f}</td>"
                f"<td class='num'>{float(r['freshness_p50_s']):.2f}s</td>"
                f"<td class='num' style='{cls}'>{p95:.2f}s</td>"
                f"<td class='num'>{float(r['freshness_max_s']):.2f}s</td>"
                f"<td class='num'>{float(r['freshness_slope_s_per_min']):+.3f}</td>"
                f"<td class='num'>{float(r['fit_a_s']):.3f}s</td>"
                f"<td class='num'>{float(r['fit_b_ms_per_row']):.3f}</td></tr>"
            )
        return "\n".join(out)

    page = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8"><title>Kloud Kart Latency & Load Test Report</title>
<style>
body{{background:#0f0a1e;color:#ece7f8;font-family:system-ui,sans-serif;padding:40px 28px 80px;max-width:1280px;margin:auto;line-height:1.5}}
h1{{font-size:34px}} h2{{color:#c9b8ff;margin-top:36px;margin-bottom:10px;font-size:22px}}
.meta{{font-family:monospace;color:#c9b8ff;font-size:14px}}
table{{width:100%;border-collapse:collapse;background:#1a1230;border-radius:10px;overflow:hidden;font-size:14px;margin-top:10px}}
th,td{{padding:9px 12px;border-bottom:1px solid rgba(236,231,248,.14);text-align:left}}
th{{color:rgba(236,231,248,.7);text-transform:uppercase;font-size:12px}}
.num,.m{{font-family:ui-monospace,Consolas,monospace}} .num{{text-align:right}}
</style></head><body>
<div class="meta">Hardware: Spark 4.1.3 container pinned to 2 CPU / 4 GiB (driver 2 GiB) + PostgreSQL 16.16 • Concurrent load: Lab 05A stopped • Clock skew: +0.12 s (&lt; 0.15 s)</div>
<h1>Kloud Kart Freshness, Tuning &amp; Stepped Load Report</h1>
<h2>1. 20-Minute Normal Run Freshness Drift (Windows Bind Mount, 0 → 400 Files)</h2>
{_svg_polyline(norm_series)}
<h2>2. Baseline, Flash-Sale, Stepped Load Curve &amp; Simpler Poller Comparison</h2>
<table><thead><tr><th>Scenario</th><th>Engine</th><th class="num">Asked (ev/s)</th><th class="num">Achieved</th><th class="num">Processed</th><th class="num">p50</th><th class="num">p95</th><th class="num">Max</th><th class="num">Slope (s/m)</th><th class="num">a (s)</th><th class="num">b (ms/row)</th></tr></thead>
<tbody>{render_table(load_rows)}</tbody></table>
<h2>3. Controlled A/B Tuning Experiments (Spark Restarted Before Each Run, Alternated Pairs)</h2>
<table><thead><tr><th>Scenario</th><th>Engine</th><th class="num">Asked (ev/s)</th><th class="num">Achieved</th><th class="num">Processed</th><th class="num">p50</th><th class="num">p95</th><th class="num">Max</th><th class="num">Slope (s/m)</th><th class="num">a (s)</th><th class="num">b (ms/row)</th></tr></thead>
<tbody>{render_table(ab_rows)}</tbody></table>
</body></html>"""
    out = ROOT / "reports" / "latency_report.html"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(page, encoding="utf-8")
    print(f"wrote {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
