"""Render docs/report-preview.svg from the measured result CSVs."""

from __future__ import annotations

import argparse
import html
import json
from pathlib import Path

import pandas as pd

W, H = 960, 620
BG, PANEL, GRID = "#0b1220", "#0d2137", "#1e3a56"
TEXT, MUTED, BLUE, TEAL, AMBER = "#dbe7f5", "#9fb3c8", "#38bdf8", "#2dd4bf", "#fbbf24"
MONTH_ABBR = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def month_range_label(months) -> str:
    parsed = sorted({str(month) for month in months})
    if not parsed:
        return "Unknown period"
    first, last = parsed[0], parsed[-1]
    y1, m1 = int(first[:4]), int(first[5:7])
    y2, m2 = int(last[:4]), int(last[5:7])
    if y1 == y2:
        if m1 == m2:
            return f"{MONTH_ABBR[m1 - 1]} {y1}"
        return f"{MONTH_ABBR[m1 - 1]}-{MONTH_ABBR[m2 - 1]} {y1}"
    return f"{MONTH_ABBR[m1 - 1]} {y1} - {MONTH_ABBR[m2 - 1]} {y2}"


def panel(x, y, w, h, title):
    return (
        f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="7" fill="{PANEL}" stroke="{GRID}"/>'
        f'<text x="{x + 12}" y="{y + 20}" fill="#7dd3fc" font-size="12">{html.escape(title)}</text>'
    )


def line_panel(x, y, w, h, title, xs, ys, color, xlabel="00", peak=None):
    parts = [panel(x, y, w, h, title)]
    lo, hi = min(ys), max(ys)
    span = (hi - lo) or 1
    px0, py0, pw, ph = x + 38, y + 34, w - 58, h - 66
    for frac in (0.0, 0.5, 1.0):
        gy = py0 + ph * frac
        val = hi - (hi - lo) * frac
        parts.append(f'<line x1="{px0}" y1="{gy:.1f}" x2="{px0 + pw}" y2="{gy:.1f}" stroke="{GRID}" stroke-width="0.7"/>')
        parts.append(f'<text x="{px0 - 6}" y="{gy + 3:.1f}" fill="{MUTED}" font-size="8" text-anchor="end">{val:.0f}</text>')
    step = pw / (len(xs) - 1)
    pts = " ".join(f"{px0 + i * step:.1f},{py0 + ph - (v - lo) / span * ph:.1f}" for i, v in enumerate(ys))
    parts.append(f'<polyline fill="none" stroke="{color}" stroke-width="2" points="{pts}"/>')
    for i in (0, len(xs) - 1):
        lx = px0 + i * step
        parts.append(f'<text x="{lx:.1f}" y="{py0 + ph + 16}" fill="{MUTED}" font-size="8" text-anchor="middle">{xs[i]}:00</text>')
    for i in (6, 12, 18):
        if i < len(xs):
            lx = px0 + i * step
            parts.append(f'<text x="{lx:.1f}" y="{py0 + ph + 16}" fill="{MUTED}" font-size="8" text-anchor="middle">{xs[i]}:00</text>')
    if peak is not None:
        idx, label = peak
        vx, vy = px0 + idx * step, py0 + ph - (ys[idx] - lo) / span * ph
        parts.append(f'<circle cx="{vx:.1f}" cy="{vy:.1f}" r="3" fill="{color}"/>')
        parts.append(f'<text x="{vx:.1f}" y="{vy - 8:.1f}" fill="{TEXT}" font-size="8" text-anchor="middle">{html.escape(label)}</text>')
    return "".join(parts)


def bar_panel(x, y, w, h, title, labels, values, fmt):
    parts = [panel(x, y, w, h, title)]
    top = max(values) or 1
    max_bar = w - 190
    for i, (label, value) in enumerate(zip(labels, values)):
        ly = y + 36 + i * ((h - 42) / max(len(values), 1))
        bw = max(4, value / top * max_bar)
        parts.append(f'<text x="{x + 118}" y="{ly + 9:.0f}" fill="{MUTED}" font-size="9" text-anchor="end">{html.escape(str(label))}</text>')
        parts.append(f'<rect x="{x + 126}" y="{ly:.0f}" width="{bw:.1f}" height="10" rx="2" fill="{BLUE}"/>')
        parts.append(f'<text x="{x + 126 + bw + 6:.1f}" y="{ly + 9:.0f}" fill="{TEXT}" font-size="8">{fmt.format(value)}</text>')
    return "".join(parts)


def build_preview(results_dir: Path, out_path: Path) -> None:
    q1 = pd.read_csv(results_dir / "q1_monthly.csv")
    q2 = pd.read_csv(results_dir / "q2_hourly.csv")
    q4 = pd.read_csv(results_dir / "q4_tips_by_payment.csv")
    q6 = pd.read_csv(results_dir / "q6_speed_by_hour.csv")
    stats = json.loads((results_dir / "prepare_stats.json").read_text())
    total = int(q1["trips"].sum())
    revenue = float(q1["revenue"].sum())
    period = month_range_label(q1["pickup_month"])

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{W}" height="{H}" viewBox="0 0 {W} {H}" font-family="Segoe UI,Arial,sans-serif">',
        f'<rect width="{W}" height="{H}" rx="10" fill="{BG}"/>',
        f'<text x="24" y="32" fill="#edf5ff" font-size="18" font-weight="700">NYC Yellow Taxi - {html.escape(period)} - {total:,} clean trips</text>',
        f'<text x="24" y="51" fill="{MUTED}" font-size="10">PySpark local[2] - {stats["raw_rows"]:,} raw rows -> {stats["clean_rows"]:,} clean '
        f'({stats["retained_pct"]}%) - {stats["pickup_date_partitions"]} pickup_date partitions - ${revenue / 1e6:.1f}M total amount</text>',
    ]
    parts.append(bar_panel(24, 72, 444, 250, "Monthly trips (thousands)", list(q1["pickup_month"]), list(q1["trips"] / 1000), "{:.0f}k"))
    hours = [f"{int(h):02d}" for h in q2["pickup_hour"]]
    peak_idx = int(q2["trips"].idxmax())
    parts.append(line_panel(
        492, 72, 444, 250, "Trips by pickup hour (thousands)", hours, list(q2["trips"] / 1000), TEAL,
        peak=(peak_idx, f"{hours[peak_idx]}:00 = {int(q2.loc[peak_idx, 'trips']):,}"),
    ))
    speed_idx = int(q6["avg_speed_mph"].idxmin())
    parts.append(line_panel(
        24, 340, 444, 250, "Average speed by pickup hour (mph)", hours, list(q6["avg_speed_mph"]), AMBER,
        peak=(speed_idx, f"slowest {hours[speed_idx]}:00 = {q6.loc[speed_idx, 'avg_speed_mph']:.2f} mph"),
    ))
    top_pay = q4[q4["trips"] > 10000].copy()
    pay_labels = [
        f"{r.payment_label} ({r.trips / total * 100:.1f}%)" for r in top_pay.itertuples()
    ]
    parts.append(bar_panel(492, 340, 444, 250, "Average recorded tip % by payment type", pay_labels, list(top_pay["avg_tip_pct"]), "{:.2f}%"))
    parts.append("</svg>")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text("\n".join(parts) + "\n", encoding="utf-8")
    print(f"wrote {out_path} ({out_path.stat().st_size:,} bytes)")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", default="results")
    parser.add_argument("--out", default="docs/report-preview.svg")
    args = parser.parse_args()
    build_preview(Path(args.results_dir), Path(args.out))


if __name__ == "__main__":
    main()
