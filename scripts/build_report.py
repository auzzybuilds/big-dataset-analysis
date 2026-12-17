"""Build results/report.html from the measured CSV results."""

from __future__ import annotations

import argparse
import html
import json
from pathlib import Path

import pandas as pd

DEFAULT_RESULTS = Path("results")
MONTH_NAMES = [
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
]
STYLE = (
    "body{font:12px/1.45 system-ui,Arial,sans-serif;background:#0b1220;color:#dbe7f5;margin:0;padding:16px}"
    "h1{font-size:19px;margin:0 0 3px}h2{font-size:13px;margin:13px 0 2px;color:#7dd3fc}p{margin:0 0 5px;color:#9fb3c8;font-size:11px}"
    "table{border-collapse:collapse;font-size:10px;margin:3px 0}td,th{border-bottom:1px solid #1e3a56;padding:2px 5px;text-align:left}"
    "th{color:#7dd3fc}.chart{background:#0d2137;border:1px solid #1e3a56;border-radius:6px;padding:4px 8px;margin:4px 0}"
    ".r{display:flex;align-items:center;gap:5px;height:14px;font-size:9.5px}"
    ".l{width:118px;color:#9fb3c8;overflow:hidden;white-space:nowrap}"
    ".b{display:inline-block;height:7px;border-radius:3px;background:linear-gradient(90deg,#38bdf8,#2dd4bf)}"
    "svg{background:#0d2137;border:1px solid #1e3a56;border-radius:6px;margin:3px 0;display:block}"
)


def month_range_label(months) -> str:
    parsed = sorted({str(month) for month in months})
    if not parsed:
        return "Unknown period"
    first, last = parsed[0], parsed[-1]
    y1, m1 = int(first[:4]), int(first[5:7])
    y2, m2 = int(last[:4]), int(last[5:7])
    if y1 == y2:
        if m1 == m2:
            return f"{MONTH_NAMES[m1 - 1]} {y1}"
        return f"{MONTH_NAMES[m1 - 1]}-{MONTH_NAMES[m2 - 1]} {y1}"
    return f"{MONTH_NAMES[m1 - 1]} {y1} - {MONTH_NAMES[m2 - 1]} {y2}"


def line_svg(values, labels, color="#38bdf8"):
    if len(values) < 2:
        return ""
    lo, hi = min(values), max(values)
    span = (hi - lo) or 1
    step = 220 / (len(values) - 1)
    pts = " ".join(f"{i * step:.1f},{48 - (v - lo) / span * 40:.1f}" for i, v in enumerate(values))
    return (
        f'<svg viewBox="0 0 220 56" width="220" height="56">'
        f'<polyline fill="none" stroke="{color}" stroke-width="2" points="{pts}"/>'
        f'<text x="0" y="54" font-size="7" fill="#6b84a1">{labels[0]}:00</text>'
        f'<text x="220" y="54" text-anchor="end" font-size="7" fill="#6b84a1">{labels[-1]}:00</text></svg>'
    )


def bars(labels, values, fmt):
    top = max(values) or 1
    rows = "".join(
        f'<div class="r"><span class="l">{html.escape(str(l))}</span>'
        f'<span class="b" style="width:{max(2, v / top * 160):.0f}px"></span><span>{fmt.format(v)}</span></div>'
        for l, v in zip(labels, values)
    )
    return f'<div class="chart">{rows}</div>'


def load_results(results_dir: Path) -> tuple[dict[str, pd.DataFrame], dict]:
    names = ["q1_monthly", "q2_hourly", "q3_top_zones", "q4_tips_by_payment", "q5_airport_vs_city", "q6_speed_by_hour"]
    missing = [n for n in names if not (results_dir / f"{n}.csv").exists()]
    if missing:
        raise FileNotFoundError(f"missing result CSVs in {results_dir}: {missing}")
    stats_path = results_dir / "prepare_stats.json"
    if not stats_path.exists():
        raise FileNotFoundError(f"missing {stats_path}")
    tables = {n: pd.read_csv(results_dir / f"{n}.csv") for n in names}
    stats = json.loads(stats_path.read_text())
    return tables, stats


def build_report(results_dir: Path = DEFAULT_RESULTS, out_path: Path | None = None) -> str:
    tables, st = load_results(results_dir)
    q1 = tables["q1_monthly"].copy()
    q2 = tables["q2_hourly"]
    q3 = tables["q3_top_zones"].copy()
    q4 = tables["q4_tips_by_payment"]
    q5 = tables["q5_airport_vs_city"]
    q6 = tables["q6_speed_by_hour"]

    total = int(q1["trips"].sum())
    total_revenue = float(q1["revenue"].sum())
    total_tips = q1["tips"].sum()
    avg_total = total_revenue / total if total else 0.0
    months = list(q1["pickup_month"])
    period = month_range_label(months)
    month_leader = q1.loc[q1["trips"].idxmax()]
    months_sorted = q1.sort_values("pickup_month")
    growth = (
        (months_sorted["trips"].iloc[-1] / months_sorted["trips"].iloc[0] - 1) * 100
        if len(months_sorted) > 1 and months_sorted["trips"].iloc[0]
        else 0.0
    )

    hours = [f"{int(h):02d}" for h in q2["pickup_hour"]]
    peak = q2.loc[q2["trips"].idxmax()]
    quiet = q2.loc[q2["trips"].idxmin()]
    priciest = q2.loc[q2["avg_total"].idxmax()]

    top_trips = q3.loc[q3["trips"].idxmax()]
    top_revenue = q3.loc[q3["revenue"].idxmax()]

    pay = "; ".join(
        f"{r.payment_label}: {int(r.trips):,} trips, {r.tipped_pct:.2f}% tipped, avg tip {r.avg_tip_pct:.2f}%"
        for r in q4.itertuples()
    )
    card_rows = q4[q4["payment_label"] == "Credit card"]
    card_note = ""
    if not card_rows.empty:
        card = card_rows.iloc[0]
        card_note = (
            f" Credit card = {card.trips / total * 100:.2f}% of clean trips; "
            f"{card.tipped_pct:.2f}% of card trips recorded a tip."
        )

    airport = q5[q5["is_airport"].astype(bool)]
    city = q5[~q5["is_airport"].astype(bool)]
    airport_trips = int(airport["trips"].iloc[0]) if not airport.empty else 0
    airport_share = airport_trips / total * 100 if total else 0.0
    airport_avg = airport.iloc[0]["avg_total"] if not airport.empty else 0.0

    fastest = q6.loc[q6["avg_speed_mph"].idxmax()]
    slowest = q6.loc[q6["avg_speed_mph"].idxmin()]

    sections = [
        (
            "1. Monthly volume and revenue",
            f"{st['clean_rows']:,} clean trips from {st['raw_rows']:,} raw rows ({st['retained_pct']}% kept); "
            f"${total_revenue / 1e6:.1f}M total amount and ${total_tips / 1e6:.1f}M recorded tips. "
            f"{month_leader['pickup_month']} leads: {int(month_leader['trips']):,} trips, "
            f"${month_leader['revenue'] / 1e6:.1f}M (last month vs first: {growth:+.1f}% trips).",
            bars(list(months), list(q1["revenue"] / 1e6), "${:.1f}M")
            + bars(list(months), list(q1["trips"] / 1000), "{:.0f}k trips"),
        ),
        (
            "2. Demand by pickup hour",
            f"Peak {int(peak.pickup_hour):02d}:00 = {int(peak.trips):,} trips; quietest "
            f"{int(quiet.pickup_hour):02d}:00 = {int(quiet.trips):,}; highest average total "
            f"{int(priciest.pickup_hour):02d}:00 = ${priciest.avg_total:.2f} (thousands in chart).",
            line_svg(list(q2["trips"] / 1000), hours),
        ),
        (
            "3. Top 5 pickup zones by trips",
            f"{top_trips['pickup_zone']} leads trips ({int(top_trips['trips']):,}); "
            f"{top_revenue['pickup_zone']} leads revenue (${top_revenue['revenue'] / 1e6:.1f}M from "
            f"{int(top_revenue['trips']):,} trips, {top_revenue['revenue'] / total_revenue * 100:.2f}% of revenue).",
            bars(list(q3["pickup_zone"][:5]), list(q3["trips"][:5] / 1000), "{:.0f}k"),
        ),
        ("4. Tips by payment type", f"{pay}." + card_note + " TLC does not record cash tips.", ""),
        (
            "5. Airport vs city pickups",
            f"Airport pickups (Newark, JFK, LaGuardia) = {airport_share:.2f}% of clean trips; "
            f"airport average total ${airport_avg:.2f} vs city "
            f"${city.iloc[0]['avg_total'] if not city.empty else 0:.2f}.",
            "<table><tr><th>airport</th><th>trips</th><th>mi</th><th>min</th><th>total</th><th>speed</th></tr>"
            + "".join(
                f"<tr><td>{'Yes' if r.is_airport else 'No'}</td><td>{int(r.trips):,}</td><td>{r.avg_distance_mi}</td>"
                f"<td>{r.avg_duration_min}</td><td>${r.avg_total}</td><td>{r.avg_speed_mph} mph</td></tr>"
                for r in q5.itertuples()
            )
            + "</table>",
        ),
        (
            "6. Traffic speed by pickup hour",
            f"Fastest {int(fastest.pickup_hour):02d}:00 = {fastest.avg_speed_mph:.2f} mph; "
            f"slowest {int(slowest.pickup_hour):02d}:00 = {slowest.avg_speed_mph:.2f} mph.",
            line_svg(list(q6["avg_speed_mph"]), hours, "#fbbf24"),
        ),
    ]
    body = "".join(f"<h2>{html.escape(t)}</h2><p>{html.escape(n)}</p>{b}" for t, n, b in sections)
    out = (
        f'<!doctype html><meta charset="utf-8"><title>NYC Yellow Taxi - {html.escape(period)}</title><style>{STYLE}</style>'
        f"<h1>NYC Yellow Taxi - {html.escape(period)}</h1><p>PySpark local[2] - {total:,} clean trips - "
        f"{st['pickup_date_partitions']} pickup_date partitions - {st['clean_seconds']} s clean/write - "
        f"avg total ${avg_total:.2f}</p>" + body + "</html>\n"
    )
    rendered = out.replace("><", ">\n<")
    if out_path is not None:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(rendered, encoding="utf-8")
    return rendered


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results-dir", default=str(DEFAULT_RESULTS))
    parser.add_argument("--out", default=None, help="default: <results-dir>/report.html")
    args = parser.parse_args()
    results_dir = Path(args.results_dir)
    out = Path(args.out) if args.out else results_dir / "report.html"
    build_report(results_dir, out)
    print(f"wrote {out} ({len(out.read_text(encoding='utf-8').encode()):,} bytes)")


if __name__ == "__main__":
    main()
