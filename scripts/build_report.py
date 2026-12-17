"""Build results/report.html."""
import html, json
from pathlib import Path

import pandas as pd

R = Path("results")
CSS = (
    "body{font:12px/1.45 system-ui,Arial,sans-serif;background:#0b1220;color:#dbe7f5;margin:0;padding:16px}"
    "h1{font-size:19px;margin:0 0 3px}h2{font-size:13px;margin:13px 0 2px;color:#7dd3fc}p{margin:0 0 5px;color:#9fb3c8;font-size:11px}"
    "table{border-collapse:collapse;font-size:10px;margin:3px 0}td,th{border-bottom:1px solid #1e3a56;padding:2px 5px;text-align:left}"
    "th{color:#7dd3fc}.chart{background:#0d2137;border:1px solid #1e3a56;border-radius:6px;padding:4px 8px;margin:4px 0}"
    ".r{display:flex;align-items:center;gap:5px;height:14px;font-size:9.5px}"
    ".l{width:118px;color:#9fb3c8;overflow:hidden;white-space:nowrap}"
    ".b{display:inline-block;height:7px;border-radius:3px;background:linear-gradient(90deg,#38bdf8,#2dd4bf)}"
    "svg{background:#0d2137;border:1px solid #1e3a56;border-radius:6px;margin:3px 0;display:block}"
)


def line_svg(values, labels, color="#38bdf8"):
    lo, hi = min(values), max(values)
    span = (hi - lo) or 1
    pts = " ".join(f"{i * 220 / (len(values) - 1):.1f},{48 - (v - lo) / span * 40:.1f}" for i, v in enumerate(values))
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


def main() -> None:
    q = {p.stem: pd.read_csv(p) for p in sorted(R.glob("q*.csv"))}
    q1, q2, q3, q4, q5, q6 = (q[k] for k in sorted(q))
    st = json.loads((R / "prepare_stats.json").read_text())
    total = int(q1["trips"].sum())
    pay = "; ".join(f"{r.payment_label}: {r.trips:,}, tip {r.avg_tip_pct:.2f}%" for r in q4.itertuples())
    hours = [f"{int(h):02d}" for h in q2["pickup_hour"]]
    sections = [
        ("1. Monthly volume and revenue",
         f"{st['clean_rows']:,} clean trips / {st['raw_rows']:,} raw rows ({st['retained_pct']}% kept). "
         f"March leads: {int(q1.loc[2, 'trips']):,} trips, ${q1.loc[2, 'revenue'] / 1e6:.1f}M total amount.",
         bars(list(q1["pickup_month"]), list(q1["revenue"] / 1e6), "${:.1f}M")
         + bars(list(q1["pickup_month"]), list(q1["trips"] / 1000), "{:.0f}k trips")),
        ("2. Demand by pickup hour",
         f"Peak 18:00 = {int(q2['trips'].max()):,} trips; quietest 04:00 = {int(q2['trips'].min()):,} (thousands).",
         line_svg(list(q2["trips"] / 1000), hours)),
        ("3. Top 5 pickup zones by revenue",
         "JFK leads revenue ($31.0M); Midtown Center leads trips (420,942).",
         bars(list(q3["pickup_zone"][:5]), list(q3["revenue"][:5] / 1e6), "${:.1f}M")),
        ("4. Tips by payment type",
         f"Card = 84.06% of clean trips, 95.16% tipped; cash tips are not recorded by TLC. {pay}.", ""),
        ("5. Airport vs city pickups",
         f"Airport pickups (Newark, JFK, LaGuardia) = {q5.loc[1, 'trips'] / total * 100:.2f}% of clean trips.",
         "<table><tr><th>airport</th><th>trips</th><th>mi</th><th>min</th><th>total</th><th>speed</th></tr>"
         + "".join(f"<tr><td>{'Yes' if r.is_airport else 'No'}</td><td>{r.trips:,}</td><td>{r.avg_distance_mi}</td><td>{r.avg_duration_min}</td>"
                   f"<td>${r.avg_total}</td><td>{r.avg_speed_mph} mph</td></tr>" for r in q5.itertuples()) + "</table>"),
        ("6. Traffic speed by pickup hour",
         f"Fastest 05:00 = {q6['avg_speed_mph'].max():.2f} mph; slowest 17:00 = {q6['avg_speed_mph'].min():.2f} mph.",
         line_svg(list(q6["avg_speed_mph"]), hours, "#fbbf24")),
    ]
    body = "".join(f"<h2>{html.escape(t)}</h2><p>{html.escape(n)}</p>{b}" for t, n, b in sections)
    out = (
        f'<!doctype html><meta charset="utf-8"><title>NYC Yellow Taxi - Q1 2024</title><style>{CSS}</style>'
        f"<h1>NYC Yellow Taxi - January-March 2024</h1><p>PySpark local[2] - {total:,} clean trips - "
        f"{st['pickup_date_partitions']} pickup_date partitions - {st['clean_seconds']} s clean/write</p>" + body + "</html>\n"
    )
    (R / "report.html").write_text(out.replace("><", ">\n<"), encoding="utf-8")
    print("wrote report.html")


if __name__ == "__main__":
    main()
