"""Run the six analytical queries and export CSV plus a JSON summary."""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from .queries import QUERIES
from .session import build_spark


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--curated-dir", default="data/curated/trips_by_date")
    parser.add_argument("--out-dir", default="results")
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    spark = build_spark("yellow-taxi-analysis")
    trips = spark.read.parquet(args.curated_dir).cache()
    total_trips = trips.count()
    started = time.perf_counter()
    summary: dict[str, object] = {"curated_trips": total_trips, "queries": {}}

    for name, title, fn in QUERIES:
        q_started = time.perf_counter()
        pandas_df = fn(trips).toPandas()
        csv_path = out_dir / f"{name}.csv"
        pandas_df.to_csv(csv_path, index=False)
        records = json.loads(pandas_df.to_json(orient="records"))
        summary["queries"][name] = {
            "title": title,
            "rows": records,
            "seconds": round(time.perf_counter() - q_started, 2),
        }
        print(f"{name}: {len(records)} rows, {summary['queries'][name]['seconds']} s")
        print(pandas_df.to_string(index=False, max_rows=12))

    summary["total_query_seconds"] = round(time.perf_counter() - started, 2)
    (out_dir / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"total query time: {summary['total_query_seconds']} s")
    trips.unpersist()
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
