"""Clean raw TLC Parquet files and write a date-partitioned curated dataset."""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from pyspark.sql import DataFrame, functions as F

from .clean import clean_trips, select_columns
from .session import build_spark


def find_inputs(raw_dir: str | Path, zones_path: str | Path) -> tuple[list[Path], Path]:
    """Return sorted raw trip files and the zone CSV; fail early with a clear message."""
    files = sorted(Path(raw_dir).glob("yellow_tripdata_2024-*.parquet"))
    if not files:
        raise FileNotFoundError(
            f"no yellow_tripdata_2024-*.parquet files in {raw_dir}; run download_data.py first"
        )
    zones = Path(zones_path)
    if not zones.is_file():
        raise FileNotFoundError(f"zone lookup not found: {zones}; run download_data.py first")
    return files, zones


def run_prepare(raw: DataFrame, zones: DataFrame, curated_path: str | Path) -> dict:
    """Clean, write partitioned Parquet, read it back, and return measured stats."""
    raw = select_columns(raw).cache()
    raw_count = raw.count()
    t0 = time.perf_counter()
    curated = clean_trips(raw, zones)
    target = str(curated_path)
    curated.write.mode("overwrite").partitionBy("pickup_date").parquet(target)
    elapsed = time.perf_counter() - t0
    raw.unpersist()

    check = raw.sparkSession.read.parquet(target)
    clean_count = check.count()
    partitions = check.select("pickup_date").distinct().count()
    days = (
        check.groupBy("pickup_month")
        .agg(F.count("*").alias("trips"), F.round(F.sum("total_amount"), 2).alias("revenue"))
        .orderBy("pickup_month")
        .collect()
    )
    return {
        "raw_rows": raw_count,
        "clean_rows": clean_count,
        "dropped_rows": raw_count - clean_count,
        "retained_pct": round(clean_count / raw_count * 100, 2) if raw_count else 0.0,
        "pickup_date_partitions": partitions,
        "clean_seconds": round(elapsed, 2),
        "monthly": [row.asDict() for row in days],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", default="data/raw")
    parser.add_argument("--curated-dir", default="data/curated/trips_by_date")
    parser.add_argument("--zones", default="data/raw/taxi_zone_lookup.csv")
    parser.add_argument("--stats", default="results/prepare_stats.json")
    args = parser.parse_args()
    try:
        files, zones_path = find_inputs(args.raw_dir, args.zones)
    except FileNotFoundError as exc:
        parser.error(str(exc))

    spark = build_spark("yellow-taxi-prepare")
    try:
        spark.conf.set("spark.sql.parquet.enableVectorizedReader", "true")
        raw = spark.read.parquet(*[str(p) for p in files])
        zones = spark.read.option("header", True).csv(str(zones_path))
        stats = run_prepare(raw, zones, args.curated_dir)
    finally:
        spark.stop()
    Path(args.stats).parent.mkdir(parents=True, exist_ok=True)
    Path(args.stats).write_text(json.dumps(stats, indent=2) + "\n")
    print(json.dumps(stats, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
