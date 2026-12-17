"""Clean raw TLC Parquet files and write a date-partitioned curated dataset."""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from pyspark.sql import functions as F

from .clean import clean_trips, select_columns
from .session import build_spark


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", default="data/raw")
    parser.add_argument("--curated-dir", default="data/curated/trips_by_date")
    parser.add_argument("--zones", default="data/raw/taxi_zone_lookup.csv")
    parser.add_argument("--stats", default="results/prepare_stats.json")
    args = parser.parse_args()

    spark = build_spark("yellow-taxi-prepare")
    spark.conf.set("spark.sql.parquet.enableVectorizedReader", "true")
    raw_path = str(Path(args.raw_dir) / "yellow_tripdata_2024-*.parquet")
    raw = spark.read.parquet(raw_path)
    raw = select_columns(raw).cache()
    raw_count = raw.count()

    zones = spark.read.option("header", True).csv(args.zones)
    t0 = time.perf_counter()
    curated = clean_trips(raw, zones)
    curated_path = Path(args.curated_dir)
    curated.write.mode("overwrite").partitionBy("pickup_date").parquet(str(curated_path))
    elapsed = time.perf_counter() - t0
    raw.unpersist()

    check = spark.read.parquet(str(curated_path))
    clean_count = check.count()
    partitions = check.select("pickup_date").distinct().count()
    days = (
        check.groupBy("pickup_month")
        .agg(F.count("*").alias("trips"), F.round(F.sum("total_amount"), 2).alias("revenue"))
        .orderBy("pickup_month")
        .collect()
    )
    stats = {
        "raw_rows": raw_count,
        "clean_rows": clean_count,
        "dropped_rows": raw_count - clean_count,
        "retained_pct": round(clean_count / raw_count * 100, 2) if raw_count else 0.0,
        "pickup_date_partitions": partitions,
        "clean_seconds": round(elapsed, 2),
        "monthly": [row.asDict() for row in days],
    }
    Path(args.stats).parent.mkdir(parents=True, exist_ok=True)
    Path(args.stats).write_text(json.dumps(stats, indent=2) + "\n")
    print(json.dumps(stats, indent=2))
    spark.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
