"""Clean raw TLC Parquet files and write a date-partitioned curated dataset."""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from pyspark.sql import DataFrame, functions as F

from .clean import START_DATE, END_DATE, clean_trips, select_columns
from .months import month_bounds, parse_months
from .session import build_spark


def find_inputs(
    raw_dir: str | Path,
    zones_path: str | Path,
    months: list[str] | None = None,
) -> tuple[list[Path], Path]:
    """Return raw trip files and the zone CSV; fail early with a clear message."""
    raw_path = Path(raw_dir)
    if months is not None:
        months = parse_months(list(months))
        files = [raw_path / f"yellow_tripdata_{month}.parquet" for month in months]
        missing = [path.name for path in files if not path.is_file()]
        if missing:
            raise FileNotFoundError(
                f"missing raw trip files in {raw_dir}: {', '.join(missing)}; "
                f"run download_data.py --months {' '.join(months)} first"
            )
    else:
        files = sorted(raw_path.glob("yellow_tripdata_*.parquet"))
        if not files:
            raise FileNotFoundError(
                f"no yellow_tripdata_*.parquet files in {raw_dir}; run download_data.py first"
            )
    zones = Path(zones_path)
    if not zones.is_file():
        raise FileNotFoundError(f"zone lookup not found: {zones}; run download_data.py first")
    return files, zones


def months_from_files(files: list[Path]) -> list[str]:
    """Extract and validate YYYY-MM months from raw trip file names."""
    names = [Path(path).stem.replace("yellow_tripdata_", "", 1) for path in files]
    return sorted(set(parse_months(names)))


def run_prepare(
    raw: DataFrame,
    zones: DataFrame,
    curated_path: str | Path,
    months: list[str] | None = None,
) -> dict:
    """Clean, write partitioned Parquet, read it back, and return measured stats."""
    if months is not None:
        start_date, end_date = month_bounds(months)
    else:
        start_date, end_date = START_DATE, END_DATE
    raw = select_columns(raw).cache()
    raw_count = raw.count()
    t0 = time.perf_counter()
    curated = clean_trips(raw, zones, start_date=start_date, end_date=end_date)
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
    monthly = [row.asDict() for row in days]
    return {
        "raw_rows": raw_count,
        "clean_rows": clean_count,
        "dropped_rows": raw_count - clean_count,
        "retained_pct": round(clean_count / raw_count * 100, 2) if raw_count else 0.0,
        "pickup_date_partitions": partitions,
        "clean_seconds": round(elapsed, 2),
        "months": [row["pickup_month"] for row in monthly],
        "monthly": monthly,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw-dir", default="data/raw")
    parser.add_argument("--curated-dir", default="data/curated/trips_by_date")
    parser.add_argument("--zones", default="data/raw/taxi_zone_lookup.csv")
    parser.add_argument("--stats", default="results/prepare_stats.json")
    parser.add_argument(
        "--months",
        nargs="+",
        default=None,
        help="YYYY-MM values to process (default: every yellow_tripdata_*.parquet in --raw-dir)",
    )
    args = parser.parse_args()
    try:
        files, zones_path = find_inputs(args.raw_dir, args.zones, args.months)
        months = parse_months(args.months) if args.months else months_from_files(files)
    except (FileNotFoundError, ValueError) as exc:
        parser.error(str(exc))

    spark = build_spark("yellow-taxi-prepare")
    try:
        spark.conf.set("spark.sql.parquet.enableVectorizedReader", "true")
        raw = spark.read.parquet(*[str(p) for p in files])
        zones = spark.read.option("header", True).csv(str(zones_path))
        stats = run_prepare(raw, zones, args.curated_dir, months=months)
    finally:
        spark.stop()
    Path(args.stats).parent.mkdir(parents=True, exist_ok=True)
    Path(args.stats).write_text(json.dumps(stats, indent=2) + "\n")
    print(json.dumps(stats, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
