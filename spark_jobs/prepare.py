"""Clean raw monthly taxi Parquet files into a ready-to-query partitioned table."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession

from spark_jobs.clean import clean_trips
from spark_jobs.months import month_bounds, parse_months
from spark_jobs.schema import ensure_clean_schema, ensure_raw_schema
from spark_jobs.spark import build_spark


FULL_START = "2024-01-01"
FULL_END = "2024-04-01"


def run_prepare(
    spark: SparkSession,
    raw_path: str,
    output_path: str,
    stats_path: str,
    start_date: str | None = None,
    end_date: str | None = None,
    months: list[tuple[int, int]] | None = None,
) -> dict:
    """Clean raw Parquet files, write the partitioned table and measured stats."""
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
    raw = spark.read.parquet(raw_path)
    ensure_raw_schema(raw)

    cleaned = clean_trips(raw, start_date=start_date, end_date=end_date)
    ensure_clean_schema(cleaned)

    writer = cleaned.write.mode("overwrite").partitionBy("pickup_year", "pickup_month")
    if output_path.startswith("file://"):
        writer = writer.option("partitionOverwriteMode", "dynamic")
    writer.parquet(output_path)

    written = spark.read.parquet(output_path)
    stats = {
        "rows_written": written.count(),
        "partition_count": written.select("pickup_year", "pickup_month").distinct().count(),
        "columns": len(written.columns),
    }
    if start_date is not None:
        stats["start_date"] = start_date
    if end_date is not None:
        stats["end_date"] = end_date
    if months:
        stats["months"] = [f"{year:04d}-{month:02d}" for year, month in months]
    with open(stats_path, "w", encoding="utf-8") as handle:
        json.dump(stats, handle, indent=2)
        handle.write("\n")
    return stats


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--raw", default="data/raw/trips")
    parser.add_argument("--output", default="data/clean/trips")
    parser.add_argument("--stats", default="data/clean/stats.json")
    parser.add_argument(
        "--months",
        default=None,
        help="comma-separated months such as 2024-01,2024-02 (default: all raw months)",
    )
    args = parser.parse_args()

    start_date = end_date = None
    months = None
    if args.months:
        months = parse_months(args.months)
        start_date, end_date = month_bounds(months)
    else:
        # Derive the analysis window from the raw files actually present.
        spark_meta = build_spark("taxi-months")
        try:
            raw = spark_meta.read.parquet(args.raw)
            ensure_raw_schema(raw)
            present = {
                (row.pickup_year, row.pickup_month)
                for row in raw.select("pickup_year", "pickup_month").distinct().collect()
            }
        finally:
            spark_meta.stop()
        months = sorted(present)
        if months:
            bounds = months
            start_date, end_date = month_bounds(bounds)

    spark = build_spark("taxi-prepare")
    try:
        stats = run_prepare(
            spark,
            args.raw,
            args.output,
            args.stats,
            start_date=start_date,
            end_date=end_date,
            months=months,
        )
    finally:
        spark.stop()
    print(
        f"wrote {stats['rows_written']} rows in {stats['partition_count']} partitions "
        f"to {args.output}; stats saved to {args.stats}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
