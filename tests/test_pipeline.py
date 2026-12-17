"""Tests for cleaning, prepare, queries, report generation, and downloader."""

import shutil
from datetime import date, datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType, TimestampType

from download_data import download, parse_months, validate_file
from scripts.build_preview import build_preview
from scripts.build_report import build_report
from spark_jobs import queries
from spark_jobs.clean import clean_trips, select_columns
from spark_jobs.months import month_bounds
from spark_jobs.prepare import find_inputs, months_from_files, run_prepare
from spark_jobs.session import build_spark

ROOT = Path(__file__).resolve().parents[1]

TRIP_SCHEMA = StructType([
    StructField("tpep_pickup_datetime", TimestampType()), StructField("tpep_dropoff_datetime", TimestampType()),
    StructField("passenger_count", LongType()), StructField("trip_distance", DoubleType()),
    StructField("fare_amount", DoubleType()), StructField("tip_amount", DoubleType()),
    StructField("tolls_amount", DoubleType()), StructField("total_amount", DoubleType()),
    StructField("payment_type", LongType()), StructField("PULocationID", IntegerType()),
    StructField("DOLocationID", IntegerType()), StructField("congestion_surcharge", DoubleType()),
    StructField("Airport_fee", DoubleType()),
])
ZONE_SCHEMA = StructType([
    StructField("LocationID", IntegerType()), StructField("Borough", StringType()),
    StructField("Zone", StringType()), StructField("service_zone", StringType()),
])


def row(pu, do, dist, fare, tip, total, pay, pu_id=79, do_id=79, passengers=1):
    return (pu, do, passengers, dist, fare, tip, 0.0, total, pay, pu_id, do_id, 0.0, 0.0)


DT = datetime


def fixture(spark):
    data = [
        row(DT(2024, 1, 15, 18), DT(2024, 1, 15, 18, 20), 5.0, 20.0, 5.0, 30.0, 1, 79, 132),
        row(DT(2024, 1, 15, 9), DT(2024, 1, 15, 9, 15), 2.0, 12.0, 0.0, 15.0, 2),
        row(DT(2024, 2, 2, 5), DT(2024, 2, 2, 5, 30), 12.0, 50.0, 8.0, 70.0, 1, 132),
        row(DT(2024, 3, 3, 12), DT(2024, 3, 3, 12, 10), 1.0, 9.0, 2.0, 13.0, 1, 237),
        # invalid: outside Q1, dropoff before pickup, zero distance, bad speed, negative fare, bad zone
        row(DT(2023, 12, 31, 23), DT(2023, 12, 31, 23, 20), 3.0, 15.0, 2.0, 20.0, 1),
        row(DT(2024, 1, 15, 10), DT(2024, 1, 15, 9, 50), 2.0, 10.0, 1.0, 14.0, 1),
        row(DT(2024, 1, 15, 10), DT(2024, 1, 15, 10, 10), 0.0, 10.0, 1.0, 14.0, 1),
        row(DT(2024, 1, 15, 10), DT(2024, 1, 15, 10, 20), 60.0, 10.0, 1.0, 14.0, 1),
        row(DT(2024, 1, 15, 10), DT(2024, 1, 15, 10, 10), 2.0, -5.0, 1.0, 14.0, 1),
        row(DT(2024, 1, 15, 10), DT(2024, 1, 15, 10, 15), 2.0, 10.0, 1.0, 14.0, 1, 264),
    ]
    zones = [(79, "Manhattan", "East Village", "Yellow Zone"), (132, "Queens", "JFK Airport", "Airports"),
             (237, "Manhattan", "Upper East Side South", "Yellow Zone")]
    return spark.createDataFrame(data, TRIP_SCHEMA), spark.createDataFrame(zones, ZONE_SCHEMA)


@pytest.fixture(scope="module")
def spark():
    session = build_spark("test-suite", master="local[2]", driver_memory="1000m", shuffle_partitions=2)
    yield session
    session.stop()


def test_clean_filters_and_derives_fields(spark):
    trips, zones = fixture(spark)
    clean = clean_trips(trips, zones).collect()
    assert len(clean) == 4
    by_hour = {r["pickup_hour"]: r for r in clean}
    ev = by_hour[18]
    assert ev["pickup_date"].isoformat() == "2024-01-15"
    assert ev["pickup_zone"] == "East Village" and ev["is_airport"] is False
    assert ev["tip_pct"] == 25.0 and ev["trip_duration_min"] == 20.0 and ev["speed_mph"] == 15.0
    assert ev["payment_label"] == "Credit card"
    assert by_hour[5]["pickup_zone"] == "JFK Airport" and by_hour[5]["is_airport"] is True
    assert by_hour[9]["payment_label"] == "Cash"


def test_clean_edges_and_schema_check(spark):
    _, zones = fixture(spark)
    data = [
        row(DT(2024, 1, 20, 10), DT(2024, 1, 20, 10, 10), 1.0, 0.0, 0.0, 10.0, 0),  # zero fare, flex
        row(DT(2024, 1, 20, 11), DT(2024, 1, 20, 11, 10), 1.0, 10.0, 0.0, 12.0, 99),  # unknown payment
        row(DT(2024, 3, 31, 22), DT(2024, 4, 1, 2), 200.0, 10.0, 0.0, 500.0, 1, passengers=8),  # max bounds
        row(DT(2024, 1, 20, 12), DT(2024, 1, 20, 13), 1.0, 10.0, 0.0, 12.0, 1),  # speed exactly 1 mph
        row(DT(2024, 1, 20, 13), DT(2024, 1, 20, 13, 10), 2.0, 10.0, 1.0, 14.0, 1, passengers=9),  # invalid pax
        row(DT(2024, 1, 20, 14), DT(2024, 1, 20, 14, 0, 30), 2.0, 10.0, 1.0, 14.0, 1),  # 0.5 min
        row(DT(2024, 1, 20, 15), DT(2024, 1, 20, 15, 20), 200.1, 10.0, 1.0, 14.0, 1),  # >200 mi
        row(DT(2024, 1, 20, 16), DT(2024, 1, 20, 16, 10), 2.0, 10.0, 1.0, 2000.01, 1),  # total too high
        row(DT(2024, 1, 20, 17), DT(2024, 1, 20, 18), 0.5, 10.0, 0.0, 12.0, 1),  # 0.5 mph
        row(None, DT(2024, 1, 20, 18, 10), 2.0, 10.0, 1.0, 14.0, 1),  # null pickup
    ]
    clean = clean_trips(spark.createDataFrame(data, TRIP_SCHEMA), zones).collect()
    assert len(clean) == 4
    by_fare = {(r["fare_amount"], r["payment_type"]): r for r in clean}
    assert by_fare[(0.0, 0)]["payment_label"] == "Other/flex"
    assert by_fare[(0.0, 0)]["tip_pct"] is None
    assert by_fare[(10.0, 99)]["payment_label"] == "Other"
    boundary = [r for r in clean if r["passenger_count"] == 8]
    assert len(boundary) == 1
    assert boundary[0]["trip_duration_min"] == 240.0 and boundary[0]["trip_distance_mi"] == 200.0
    assert boundary[0]["speed_mph"] == 50.0
    slow_ok = [r for r in clean if r["speed_mph"] == 1.0]
    assert len(slow_ok) == 1

    with pytest.raises(ValueError, match="Airport_fee"):
        select_columns(spark.createDataFrame(data, TRIP_SCHEMA).drop("Airport_fee")).collect()


def test_queries_aggregate_fixture(spark):
    trips, zones = fixture(spark)
    clean = clean_trips(trips, zones).cache()
    monthly = {r["pickup_month"]: r for r in queries.q1_monthly(clean).collect()}
    assert monthly["2024-01"]["trips"] == 2 and monthly["2024-01"]["revenue"] == 45.0
    assert monthly["2024-02"]["trips"] == 1 and monthly["2024-03"]["trips"] == 1
    assert sum(r["tips"] for r in monthly.values()) == 15.0
    top = queries.q3_top_zones(clean).collect()
    assert top[0]["pickup_zone"] == "East Village" and top[0]["trips"] == 2
    assert any(r["pickup_zone"] == "JFK Airport" and r["revenue"] == 70.0 for r in top)
    tips = {r["payment_label"]: r for r in queries.q4_tips_by_payment(clean).collect()}
    assert tips["Credit card"]["trips"] == 3 and tips["Cash"]["trips"] == 1
    assert round(tips["Credit card"]["avg_tip_pct"], 2) == 21.07
    assert tips["Credit card"]["tipped_pct"] == 100.0 and tips["Cash"]["tipped_pct"] == 0.0
    air = {r["is_airport"]: r for r in queries.q5_airport_vs_city(clean).collect()}
    assert air[True]["trips"] == 1 and air[False]["trips"] == 3
    assert air[True]["avg_total"] == 70.0 and air[True]["avg_speed_mph"] == 24.0
    assert air[False]["avg_total"] == 19.33
    speeds = {r["pickup_hour"]: r["avg_speed_mph"] for r in queries.q6_speed_by_hour(clean).collect()}
    assert speeds[18] == 15.0 and speeds[5] == 24.0
    hourly = {r["pickup_hour"]: r for r in queries.q2_hourly(clean).collect()}
    assert hourly[18]["trips"] == 1 and hourly[18]["avg_total"] == 30.0
    assert len(hourly) == 4
    clean.unpersist()


def test_prepare_writes_partitioned_dataset(spark, tmp_path):
    trips, zones = fixture(spark)
    out = tmp_path / "trips_by_date"
    stats = run_prepare(trips, zones, out)
    assert stats["raw_rows"] == 10 and stats["clean_rows"] == 4 and stats["dropped_rows"] == 6
    assert stats["retained_pct"] == 40.0 and stats["pickup_date_partitions"] == 3
    assert stats["clean_seconds"] >= 0
    monthly = {m["pickup_month"]: m for m in stats["monthly"]}
    assert monthly["2024-01"]["trips"] == 2 and monthly["2024-01"]["revenue"] == 45.0
    assert monthly["2024-02"]["trips"] == 1 and monthly["2024-03"]["trips"] == 1
    back = spark.read.parquet(str(out))
    assert back.count() == 4
    assert "pickup_date=2024-01-15" in {p.name for p in out.iterdir()}


def test_prepare_processes_only_requested_months(spark, tmp_path):
    trips, zones = fixture(spark)
    out = tmp_path / "feb_only"
    stats = run_prepare(trips, zones, out, months=["2024-02"])
    assert stats["raw_rows"] == 10
    assert stats["clean_rows"] == 1
    assert stats["dropped_rows"] == 9
    assert stats["retained_pct"] == 10.0
    assert stats["pickup_date_partitions"] == 1
    assert stats["months"] == ["2024-02"]
    assert stats["monthly"] == [{"pickup_month": "2024-02", "trips": 1, "revenue": 70.0}]
    assert spark.read.parquet(str(out)).count() == 1
    assert [p.name for p in out.iterdir() if p.is_dir()] == ["pickup_date=2024-02-02"]


def test_month_bounds_cover_selected_months():
    assert month_bounds(["2024-01", "2024-03"]) == (date(2024, 1, 1), date(2024, 4, 1))
    assert month_bounds(["2024-12"]) == (date(2024, 12, 1), date(2025, 1, 1))
    with pytest.raises(ValueError, match="YYYY-MM"):
        month_bounds(["2024-13"])
    with pytest.raises(ValueError, match="at least one month"):
        month_bounds([])


def test_find_inputs_errors_on_missing_files(tmp_path):
    with pytest.raises(FileNotFoundError, match="download_data.py"):
        find_inputs(tmp_path, tmp_path / "zones.csv")
    (tmp_path / "yellow_tripdata_2024-01.parquet").write_bytes(b"x")
    with pytest.raises(FileNotFoundError, match="zone lookup"):
        find_inputs(tmp_path, tmp_path / "zones.csv")


def test_find_inputs_honours_months(tmp_path):
    zones = tmp_path / "taxi_zone_lookup.csv"
    zones.write_text("LocationID,Borough,Zone,service_zone\n", encoding="utf-8")
    jan = tmp_path / "yellow_tripdata_2024-01.parquet"
    feb = tmp_path / "yellow_tripdata_2024-02.parquet"
    jan.write_bytes(b"x")
    feb.write_bytes(b"x")
    files, zones_path = find_inputs(tmp_path, zones, months=["2024-02"])
    assert files == [feb] and zones_path == zones
    assert months_from_files(files) == ["2024-02"]
    all_files, _ = find_inputs(tmp_path, zones)
    assert all_files == [jan, feb]
    assert months_from_files(all_files) == ["2024-01", "2024-02"]
    with pytest.raises(FileNotFoundError, match="2024-03"):
        find_inputs(tmp_path, zones, months=["2024-03"])


def test_parse_months_validates_format():
    assert parse_months(["2024-01", "2024-12"]) == ["2024-01", "2024-12"]
    for bad in ("2024-13", "2024-1", "2024-00", "Jan-2024", ""):
        with pytest.raises(ValueError, match="YYYY-MM"):
            parse_months([bad])


def test_download_skips_existing_and_force_overwrites(tmp_path):
    src1 = tmp_path / "source1.bin"
    src2 = tmp_path / "source2.bin"
    src1.write_bytes(b"first-version")
    src2.write_bytes(b"second-version-longer")
    target = tmp_path / "out" / "file.bin"
    download(src1.as_uri(), target)
    assert target.read_bytes() == b"first-version"
    download(src2.as_uri(), target)
    assert target.read_bytes() == b"first-version"
    download(src2.as_uri(), target, force=True)
    assert target.read_bytes() == b"second-version-longer"


def test_download_cleans_part_file_on_failure(tmp_path):
    target = tmp_path / "out" / "file.bin"
    missing = tmp_path / "missing.bin"
    with pytest.raises(RuntimeError, match="download failed after 1 attempts"):
        download(missing.as_uri(), target, retries=1)
    assert not target.exists()
    assert not target.with_suffix(target.suffix + ".part").exists()


def test_download_checks_parquet_and_cleans_stale_part(tmp_path):
    src = tmp_path / "source.parquet"
    pq.write_table(pa.table({"value": [1, 2, 3]}), src)
    target = tmp_path / "out" / "trips.parquet"
    stale_part = target.with_suffix(target.suffix + ".part")
    stale_part.parent.mkdir(parents=True)
    stale_part.write_bytes(b"stale partial download")
    download(src.as_uri(), target)
    assert not stale_part.exists()
    assert pq.ParquetFile(target).metadata.num_rows == 3
    # A corrupt existing Parquet fails validation and is downloaded again.
    target.write_bytes(b"not a parquet file")
    download(src.as_uri(), target)
    assert pq.ParquetFile(target).metadata.num_rows == 3
    assert target.read_bytes() == src.read_bytes()


def test_download_rejects_invalid_parquet_and_cleans_up(tmp_path):
    src = tmp_path / "bad.parquet"
    src.write_bytes(b"not a parquet file")
    target = tmp_path / "out" / "bad.parquet"
    with pytest.raises(RuntimeError, match="download failed after 1 attempts"):
        download(src.as_uri(), target, retries=1)
    assert not target.exists()
    assert not target.with_suffix(target.suffix + ".part").exists()


def test_download_rejects_truncated_content_length(monkeypatch, tmp_path):
    class TruncatedResponse:
        headers = {"Content-Length": "100"}

        def __init__(self):
            self.sent = False

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self, size=-1):
            if self.sent:
                return b""
            self.sent = True
            return b"short"

    monkeypatch.setattr(
        "urllib.request.urlopen", lambda url, timeout: TruncatedResponse()
    )
    target = tmp_path / "out" / "file.csv"
    with pytest.raises(RuntimeError, match="download failed after 1 attempts"):
        download("https://example.invalid/file.csv", target, retries=1)
    assert not target.exists()
    assert not target.with_suffix(target.suffix + ".part").exists()
    empty = tmp_path / "empty.csv"
    empty.write_bytes(b"")
    with pytest.raises(OSError, match="empty"):
        validate_file(empty)


def test_report_builder_uses_results_dynamically(tmp_path):
    results = tmp_path / "results"
    results.mkdir()
    for name in ("q1_monthly", "q2_hourly", "q3_top_zones", "q4_tips_by_payment", "q5_airport_vs_city", "q6_speed_by_hour"):
        shutil.copy(ROOT / "results" / f"{name}.csv", results / f"{name}.csv")
    shutil.copy(ROOT / "results" / "prepare_stats.json", results / "prepare_stats.json")

    rendered = build_report(results)
    assert "NYC Yellow Taxi - January-March 2024" in rendered
    assert "8,463,166" in rendered and "611,170" in rendered
    assert "JFK Airport leads revenue ($31.0M from 385,936 trips, 13.41% of revenue)" in rendered
    assert "Credit card = 84.06% of clean trips; 95.16% of card trips recorded a tip." in rendered
    assert "Airport pickups (Newark, JFK, LaGuardia) = 7.77%" in rendered
    assert "Fastest 05:00 = 19.58 mph; slowest 17:00 = 9.58 mph." in rendered

    q2 = pd.read_csv(results / "q2_hourly.csv")
    q2.loc[q2["pickup_hour"] == 18, "trips"] = 999999
    q2.to_csv(results / "q2_hourly.csv", index=False)
    changed = build_report(results)
    assert "Peak 18:00 = 999,999 trips" in changed
    assert "Peak 18:00 = 611,170 trips" not in changed


def test_committed_report_is_current():
    committed = (ROOT / "results" / "report.html").read_text(encoding="utf-8")
    assert build_report(ROOT / "results") == committed


def test_preview_renders_svg_from_results(tmp_path):
    out = tmp_path / "preview.svg"
    build_preview(ROOT / "results", out)
    text = out.read_text(encoding="utf-8")
    assert text.startswith("<svg") and text.rstrip().endswith("</svg>")
    assert "NYC Yellow Taxi - Jan-Mar 2024" in text
    assert "8,463,166" in text and "611,170" in text and "slowest 17:00" in text
    assert "Credit card" in text and "25.37%" in text
