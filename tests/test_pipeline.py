"""Tests for cleaning/enrichment and queries on a tiny fixture."""

from datetime import datetime

from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType, TimestampType

from spark_jobs import queries
from spark_jobs.clean import clean_trips
from spark_jobs.session import build_spark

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


def row(pu, do, dist, fare, tip, total, pay, pu_id=79, do_id=79):
    return (pu, do, 1, dist, fare, tip, 0.0, total, pay, pu_id, do_id, 0.0, 0.0)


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


def test_clean_filters_and_derives_fields():
    spark = build_spark("test-clean", master="local[1]", driver_memory="800m", shuffle_partitions=2)
    try:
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
    finally:
        spark.stop()


def test_queries_aggregate_fixture():
    spark = build_spark("test-queries", master="local[1]", driver_memory="800m", shuffle_partitions=2)
    try:
        trips, zones = fixture(spark)
        clean = clean_trips(trips, zones).cache()
        monthly = {r["pickup_month"]: r for r in queries.q1_monthly(clean).collect()}
        assert monthly["2024-01"]["trips"] == 2 and monthly["2024-01"]["revenue"] == 45.0
        assert monthly["2024-02"]["trips"] == 1 and monthly["2024-03"]["trips"] == 1
        top = queries.q3_top_zones(clean).collect()
        assert top[0]["pickup_zone"] == "East Village" and top[0]["trips"] == 2
        tips = {r["payment_label"]: r for r in queries.q4_tips_by_payment(clean).collect()}
        assert tips["Credit card"]["trips"] == 3 and tips["Cash"]["trips"] == 1
        assert round(tips["Credit card"]["avg_tip_pct"], 2) == 21.07
        air = {r["is_airport"]: r["trips"] for r in queries.q5_airport_vs_city(clean).collect()}
        assert air == {False: 3, True: 1}
        speeds = {r["pickup_hour"]: r["avg_speed_mph"] for r in queries.q6_speed_by_hour(clean).collect()}
        assert speeds[18] == 15.0 and len(queries.q2_hourly(clean).collect()) == 4
    finally:
        spark.stop()
