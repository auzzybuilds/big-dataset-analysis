"""Cleaning, validation, and feature engineering for Yellow Taxi trips."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

TRIP_COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "tip_amount",
    "tolls_amount",
    "total_amount",
    "payment_type",
    "PULocationID",
    "DOLocationID",
    "congestion_surcharge",
    "Airport_fee",
]

AIRPORT_ZONES = [1, 132, 138]  # Newark, JFK, LaGuardia
START_DATE = "2024-01-01"
END_DATE = "2024-04-01"

PAYMENT_LABELS = {
    0: "Other/flex",
    1: "Credit card",
    2: "Cash",
    3: "No charge",
    4: "Dispute",
    5: "Unknown",
    6: "Voided trip",
}


def select_columns(df: DataFrame) -> DataFrame:
    """Keep model-relevant columns; fail clearly if the source schema changed."""
    missing = [c for c in TRIP_COLUMNS if c not in df.columns]
    if missing:
        raise ValueError(f"Source is missing expected columns: {missing}")
    return df.select(*(F.col(c) for c in TRIP_COLUMNS))


def clean_trips(
    df: DataFrame,
    zones: DataFrame | None = None,
    start_date: str = START_DATE,
    end_date: str = END_DATE,
) -> DataFrame:
    """Apply validity rules for [start_date, end_date), derive fields, and optionally join zones."""
    df = select_columns(df)
    pickup = F.col("tpep_pickup_datetime")
    dropoff = F.col("tpep_dropoff_datetime")
    duration = (F.unix_timestamp(dropoff) - F.unix_timestamp(pickup)) / F.lit(60.0)
    distance = F.col("trip_distance").cast("double")
    fare = F.col("fare_amount").cast("double")
    total = F.col("total_amount").cast("double")
    tip = F.col("tip_amount").cast("double")

    valid = (
        pickup.isNotNull()
        & dropoff.isNotNull()
        & (pickup >= F.lit(str(start_date)).cast("timestamp"))
        & (pickup < F.lit(str(end_date)).cast("timestamp"))
        & (dropoff > pickup)
        & (duration >= 1.0)
        & (duration <= 240.0)
        & (distance > 0.0)
        & (distance <= 200.0)
        & (fare >= 0.0)
        & (fare <= 1000.0)
        & (total > 0.0)
        & (total <= 2000.0)
        & F.col("passenger_count").between(0, 8)
        & (F.col("PULocationID").between(1, 263))
        & (F.col("DOLocationID").between(1, 263))
    )
    enriched = (
        df.where(valid)
        .withColumn("trip_duration_min", F.round(duration, 2))
        .withColumn("trip_distance_mi", F.round(distance, 2))
        .withColumn("pickup_date", F.to_date(pickup))
        .withColumn("pickup_hour", F.hour(pickup))
        .withColumn("day_of_week", F.dayofweek(pickup))
        .withColumn("speed_mph", F.round(distance / (duration / F.lit(60.0)), 2))
        .withColumn("tip_pct", F.when(fare > 0, F.round(tip / fare * 100.0, 2)).otherwise(F.lit(None)))
        .withColumn("is_airport", F.col("PULocationID").isin(AIRPORT_ZONES))
        .withColumn(
            "payment_label",
            F.coalesce(
                F.create_map(*[x for k, v in PAYMENT_LABELS.items() for x in (F.lit(k), F.lit(v))])[
                    F.col("payment_type").cast("int")
                ],
                F.lit("Other"),
            ),
        )
        .where(F.col("speed_mph").between(1.0, 80.0))
        .withColumn("pickup_month", F.date_format(pickup, "yyyy-MM"))
        .withColumnRenamed("PULocationID", "pickup_location_id")
        .withColumnRenamed("DOLocationID", "dropoff_location_id")
    )

    if zones is not None:
        lookup = zones.select(
            F.col("LocationID").cast("int").alias("zone_id"),
            F.col("Borough").alias("pickup_borough"),
            F.col("Zone").alias("pickup_zone"),
            F.col("service_zone").alias("pickup_service_zone"),
        )
        enriched = enriched.join(
            F.broadcast(lookup), enriched.pickup_location_id == F.col("zone_id"), "left"
        ).drop("zone_id")
    return enriched
