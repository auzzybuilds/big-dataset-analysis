"""Six analytical questions over cleaned, date-partitioned Yellow Taxi trips."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def q1_monthly(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("pickup_month")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("revenue"),
            F.round(F.sum("tip_amount"), 2).alias("tips"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("trip_distance_mi"), 2).alias("avg_distance_mi"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
            F.sum("passenger_count").alias("passengers"),
        )
        .orderBy("pickup_month")
    )


def q2_hourly(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("pickup_hour")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("total_amount"), 2).alias("avg_total"),
            F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
        )
        .orderBy("pickup_hour")
    )


def q3_top_zones(df: DataFrame, limit: int = 10) -> DataFrame:
    return (
        df.where(F.col("pickup_zone").isNotNull())
        .groupBy("pickup_borough", "pickup_zone")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.sum("total_amount"), 2).alias("revenue"),
            F.round(F.avg("total_amount"), 2).alias("avg_total"),
            F.round(F.avg("trip_distance_mi"), 2).alias("avg_distance_mi"),
        )
        .orderBy(F.desc("trips"), F.desc("revenue"))
        .limit(limit)
    )


def q4_tips_by_payment(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("payment_label")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("tip_amount"), 2).alias("avg_tip"),
            F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
            F.round(F.sum("tip_amount"), 2).alias("total_tips"),
            F.round(F.avg(F.when(F.col("tip_amount") > 0, 1.0).otherwise(0.0)) * 100, 2).alias("tipped_pct"),
        )
        .orderBy(F.desc("trips"))
    )


def q5_airport_vs_city(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("is_airport")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("trip_distance_mi"), 2).alias("avg_distance_mi"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("total_amount"), 2).alias("avg_total"),
            F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
            F.round(F.avg("speed_mph"), 2).alias("avg_speed_mph"),
        )
        .orderBy(F.desc("trips"))
    )


def q6_speed_by_hour(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("pickup_hour")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("speed_mph"), 2).alias("avg_speed_mph"),
            F.round(F.avg("trip_distance_mi"), 2).alias("avg_distance_mi"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
        )
        .orderBy("pickup_hour")
    )


QUERIES = [
    ("q1_monthly", "Monthly trips, revenue, tips, and averages", q1_monthly),
    ("q2_hourly", "Trips and average total by pickup hour", q2_hourly),
    ("q3_top_zones", "Top 10 pickup zones by trips and revenue", q3_top_zones),
    ("q4_tips_by_payment", "Tip behavior by payment type", q4_tips_by_payment),
    ("q5_airport_vs_city", "Airport versus city pickups", q5_airport_vs_city),
    ("q6_speed_by_hour", "Average trip speed by pickup hour", q6_speed_by_hour),
]
