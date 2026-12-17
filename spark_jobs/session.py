"""Shared SparkSession builder for local runs and tests."""

from __future__ import annotations

import os
from pathlib import Path

import jdk4py
from pyspark.sql import SparkSession


def ensure_java() -> None:
    """Use the Java runtime bundled with the jdk4py wheel when JAVA_HOME is unset."""
    java_home = str(jdk4py.JAVA_HOME)
    os.environ.setdefault("JAVA_HOME", java_home)
    bin_dir = str(Path(java_home) / "bin")
    if bin_dir not in os.environ.get("PATH", "").split(os.pathsep):
        os.environ["PATH"] = bin_dir + os.pathsep + os.environ.get("PATH", "")


def build_spark(
    app_name: str = "nyc-taxi-analysis",
    master: str | None = None,
    driver_memory: str = "1500m",
    shuffle_partitions: int = 8,
) -> SparkSession:
    ensure_java()
    spark = (
        SparkSession.builder.appName(app_name)
        .master(master or os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
