#!/usr/bin/env python3
"""Count normalized queries in sliding event-time windows using Structured Streaming."""

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType


EVENT_SCHEMA = StructType(
    [StructField("timestamp", StringType()), StructField("query", StringType())]
)


def parse_and_normalize(lines: DataFrame) -> DataFrame:
    """Parse JSON lines, reject malformed records, and normalize without a Python UDF."""
    parsed = lines.select(F.from_json("value", EVENT_SCHEMA).alias("event")).select("event.*")
    cleaned = parsed.select(
        F.try_to_timestamp("timestamp").alias("event_time"),
        F.lower(F.trim("query")).alias("query"),
    )
    return (
        cleaned.where(
            F.col("event_time").isNotNull()
            & F.col("query").rlike(r"^[a-z]{1,3}( [a-z]{1,3})?$")
        )
        .withColumn("normalized_query", F.array_join(F.sort_array(F.split("query", " ")), " "))
        .select("event_time", "normalized_query")
    )


def windowed_counts(events: DataFrame, watermark: bool = True) -> DataFrame:
    source = events.withWatermark("event_time", "10 minutes") if watermark else events
    return (
        source.groupBy(
            F.window("event_time", "24 hours", "5 minutes"),
            "normalized_query",
        )
        .count()
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "normalized_query",
            "count",
        )
    )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9999)
    parser.add_argument(
        "--trigger",
        default="5 minutes",
        help="processing-time trigger (use e.g. '5 seconds' for a demo)",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = (
        SparkSession.builder.appName("query-counter")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        lines = (
            spark.readStream.format("socket")
            .option("host", args.host)
            .option("port", args.port)
            .load()
        )
        counts = windowed_counts(parse_and_normalize(lines))
        query = (
            counts.writeStream.format("console")
            .outputMode("update")
            .option("truncate", "false")
            .trigger(processingTime=args.trigger)
            .start()
        )
        query.awaitTermination()
    except KeyboardInterrupt:
        pass
    finally:
        for query in spark.streams.active:
            query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
