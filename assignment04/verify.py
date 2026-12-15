#!/usr/bin/env python3
"""Deterministic automated checks for the generator and Spark transformations."""

import random
import unittest

from generator import generate_query

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from streaming import parse_and_normalize, windowed_counts
except ImportError:
    SparkSession = None


class GeneratorTests(unittest.TestCase):
    def test_generated_queries_obey_constraints(self) -> None:
        rng = random.Random(12345)
        for _ in range(1000):
            words = generate_query(rng).split()
            self.assertIn(len(words), (1, 2))
            self.assertTrue(all(1 <= len(word) <= 3 and word.isascii() and word.islower() for word in words))


@unittest.skipIf(SparkSession is None, "PySpark is not installed")
class SparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("query-counter-tests")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "4")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def normalized(self, rows):
        return parse_and_normalize(self.spark.createDataFrame([(row,) for row in rows], ["value"]))

    def test_reversed_order_has_same_normalization(self) -> None:
        rows = [
            '{"timestamp":"2024-01-01T00:00:00Z","query":"cat dog"}',
            '{"timestamp":"2024-01-01T00:00:01Z","query":"dog cat"}',
        ]
        self.assertEqual(["cat dog", "cat dog"], [r.normalized_query for r in self.normalized(rows).orderBy("event_time").collect()])

    def counts_for_window(self, rows, start):
        counts = windowed_counts(self.normalized(rows), watermark=False)
        # Parse the expected instant inside Spark. Passing a naive Python datetime
        # here would be interpreted using the host timezone before comparison.
        expected_start = F.try_to_timestamp(F.lit(start))
        return {
            r.normalized_query: r["count"]
            for r in counts.where(F.col("window_start") == expected_start).collect()
        }

    def test_repeated_queries_and_events_outside_window(self) -> None:
        start = "2024-01-01T00:00:00Z"
        rows = [
            '{"timestamp":"2024-01-01T00:00:00Z","query":"big dat"}',
            '{"timestamp":"2024-01-01T01:00:00Z","query":"dat big"}',
            '{"timestamp":"2023-12-31T23:59:59Z","query":"big dat"}',
            '{"timestamp":"2024-01-02T00:00:00Z","query":"big dat"}',
        ]
        self.assertEqual({"big dat": 2}, self.counts_for_window(rows, start))

    def test_window_is_start_inclusive_end_exclusive(self) -> None:
        start = "2024-01-01T00:00:00Z"
        rows = [
            '{"timestamp":"2024-01-01T00:00:00Z","query":"cat"}',
            '{"timestamp":"2024-01-01T23:59:59.999999Z","query":"cat"}',
            '{"timestamp":"2024-01-02T00:00:00Z","query":"cat"}',
        ]
        self.assertEqual({"cat": 2}, self.counts_for_window(rows, start))

    def test_malformed_input_is_dropped(self) -> None:
        rows = ["not json", '{"timestamp":"bad","query":"TOO-LONG"}']
        self.assertEqual(0, self.normalized(rows).count())


if __name__ == "__main__":
    unittest.main(verbosity=2)
