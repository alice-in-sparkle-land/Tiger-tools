"""Boundary checks for the default merchant routing policy using artificial metrics."""

import unittest
from datetime import date

from pyspark.sql import SparkSession

import fraud.engine as e


class RoutingTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder.master("local[2]")
            .appName("merchant-routing-tests")
            .config("spark.ui.enabled", "false")
            .config("spark.sql.shuffle.partitions", "2")
            .getOrCreate()
        )
        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

    def test_thresholds_and_precedence(self):
        # Each case supplies only its deviations from a low-risk merchant.
        defaults = dict(
            n=10,
            k=1,
            direct_principal=1,
            direct_7d=0,
            peer_excess=None,
            watch_adjusted_rate=None,
            robust_score=None,
            unknown_change=None,
            unknown_rate=0.0,
        )
        cases = {
            "missing_score_and_peer": ({}, "MONITOR", set()),
            "below_exposure": (dict(n=5, direct_principal=199_999_999), "WATCH", set()),
            "small_shop": (
                dict(n=1, direct_principal=200_000_000),
                "INVESTIGATE",
                {"exposure"},
            ),
            "below_breadth": (dict(n=400, k=39), "MONITOR", set()),
            "breadth": (dict(n=400, k=40), "INVESTIGATE", {"breadth"}),
            "below_minimum": (dict(n=9, k=3, peer_excess=0.2), "WATCH", set()),
            "absolute_rate": (dict(k=3), "INVESTIGATE", {"rate"}),
            "peer_excess": (dict(k=2, peer_excess=0.15), "INVESTIGATE", {"rate"}),
            "watch_rate": (dict(k=2, peer_excess=0.1499), "WATCH", set()),
            "adjusted_watch": (dict(watch_adjusted_rate=0.2), "WATCH", set()),
            "no_direct_customer": (
                dict(k=0, direct_principal=0, watch_adjusted_rate=0.2),
                "MONITOR",
                set(),
            ),
            "below_score": (dict(robust_score=79.99), "MONITOR", set()),
            "score": (dict(robust_score=80.0), "INVESTIGATE", {"statistical"}),
            "quality_only": (
                dict(unknown_change=0.2, unknown_rate=0.2),
                "MONITOR",
                set(),
            ),
            "no_quality_baseline": (dict(unknown_rate=1.0), "MONITOR", set()),
            "overlap": (
                dict(
                    n=100,
                    k=40,
                    direct_principal=200_000_000,
                    direct_7d=200_000_000,
                    robust_score=85.0,
                    unknown_change=0.3,
                    unknown_rate=0.3,
                ),
                "INVESTIGATE",
                {"exposure", "breadth", "rate", "statistical"},
            ),
        }
        rows = []
        for shop, (changes, _, _) in cases.items():
            row = dict(defaults, shop=shop, **changes)
            row["raw_rate"] = row["k"] / row["n"]
            rows.append(row)
        result = e.route(self.spark.createDataFrame(rows), date(2026, 12, 10)).collect()
        self.assertCountEqual([r.shop for r in result], cases.keys())
        for row in result:
            with self.subTest(shop=row.shop):
                _, action, triggers = cases[row.shop]
                self.assertEqual(row.action, action)
                for name in ("exposure", "breadth", "rate", "statistical"):
                    self.assertEqual(row[name + "_trigger"], name in triggers, name)
                self.assertEqual(row.rapid_exposure, row.shop == "overlap")
                self.assertEqual(
                    row.quality_review, row.shop in {"quality_only", "overlap"}
                )


if __name__ == "__main__":
    unittest.main()
