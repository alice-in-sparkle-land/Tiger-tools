"""Run from the project root with python -m tests.snapshot_check."""

from datetime import date, timedelta
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession

from fraud.demo import rows, synthetic
from fraud.engine import run_backtest


def check(spark, folder):
    source = folder + "/source"
    synthetic(spark, rows).write.parquet(source)
    day = date(2026, 12, 10)
    args = (day, day, day - timedelta(days=90), day, folder + "/output", "fixture")
    root = run_backtest(spark, lambda a, b: spark.read.parquet(source), *args)
    path = root + "/as_of_date=" + day.isoformat()
    m = spark.read.parquet(path + "/merchant")
    assert m.count() == 3
    assert spark.read.parquet(path + "/portfolio").first().principal == 170000000
    assert m.filter("shop='S01'").first().direct_principal == 80000000
    assert run_backtest(spark, lambda a, b: None, *args) == root
    print("Snapshot checks passed")


if __name__ == "__main__":
    spark = (
        SparkSession.builder.master("local[2]").appName("snapshot-test").getOrCreate()
    )
    try:
        with TemporaryDirectory() as folder:
            check(spark, folder)
    finally:
        spark.stop()
