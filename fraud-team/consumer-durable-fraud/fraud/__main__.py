"""Run synthetic checks or write a versioned merchant snapshot."""

import argparse
from datetime import date

from pyspark.sql import SparkSession

from . import engine


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("smoke")
    commands.add_parser("evaluate-demo")
    score = commands.add_parser("score")
    for key in ("input", "output", "source-version"):
        score.add_argument("--" + key, required=True)
    for key in ("as-of", "coverage-start", "coverage-end"):
        score.add_argument("--" + key, type=date.fromisoformat, required=True)
    args = parser.parse_args()
    builder = SparkSession.builder.appName("Merchant fraud review")
    if args.command != "score":
        builder = builder.master("local[2]").config("spark.sql.shuffle.partitions", "2")
    spark = builder.getOrCreate()
    try:
        if args.command == "score":
            root = engine.run_backtest(
                spark,
                lambda start, end: spark.read.parquet(args.input),
                args.as_of,
                args.as_of,
                args.coverage_start,
                args.coverage_end,
                args.output,
                args.source_version,
            )
            print(root + "/as_of_date=" + args.as_of.isoformat())
        else:
            from .demo import private_evaluation_demo, smoke

            if args.command == "smoke":
                smoke(spark)
            else:
                private_evaluation_demo(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
