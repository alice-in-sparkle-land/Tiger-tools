from pyspark.sql import SparkSession
from fraud.app_fixture import synthetic_inputs
from fraud.app_spark import spark_aggregate
from fraud.app_analysis import local_aggregate

if __name__ == "__main__":
    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        apps, hits = synthetic_inputs()
        hits.append(hits[0])
        a, h = spark.createDataFrame(apps), spark.createDataFrame(hits)
        assert spark_aggregate(a, h) == local_aggregate(apps, hits)
        print("Spark and local synthetic results match")
    finally:
        spark.stop()
