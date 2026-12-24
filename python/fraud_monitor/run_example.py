"""Runs the engine locally on the dummy data. On your side, run fe.run(...) with your Spark session."""
from pyspark.sql import SparkSession
import fraud_engine as fe

spark = (SparkSession.builder.master("local[4]").appName("fraud-demo")
         .config("spark.sql.shuffle.partitions", "8").config("spark.ui.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
res = fe.run("example_config.json", spark, out_path="example_results.json",
             history_path="incident_history.json", sample_path="investigation_sample_RESTRICTED.csv",
             cases_path="incident_cases_RESTRICTED.json", details_path="example_details.csv")
print("report week", res["report_week"])
for s in res["segment_status"]:
    if s["dimension"] == "Product" or s["status"] == "red":
        print(s["dimension"], "|", s["segment"], "|", s["status"], s["drivers"])
print("--- incidents")
for i in res["incidents"]:
    print(round(i["exposure_extra"]), i["key"], i["cause"], i["segments"][:4])
print("--- change log"); [print(c) for c in res["change_log"]]
print("--- psi"); [print(p) for p in res["psi"]]
for a in res["actions"]: print(a["name"], a["summary"], a.get("displacement", [])[:2])
