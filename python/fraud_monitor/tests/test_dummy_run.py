"""End-to-end check on the dummy data, run the way a notebook would run it
(after `from pyspark.sql.functions import *`).

    python python/fraud_monitor/tests/test_dummy_run.py

Needs PySpark and pandas. Builds the dummy data first if it is missing.
"""
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
TOOL = os.path.dirname(HERE)
os.chdir(TOOL)
if not os.path.exists("dummy_applications.csv"):
    subprocess.check_call([sys.executable, "make_dummy_data.py", "dummy_applications.csv"])

from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "8")
         .config("spark.ui.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

ns = {}
exec("from pyspark.sql.functions import *", ns)
exec(open("fraud_engine.py", encoding="utf-8").read(), ns)

r = ns["run"]("example_config.json", spark)
causes = {i["key"]: i["cause"] for i in r["incidents"]}
assert r["report_week"] == "2026-12-07", r["report_week"]
assert causes.get("PRODUCT=CD") == "Likely fraud attack", causes
assert causes.get("PRODUCT=CL") == "Likely underwriting change", causes
assert any(c["segment"] == "PRODUCT=RL" and c["change_week"] == "2026-11-16" for c in r["change_log"]), r["change_log"]
model_steps = [(c["segment"], c["metric"], c["change_week"]) for c in r["change_log"] if c.get("dimension") == "Product x Model"]
assert model_steps == [("PRODUCT=CD | PRODUCT_MODEL=iPhone 18 Pro Max Burgundy", "approval_rate", "2026-11-23")], model_steps
assert not any("nan" in p["segment"] for p in r["psi"]), "no segment for rows without a model"
print("weekly run: OK (incl. the planted change on one phone model, and no noise steps)")

old = ns["run"]("example_config.json", spark, report_week="2026-12-02")
assert old["report_week"] == "2026-11-30" and old["review_mode"], old["report_week"]
print("look-back run: OK")

est = ns["run"]("example_config.json", spark, estimate_only=True)
assert est["seconds"] > 0 and "prepare" in est["plan"] and "investigate" in est["plan"], est
print(f"estimate only: OK (about {est['seconds']:.0f}s)")
