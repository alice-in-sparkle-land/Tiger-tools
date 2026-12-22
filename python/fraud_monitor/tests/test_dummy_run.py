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
# score mix heatmap: weekly decile shares per segment; the planted CL approval change shows from 30 Nov
mx = {(m["segment"], m["population"]): m for m in r["psi_matrix"]}
cl = mx[("PRODUCT=CL", "approved")]
assert len(cl["weeks"]) == len(cl["shares"]) == len(cl["psi"]) and cl["weeks"][-1] == r["report_week"]
assert all(sh is None or abs(sum(sh) - 1) < 0.01 for sh in cl["shares"]), "shares add up to 100%"
assert cl["psi"][-1] >= 0.1 and mx[("PRODUCT=CD", "applicants")]["psi"][-1] < 0.1
assert not any("nan" in m["segment"] for m in r["psi_matrix"])
# FPD30 is judged on its latest matured week, not left as "no data" in the report week
f30 = [e for e in r["evaluation"] if e["metric"] == "fpd30_rate" and e["dimension"] == "Product"]
assert f30 and all(e["status"] != "no_data" and e["as_of"] for e in f30), f30
print("weekly run: OK (incl. the planted change on one phone model, and no noise steps)")

# pooled: FPD30 over the last 4 matured weeks finds the high-FPD shop S006
import json as _json
c = _json.load(open("example_config.json"))
for m in c["metrics"]:
    if m["id"] == "fpd30_rate":
        m["pool_weeks"] = 4
c["investigation"]["max_segments"] = 20
pooled = ns["run"](c, spark, out_path=None, history_path=None)
s006 = [e for e in pooled["evaluation"] if e["metric"] == "fpd30_rate" and e["segment"] == "PRODUCT=CD | SHOP_ID=S006"][0]
assert s006["status"] == "red" and s006["as_of"].count("to") == 1, s006
cen = [f for f in pooled["findings"] if f["segment"] == "PRODUCT=CD | REGION=Central"][0]
assert cen.get("drill_weeks") and any(d["column"] == "SHOP_ID" and d["top"][0]["value"] == "S006" for d in cen["drill"]), cen["drill"]
print("pooled FPD30: OK (shop S006 red over 4 weeks, drill-down on the same weeks)")

old = ns["run"]("example_config.json", spark, report_week="2026-12-02")
assert old["report_week"] == "2026-11-30" and old["review_mode"], old["report_week"]
print("look-back run: OK")

est = ns["run"]("example_config.json", spark, estimate_only=True)
assert est["seconds"] > 0 and "prepare" in est["plan"] and "investigate" in est["plan"], est
print(f"estimate only: OK (about {est['seconds']:.0f}s)")
