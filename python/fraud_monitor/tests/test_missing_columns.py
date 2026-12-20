"""A table without district, outstanding, device, FPD60 or employee sanctions.

    python python/fraud_monitor/tests/test_missing_columns.py

1. The example config with only the declared columns left (what the page exports when those rows
   are removed): the engine lists every core problem at once, before Spark reads anything.
2. After fixing those, the run goes through: optional parts that need the missing columns are
   skipped with a note, and the planted cases are still found.
3. Broken configs fail early with a clear message.
"""
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
TOOL = os.path.dirname(HERE)
os.chdir(TOOL)
if not os.path.exists("dummy_applications.csv") or "fpd30_obs" not in open("dummy_applications.csv").readline():
    subprocess.check_call([sys.executable, "make_dummy_data.py", "dummy_applications.csv"])

import pandas as pd
from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "8")
         .config("spark.ui.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
ns = {}
exec("from pyspark.sql.functions import *", ns)
exec(open("fraud_engine.py", encoding="utf-8").read(), ns)
run, check = ns["run"], ns["check_config"]

DECLARED = ["APP_ID", "APP_DATE", "PRODUCT", "CHANNEL", "REGION", "SHOP_ID", "EMPLOYEE_ID", "SCORE", "DECISION",
            "LOAN_AMOUNT", "DOWN_PAYMENT_PCT", "CREDIT_LIMIT", "FPD0", "FPD30", "TRIGGERS", "INV_SENT",
            "INV_SUSPICIOUS", "INV_CONFIRMED", "PHONE", "SHOP_BLOCK_DATE", "SHOP_BLOCK_TYPE", "FPD0_OBS", "FPD30_OBS"]
example = json.load(open("example_config.json", encoding="utf-8"))
real = {a: example["columns"][a] for a in DECLARED}
pdf = pd.read_csv("dummy_applications.csv")[list(real.values())]          # the table has only these columns
sdf = spark.createDataFrame(pdf.astype(object).where(pdf.notna(), None))

# 1. as exported: only the declared rows left, nothing else touched
cfg = json.loads(json.dumps(example))
cfg["columns"] = dict(real)
_, errs, notes = check(cfg)
print("as exported, must fix:", *errs, sep="\n  ")
print("as exported, skipped:", *notes, sep="\n  ")
assert errs and all(("OUTSTANDING" in e) or ("DEVICE_ID" in e) for e in errs), errs
assert any("Employee sanctions" in n for n in notes) and any("DISTRICT" in n for n in notes), notes
try:
    run(cfg, spark, df=sdf)
    raise SystemExit("should have stopped")
except ValueError as e:
    assert str(e).startswith("Config problems"), e
print("1. stops before Spark with the full list: OK")

# 2. fixed: exposure on the loan amount, no shared-device flag
cfg["derived"] = [d for d in cfg["derived"] if d["name"] != "SHARED_DEVICE"]
cfg["metrics"] = [m for m in cfg["metrics"] if m["id"] not in ("shared_device_n", "shared_device_rate")]
for m in cfg["metrics"]:
    if m.get("column") == "OUTSTANDING":
        m["column"] = "LOAN_AMOUNT"
cfg["investigation"]["fraud_signal_metrics"] = [x for x in cfg["investigation"]["fraud_signal_metrics"] if x != "shared_device_rate"]
_, errs, notes = check(cfg)
assert not errs, errs
r = run(cfg, spark, df=sdf)
causes = {i["key"]: i["cause"] for i in r["incidents"]}
print("incidents:", causes)
assert causes.get("PRODUCT=CD") == "Likely fraud attack", causes
assert causes.get("PRODUCT=CL") == "Likely underwriting change", causes
assert [a["name"] for a in r["actions"]] == ["Shop blocks"], [a["name"] for a in r["actions"]]
assert not r["actions"][0]["displacement"], "neighbour check should be off without DISTRICT"
assert all(d["column"] not in ("DISTRICT",) for i in r["incidents"] for d in i["drill"])
assert r["config_summary"]["skipped"], "notes should be kept in the results"
print("2. runs, optional parts skipped, ring and underwriting change found: OK")

# 3. broken configs fail early and clearly
def fails(change, expect):
    c = json.loads(json.dumps(cfg)); change(c)
    errs = check(c)[1]
    assert any(expect in e for e in errs), (expect, errs)
fails(lambda c: c["time"].update(date_column="NOPE"), "Time: date column")
fails(lambda c: c["filters"].append({"column": "DISTRICT", "op": "eq", "values": ["D01"]}), "Filter: column 'DISTRICT'")
fails(lambda c: c["dimensions"].append({"name": "By district", "columns": ["PRODUCT", "DISTRICT"]}), "Segment 'By district'")
fails(lambda c: c["metrics"].append({"id": "x", "agg": "ratio", "numerator": "apps", "denominator": "gone"}), "denominator 'gone'")
fails(lambda c: c["triggers"].update(column="NOPE"), "Triggers: list column")
fails(lambda c: c["derived"].append({"name": "D", "type": "days_between", "start": "APP_DATE", "end": "NOPE"}), "Derived D")
c = json.loads(json.dumps(cfg)); c["columns"]["DISTRICT"] = ""          # empty mapping nobody uses
c["investigation"]["drill_columns"] = [x for x in c["investigation"]["drill_columns"] if x != "DISTRICT"]
c["actions"][0].pop("neighbor_column", None)
assert not check(c)[1], check(c)[1]
c = json.loads(json.dumps(cfg)); c["columns"]["LOAN_AMOUNT"] = "Loan_Amt"  # wrong case
try:
    run(c, spark, df=sdf); raise SystemExit("should have stopped")
except ValueError as e:
    assert "did you mean 'loan_amt'" in str(e), e
print("3. broken configs fail early with a clear message: OK")
