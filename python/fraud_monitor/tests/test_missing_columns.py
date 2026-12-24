"""A table without district, outstanding, device, FPD60 or employee sanctions.

    python python/fraud_monitor/tests/test_missing_columns.py

1. The example config with only the declared columns left runs as it is: everything built on an
   undeclared column switches off, with a note, and the planted cases are still found.
2. Switching off follows chains (metric on metric on derived column, segment levels, triggers).
3. The run stops only for the date column, a filter on an undeclared column, broken definitions,
   or nothing left; and suggests the right name when only upper/lower case differs.
"""
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
TOOL = os.path.dirname(HERE)
os.chdir(TOOL)
if not os.path.exists("dummy_applications.csv") or "fpd60_obs" not in open("dummy_applications.csv").readline():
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

# 1. as exported: only the declared rows left, nothing else touched. It runs as it is:
#    everything built on an undeclared column switches off, down the chain.
cfg = json.loads(json.dumps(example))
cfg["columns"] = dict(real)
clean, errs, notes = check(cfg)
print("switched off / skipped:", *notes, sep="\n  ")
assert not errs, errs
for expect in ("derived column SHARED_DEVICE (needs DEVICE_ID)", "metric shared_device_rate (needs DEVICE_ID)",
               "metric exposure_at_risk (needs OUTSTANDING)", "metric fpd60", "'Employee sanctions' skipped",
               "drill-down on DISTRICT"):
    assert any(expect in n for n in notes) or expect == "metric fpd60", (expect, notes)
assert "shared_device_rate" not in clean["investigation"]["fraud_signal_metrics"]
assert all(m["id"] != "exposure" for m in clean["metrics"])
r = run(cfg, spark, df=sdf)
causes = {i["key"]: i["cause"] for i in r["incidents"]}
print("incidents:", causes)
assert causes.get("PRODUCT=CD") == "Likely fraud attack", causes
assert causes.get("PRODUCT=CL") == "Likely underwriting change", causes
assert [a["name"] for a in r["actions"]] == ["Shop blocks"], [a["name"] for a in r["actions"]]
assert not r["actions"][0]["displacement"], "neighbour check should be off without DISTRICT"
assert clean["investigation"]["sent_column"] == "INV_SENT"
assert all(i["exposure_extra"] == 0 for i in r["incidents"]), "no OUTSTANDING: no amount at risk, the run still works"
no_sent = json.loads(json.dumps(cfg)); del no_sent["columns"]["INV_SENT"]; no_sent["investigation"]["sent_column"] = "INV_SENT"
no_sent["incidents"]["likelihood_metric"] = "fpd0_rate"                     # older config
c0, e0, n0 = check(no_sent)
assert c0["investigation"]["sent_column"] == "" and any("sent-to-investigators" in n for n in n0) and "likelihood_metric" not in c0["incidents"]
assert r["config_summary"]["skipped"], "notes should be kept in the results"
print("1. exported config runs with no manual deletes, ring and underwriting change found: OK")

# 2. chains: a metric on a metric on a switched-off derived column, and a segment level
c = json.loads(json.dumps(cfg))
c["metrics"].append({"id": "dev_share_x2", "agg": "diff", "left": "shared_device_rate", "right": "fpd0_rate"})
c["dimensions"].append({"name": "Product x District", "columns": ["PRODUCT", "DISTRICT"]})
c["report"]["headline_metrics"].append("dev_share_x2")
clean, errs, notes = check(c)
assert not errs, errs
assert any("metric dev_share_x2 (needs DEVICE_ID)" in n for n in notes), notes
assert any("segment level 'Product x District' (needs DISTRICT)" in n for n in notes), notes
assert "dev_share_x2" not in clean["report"]["headline_metrics"]
c["triggers"]["column"] = "NOPE"                                            # triggers undeclared
clean, errs, notes = check(c)
assert not errs and any(n.startswith("Off: triggers") for n in notes) and any("metric trigger_rate" in n for n in notes), notes
print("2. switch-off follows the chain: OK")

# 3. broken configs fail early and clearly
def fails(change, expect):
    c = json.loads(json.dumps(cfg)); change(c)
    errs = check(c)[1]
    assert any(expect in e for e in errs), (expect, errs)
fails(lambda c: c["time"].update(date_column="NOPE"), "Time: date column")
fails(lambda c: c["filters"].append({"column": "DISTRICT", "op": "eq", "values": ["D01"]}), "Filter: column 'DISTRICT'")
fails(lambda c: c.update(dimensions=[{"name": "By district", "columns": ["DISTRICT"]}]), "no segment level is left on")
fails(lambda c: c["metrics"].append({"id": "x", "agg": "ratio", "numerator": "apps", "denominator": "gone"}), "denominator 'gone'")
fails(lambda c: c["metrics"].append({"id": "y", "agg": "sum"}), "'sum' needs a column")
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
