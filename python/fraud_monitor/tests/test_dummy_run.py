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

import json
_json0 = json.load(open("example_config.json", encoding="utf-8"))
r = ns["run"]("example_config.json", spark)
causes = {i["key"]: i["cause"] for i in r["incidents"]}
assert r["report_week"] == "2026-12-07", r["report_week"]
assert causes.get("PRODUCT=CD") == "Likely fraud attack", causes
assert causes.get("PRODUCT=CL") == "Likely underwriting change", causes
assert any(c["segment"] == "PRODUCT=RL" and c["change_week"] == "2026-11-16" for c in r["change_log"]), r["change_log"]
# a change dated after the affected applications is not their cause: RL's FPD0 rises from 12 Oct
# (applications up to 8 Nov), its limit was relaxed on 16 Nov
inc = {i["key"]: i for i in r["incidents"]}
rl = inc["PRODUCT=RL"]
assert rl["cause"].startswith("Unclear: the rise started before"), rl["cause"]
assert rl["timing"]["from"] == "2026-10-12" and {c["week"] for c in rl["timing"]["later_changes"]} == {"2026-11-16"}, rl["timing"]
assert rl["evidence"]["too_late"] and not rl["evidence"]["strategy"] and not rl["evidence"]["terms_moved"], rl["evidence"]
# ranked by the amount at risk above a usual week; the ring's shop holds most of it
extra = [i["exposure_extra"] for i in r["incidents"]]
assert extra == sorted(extra, reverse=True) and "expected_loss" not in rl, extra
cd = inc["PRODUCT=CD"]
assert cd["exposure_extra"] == cd["exposure"] - cd["exposure_base"] > 0
shop = [d for d in cd["drill"] if d["column"] == "SHOP_ID"][0]["top"][0]
s017 = [e for e in r["evaluation"] if e["segment"] == "PRODUCT=CD | SHOP_ID=S017" and e["metric"] == "exposure_at_risk"][0]
assert shop["value"] == "S017" and shop["exposure"] == s017["value"] and abs(shop["exposure_base"] - s017["baseline"]) < 1, shop
# proof: linked applications, counted here straight from the dummy file
import pandas as _pd
raw = _pd.read_csv("dummy_applications.csv", low_memory=False)
cc = _json0["columns"]
wk = raw[(raw[cc["PRODUCT"]] == "CD") & (raw[cc["APP_DATE"]] >= "2026-12-07")]
size = lambda c: wk.groupby(cc[c])[cc["APP_ID"]].transform("count").reindex(wk.index).fillna(0)
lk = wk[(size("PHONE") >= 3) | (size("DEVICE_ID") >= 3)]
sent = lk[lk[cc["INV_SENT"]] == 1]
bad = sent[(sent[cc["INV_SUSPICIOUS"]] == 1) | (sent[cc["INV_CONFIRMED"]] == 1)]
assert (cd["linked"]["applications"], cd["linked"]["sent"], cd["linked"]["fraud"]) == (len(lk), len(sent), len(bad)), (cd["linked"], len(lk), len(sent), len(bad))
assert {(x["value"], x["applications"]) for x in cd["linked"]["entities"]} == {("S017", len(lk)), ("E0170", len(lk))}, cd["linked"]
# actions split by product: only CD has shops
blk = r["actions"][0]
assert set(blk["summary_by_segment"]) == {"PRODUCT=CD"} and blk["summary_by_segment"]["PRODUCT=CD"] == blk["summary"], blk
print("cause timing, amount at risk, linked applications, actions by product: OK")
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
# FPD0: judged on the latest week with 90% of approved loans observed (dummy: FPD0 known after 35 days)
assert r["observed_weeks"]["fpd0_rate"]["week"] == "2026-11-02", r["observed_weeks"]
# same mechanism for FPD30 / FPD60 (dummy: known after 45 / 75 days)
assert r["observed_weeks"]["fpd30_rate"]["week"] == "2026-10-19" and r["observed_weeks"]["fpd60_rate"]["week"] == "2026-09-21", r["observed_weeks"]
ev0 = {(e["segment"]): e for e in r["evaluation"] if e["metric"] == "fpd0_rate"}
assert ev0["PRODUCT=CD"]["as_of"].startswith("2026-11-02")
# planted 7: RL rising every week; planted 6: CL Online stepped up then flat -> above usual level, not rising
assert any("rising 4 weeks" in x for x in ev0["PRODUCT=RL"]["reasons"]) and ev0["PRODUCT=RL"]["status"] == "red"
cl_on = ev0["PRODUCT=CL | CHANNEL=Online"]
assert cl_on["status"] in ("amber", "red") and any("usual level" in x for x in cl_on["reasons"]), cl_on
assert not any("rising" in x for x in cl_on["reasons"]) and cl_on["level"]["status"] in ("amber", "red")
print("FPD0 observed week, rising and usual level: OK")
print("weekly run: OK (incl. the planted change on one phone model, and no noise steps)")

# pooled: FPD30 over the last 4 matured weeks finds the high-FPD shop S006
import json as _json
c = _json.load(open("example_config.json"))
for m in c["metrics"]:
    if m["id"] == "fpd30_rate":
        m["pool_weeks"] = 4
c["investigation"]["max_segments"] = 20
import tempfile
cases_file = os.path.join(tempfile.mkdtemp(), "cases_RESTRICTED.json")
# also: a big segment level is trimmed (here anything over 5 shops), red / amber and incident segments stay
c["report"]["big_level_segments"] = 5
c["report"]["keep_biggest"] = 2
res_file = os.path.join(os.path.dirname(cases_file), "results.json")
det_file = os.path.join(os.path.dirname(cases_file), "details.csv")
pooled = ns["run"](c, spark, out_path=res_file, history_path=None, cases_path=cases_file, details_path=det_file)
s006 = [e for e in pooled["evaluation"] if e["metric"] == "fpd30_rate" and e["segment"] == "PRODUCT=CD | SHOP_ID=S006"][0]
assert s006["status"] == "red" and s006["as_of"].count("to") == 1, s006
cen = [f for f in pooled["findings"] if f["segment"] == "PRODUCT=CD | REGION=Central"][0]
assert cen.get("drill_weeks") and any(d["column"] == "SHOP_ID" and d["top"][0]["value"] == "S006" for d in cen["drill"]), cen["drill"]
print("pooled FPD30: OK (shop S006 red over 4 weeks, drill-down on the same weeks)")

# case export: the ring's applications with their reasons, in a separate file; counts on the incident
cases = _json.load(open(cases_file))
cd = cases["incidents"]["PRODUCT=CD"]
assert cases["kind"] == "fraud_monitor_cases" and cases["columns"][:4] == ["INCIDENT", "PRIORITY", "REASON", "APP_ID"]
assert sum(1 for x in cd if x["SHOP_ID"] == "S017") >= 50 and all(x["REASON"] for x in cd)
assert not any("REGION" in x["REASON"] or "CHANNEL" in x["REASON"] for x in cd), "only shops, staff, shared ids, triggers"
inc_cd = [i for i in pooled["incidents"] if i["key"] == "PRODUCT=CD"][0]
assert inc_cd["case_rows"]["rows"] == len(cd) <= 500
# priority: 1 linked and not investigated, 2 trigger only, 3 same shop / employee only, Done = investigated
for x in cd:
    want = ("Done" if x["INV_SENT"] or x["INV_SUSPICIOUS"] or x["INV_CONFIRMED"] else
            "1" if "shared by" in x["REASON"] else "2" if "trigger" in x["REASON"] else "3")
    assert x["PRIORITY"] == want, x
assert [x["PRIORITY"] for x in cd] == sorted(x["PRIORITY"] for x in cd), "priority order"
assert sum(inc_cd["case_rows"]["priority"].values()) == inc_cd["case_rows"]["total"]
print("case export: OK")

# results file size: compact format, trimmed big level, everything in the details file
fj = _json.load(open(res_file))
assert fj["format"] == 2 and set(fj["evaluation"]) == {"columns", "rows"} and set(fj["trends"]) == {"weeks", "series"}
shop_lo = [x for x in fj["left_out"] if x["dimension"] == "Product x Shop"]
assert shop_lo and shop_lo[0]["segments"] > 0, fj["left_out"]
kept_shops = {e["segment"] for e in pooled["evaluation"] if e["dimension"] == "Product x Shop"}
assert "PRODUCT=CD | SHOP_ID=S006" in kept_shops, "red segments are never trimmed"
import pandas as _pd
det = _pd.read_csv(det_file, low_memory=False)
assert det[det["dimension"] == "Product x Shop"]["segment"].nunique() == len(kept_shops) + shop_lo[0]["segments"]
print("results size: OK (compact file, big level trimmed, details file complete)")

old = ns["run"]("example_config.json", spark, report_week="2026-12-02")
assert old["report_week"] == "2026-11-30" and old["review_mode"], old["report_week"]
print("look-back run: OK")

est = ns["run"]("example_config.json", spark, estimate_only=True)
assert est["seconds"] > 0 and "prepare" in est["plan"] and "investigate" in est["plan"], est
print(f"estimate only: OK (about {est['seconds']:.0f}s)")
