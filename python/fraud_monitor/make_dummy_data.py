"""
make_dummy_data.py - builds a made-up application-level table to try the tool.

26 weeks (15 Jun to 13 Dec 2026), three products, one row per application.
FPD0 is only known 35 days after the application (FPD30 after 45, FPD60 after 75).
Planted on purpose so you can see the tool pick them up:
  1. A fraud ring at consumer durable shop S017 from 3 Dec:
     shared phones and devices, high FPD0, triggers T03 and T07 firing.
  2. An unannounced underwriting relax on cash loan from 30 Nov:
     low-score approvals jump, FPD0 rises a couple of weeks later.
  3. A revolving loan limit relax from 16 Nov: more customers at the maximum limit.
  4. One phone model, "iPhone 18 Pro Max Burgundy", approved more easily from 23 Nov
     (consumer durable only): an underwriting change on one model, not the whole product.
  5. Past actions: shop S005 fully blocked on 19 Oct (fraud stops, some moves to
     neighbour S006), shop S011 blocked at random 50% on 9 Nov, employee E0050
     given a yellow card.
  6. Cash loan Online: FPD0 creeps up from 5 Oct for 4 weeks, then stays high
     (caught by "above its usual level", not by the weekly check).
  7. Revolving loan: FPD0 rises every week from 12 Oct (caught by "rising").

All names, codes and numbers are invented.
"""
import sys
from datetime import date, timedelta

import numpy as np
import pandas as pd

rng = np.random.default_rng(7)
MODELS = ["iPhone 18 Pro Max", "iPhone 18 Pro Max Burgundy", "Galaxy S27", "Other phone", "Laptop", "TV"]
MODEL_P = [0.12, 0.10, 0.13, 0.25, 0.2, 0.2]
START = date(2026, 6, 15)
WEEKS = 26
rows = []
app_no = 0

shops_cd = [f"S{n:03d}" for n in range(1, 31)]
district_of = {s: f"D{(i // 5) + 1:02d}" for i, s in enumerate(shops_cd)}
emps_of = {s: [f"E{int(s[1:]) * 10 + k:04d}" for k in range(3)] for s in shops_cd}
regions = ["North", "Central", "South"]
region_of_district = {d: regions[i % 3] for i, d in enumerate(sorted(set(district_of.values())))}

def triggers_for(fraud, base_rate=0.04):
    names = []
    if fraud:
        if rng.random() < 0.7:
            names.append("T03_SHARED_PHONE")
        if rng.random() < 0.5:
            names.append("T07_FAST_PAYOUT")
        if rng.random() < 0.3:
            names.append("T01_ADDRESS_MISMATCH")
    else:
        if rng.random() < base_rate:
            names.append(rng.choice(["T01_ADDRESS_MISMATCH", "T02_INCOME_JUMP", "T05_NIGHT_APPLY"]))
    return names

def add(day, product, channel, district, shop, emp, score, approved, amount, dp, limit,
        fraud, phone=None, device=None, model=None, fpd0_extra=0.0):
    global app_no
    app_no += 1
    p_fpd0 = 0.65 if fraud else max(0.004, 0.09 - score / 1000 * 0.1) + fpd0_extra
    age = (date(2026, 12, 13) - day).days
    fpd0 = int(approved and rng.random() < p_fpd0) if age >= 35 else None
    fpd30 = (int(fpd0 and rng.random() < 0.75) if age >= 45 else None) if approved else None
    fpd60 = (int(fpd30 and rng.random() < 0.8) if (fpd30 is not None and age >= 75) else None) if approved else None
    trg = triggers_for(fraud) if approved else []
    sent = int(bool(trg) and rng.random() < 0.55)
    susp = int(sent and (fraud and rng.random() < 0.8 or (not fraud and rng.random() < 0.1)))
    conf = int(susp and rng.random() < 0.45)
    rows.append({
        "app_id": f"A{app_no:07d}", "app_dt": day.isoformat(), "prod_cd": product, "channel": channel,
        "region": region_of_district.get(district, "South"), "district": district, "shop_cd": shop, "emp_cd": emp,
        "score": int(score), "decision": "APPROVED" if approved else "REJECTED",
        "loan_amt": round(amount, -5), "dp_pct": dp, "credit_limit": limit,
        "outstanding": round(amount * (0.95 if approved else 0), -4),
        "fpd0": fpd0 if approved else None, "fpd30": fpd30, "fpd60": fpd60,
        "trg_list": ",".join(trg), "inv_sent": sent, "inv_suspicious": susp, "inv_confirmed": conf,
        "goods_model": model,
        "phone": phone or f"09{rng.integers(10**7, 10**8)}", "device_id": device or f"DV{rng.integers(10**8, 10**9)}",
    })

for w in range(WEEKS):
    wk = START + timedelta(weeks=w)
    for d in range(7):
        day = wk + timedelta(days=d)
        # ---------------- consumer durable ----------------
        for _ in range(rng.poisson(210)):
            shop = rng.choice(shops_cd)
            if shop == "S005" and day >= date(2026, 10, 19):
                continue                       # fully blocked
            score = rng.normal(600, 70)
            model = str(rng.choice(MODELS, p=MODEL_P))
            # planted: approval relaxed for one phone model only, from 23 Nov
            relax_model = model == "iPhone 18 Pro Max Burgundy" and day >= date(2026, 11, 23)
            cut = 460 if relax_model else 520
            approved = score > cut and rng.random() < (0.95 if relax_model else 0.85)
            fraud = False
            if shop == "S005" and day < date(2026, 10, 19) and rng.random() < 0.25:
                fraud, approved = True, True
            if shop == "S011" and day >= date(2026, 11, 9) and rng.random() < 0.5:
                approved = False               # random 50% block
            dp = float(rng.choice([0.1, 0.2, 0.3, 0.4], p=[0.25, 0.35, 0.25, 0.15]))
            add(day, "CD", "Shop", district_of[shop], shop, rng.choice(emps_of[shop]), score, approved,
                rng.normal(12e6, 3e6), dp, None, fraud, model=model)
        # displacement: S005's fraud moves to neighbour S006 after the block
        if day >= date(2026, 10, 19):
            for _ in range(rng.poisson(4)):
                add(day, "CD", "Shop", "D02", "S006", "E0060", rng.normal(560, 40), True, rng.normal(14e6, 2e6), 0.1, None, True)
        # the planted ring at S017 from 3 Dec
        if day >= date(2026, 12, 3):
            ring_phones = [f"0977{n:06d}" for n in range(8)]
            ring_devices = [f"DVRING{n}" for n in range(4)]
            for _ in range(rng.poisson(9)):
                add(day, "CD", "Shop", district_of["S017"], "S017", "E0170", rng.normal(580, 30), True,
                    rng.normal(18e6, 2e6), 0.1, None, True, rng.choice(ring_phones), rng.choice(ring_devices))
        # ---------------- cash loan ----------------
        relaxed = day >= date(2026, 11, 30)
        for _ in range(rng.poisson(170)):
            score = rng.normal(590, 80)
            cut = 520 if relaxed else 575
            approved = score > cut and rng.random() < 0.9
            ch = rng.choice(["Online", "Branch"], p=[0.6, 0.4])
            # planted 6: CL Online FPD0 creeps up for 4 weeks from 5 Oct, then stays there
            wk_in = (day - date(2026, 10, 5)).days // 7
            extra = 0.006 * min(4, wk_in + 1) if (ch == "Online" and wk_in >= 0) else 0.0
            add(day, "CL", ch, rng.choice(sorted(set(district_of.values()))),
                None, None, score, approved, rng.normal(25e6, 8e6), None, None, False, fpd0_extra=extra)
        # ---------------- revolving ----------------
        limit_relax = day >= date(2026, 11, 16)
        for _ in range(rng.poisson(85)):
            score = rng.normal(620, 60)
            approved = score > 560 and rng.random() < 0.8
            p_max = 0.35 if limit_relax else 0.12
            limit = 50e6 if rng.random() < p_max else float(rng.choice([10e6, 20e6, 30e6]))
            # planted 7: RL FPD0 rises every week from 12 Oct
            wk_rl = (day - date(2026, 10, 12)).days // 7
            add(day, "RL", rng.choice(["Online", "Branch"]), rng.choice(sorted(set(district_of.values()))), None, None,
                score, approved, limit * 0.4, None, limit, False, fpd0_extra=0.02 * (wk_rl + 1) if wk_rl >= 0 else 0.0)

df = pd.DataFrame(rows)
# actions folded onto every application of the shop / employee, as in the real table
df["shop_block_dt"] = df["shop_cd"].map({"S005": "2026-10-19", "S011": "2026-11-09"})
df["shop_block_type"] = df["shop_cd"].map({"S005": "FULL", "S011": "RANDOM_50"})
df["blacklist_flag"] = df["phone"].isin([]).astype(int)
df["emp_sanction"] = df["emp_cd"].map({"E0050": "YELLOW_CARD"})
df["emp_sanction_dt"] = df["emp_cd"].map({"E0050": "2026-10-19"})
df["acct_blocked"] = 0
# observation flags: 1 when the outcome can already be seen (approved, and old enough for FPD0 / FPD30 / FPD60)
df["fpd0_obs"] = df["fpd0"].notna().astype(int)
df["fpd30_obs"] = df["fpd30"].notna().astype(int)
df["fpd60_obs"] = df["fpd60"].notna().astype(int)
out = sys.argv[1] if len(sys.argv) > 1 else "dummy_applications.csv"
df.to_csv(out, index=False)
print(f"{len(df):,} rows written to {out}")
