from datetime import date

from .engine import LIQUID_COL, PEER_LEVELS, run_engine
from .evaluation import private_evaluate


def synthetic(spark, rows):
    # Uses default mapping; adapt if you edited configuration above.
    assert not PEER_LEVELS and LIQUID_COL is None
    return spark.createDataFrame(
        rows,
        "shop_id string, customer_id string, loan_id string, disbursement_date string, product_name string, cash_flag int, principal long",
    )


rows = [
    ("S01", "C01", "L001", "2026-12-01", "iPhone 17", 1, 25000000),
    ("S01", "C01", "L002", "2026-12-05", "iPhone 17", 1, 25000000),
    ("S01", "C02", "L003", "2026-12-06", "iPhone 18", 1, 30000000),
    ("S01", "C03", "L004", "2026-12-07", "iPhone 15", 0, 15000000),
    ("S02", "C04", "L005", "2026-12-02", "iPhone 17", 0, 25000000),
    ("S02", "C05", "L006", "2026-12-03", "iPhone 16", 0, 20000000),
    ("S03", "C06", "L007", "2026-12-04", "iPhone 18", 1, 30000000),
]


def smoke(spark):
    out = run_engine(synthetic(spark, rows), date(2026, 12, 10))
    p = out["portfolio"].first()
    assert (
        p.customers == 6
        and p.loans == 7
        and p.principal == 170000000
        and p.direct_principal == 110000000
    )
    a = out["merchant"].filter("shop='S01'").first()
    assert a.n == 3 and a.k == 2 and a.direct_principal == 80000000
    out["cache"].close()
    extra = [
        ("A", "X", "X1", "2026-11-09", "iPhone 17", 1, 25000000),
        ("B", "X", "X2", "2026-11-10", "iPhone 15", None, 15000000),
    ] + [
        ("T", f"Z{i}", f"Z{i}", "2026-12-08", "iPhone 18", 1, 25000000)
        for i in range(8)
    ]
    out2 = run_engine(synthetic(spark, rows + extra), date(2026, 12, 10))
    assert out2["loans"].filter("loan='X2' and associated_only=1").count() == 1
    assert (
        out2["merchant"]
        .filter("shop='T' and action='INVESTIGATE' and direct_principal=200000000")
        .count()
        == 1
    )
    assert out2["merchant"].filter("shop='B' and unknown_rate=1").count() == 1
    out2["cache"].close()
    print("Synthetic checks passed")


def private_evaluation_demo(spark, show=False):
    # Artificial merchant summaries to test the evaluation layer, not a run of detection.
    # All identifiers, amounts, flags and outcomes below are invented.
    day = date(2026, 12, 10)
    cutoff = date(2027, 2, 1)
    mature = date(2027, 1, 20)
    later = date(2027, 2, 10)
    M = 1_000_000
    # D wins rapid priority; B outranks A on breadth within the same exposure band.
    mr = [
        (
            day,
            "A",
            2,
            1,
            2,
            220 * M,
            200 * M,
            0,
            0,
            False,
            0.9,
            40.0,
            "INVESTIGATE",
            True,
            False,
            False,
            False,
        ),
        (
            day,
            "B",
            3,
            3,
            3,
            75 * M,
            75 * M,
            0,
            0,
            False,
            0.9,
            95.0,
            "INVESTIGATE",
            False,
            False,
            False,
            True,
        ),
        (
            day,
            "C",
            2,
            0,
            2,
            25 * M,
            0,
            0,
            0,
            False,
            0.9,
            5.0,
            "MONITOR",
            False,
            False,
            False,
            False,
        ),
        (
            day,
            "D",
            1,
            1,
            1,
            250 * M,
            250 * M,
            250 * M,
            1,
            True,
            0.9,
            85.0,
            "INVESTIGATE",
            True,
            False,
            False,
            True,
        ),
        (
            day,
            "E",
            3,
            1,
            3,
            30 * M,
            10 * M,
            0,
            0,
            False,
            0.9,
            35.0,
            "INVESTIGATE",
            False,
            False,
            True,
            False,
        ),
    ]
    m = spark.createDataFrame(
        mr,
        "as_of_date date,shop string,n long,k long,recent_loans long,principal long,direct_principal long,direct_7d long,exposure_band long,rapid_exposure boolean,evidence_coverage double,robust_score double,action string,exposure_trigger boolean,breadth_trigger boolean,rate_trigger boolean,statistical_trigger boolean",
    )
    raw = [
        ("A", "A1", 200, 1, 1, mature),
        ("A", "A2", 20, 0, 0, mature),
        ("B", "B1", 25, 1, 1, mature),
        ("B", "B2", 25, 1, 1, later),
        ("B", "B3", 25, 1, 0, mature),
        ("C", "C1", 10, 0, 0, mature),
        ("C", "C2", 15, None, None, None),
        ("D", "D1", 250, 1, 1, mature),
        ("E", "E1", 10, 1, 0, mature),
        ("E", "E2", 10, 0, 0, mature),
        ("E", "E3", 10, 0, 1, later),
    ]
    l = spark.createDataFrame(
        [(day, s, i, p * M, j) for s, i, p, j, y, d in raw],
        "as_of_date date,shop string,loan string,amount long,joint int",
    )
    o = spark.createDataFrame(
        [(day, i, y, d) for s, i, p, j, y, d in raw],
        "as_of_date date,loan string,fpd30 int,fpd30_available_date date",
    )
    labels = spark.createDataFrame(
        [
            (day, "A", "CONFIRMED", mature, 200 * M),
            (day, "B", "PENDING", mature, None),
            (day, "C", "CLEARED", mature, None),
            (day, "D", "CONFIRMED", mature, 250 * M),
            (day, "E", "CONFIRMED", later, 10 * M),
        ],
        "as_of_date date,shop string,status string,decision_available_date date,confirmed_principal long",
    )
    ev = private_evaluate(
        m, l, day, cutoff, outcomes=o, labels=labels, capacity=2, thresholds=(80, 90)
    )
    get = lambda f, c: next(
        x for x in ev["rows"] if (x["family"], x["cohort"]) == (f, c)
    )
    p = get("portfolio", "All merchants")
    b = get("capacity", "Exposure baseline")
    v = get("capacity", "V3 all triggers")
    assert p["loans"] == 11 and p["fpd30_mature"] == 8 and p["fpd30_events"] == 3
    assert p["confirmed"] == 2 and p["unresolved"] == 2
    assert b["merchants"] == v["merchants"] == 2 and ev["pair_matched"] == 2
    assert b["fpd30_events"] == v["fpd30_events"] == 2
    assert (
        b["fpd30_event_principal"] == 450 * M and v["fpd30_event_principal"] == 275 * M
    )
    assert get("capacity overlap", "V3 queue only")["loan_principal"] == 75 * M
    assert get("capacity overlap", "Exposure queue only")["loan_principal"] == 220 * M
    assert (
        b["precision_resolved"] == 1
        and v["precision_lower"] == 0.5
        and v["unresolved"] == 1
    )
    assert (
        next(
            x
            for x in ev["joint"]
            if x["trigger_group"] == "All merchants" and x["joint_status"] == "Unknown"
        )["fpd30_mature"]
        == 0
    )
    assert sum(x["loans"] for x in ev["rows"] if x["family"] == "triggers") == 11
    print(
        "Synthetic private evaluation checks passed. Results are invented, not production performance."
    )
    if show:
        from .reports import private_report

        private_report(ev)
    return ev
