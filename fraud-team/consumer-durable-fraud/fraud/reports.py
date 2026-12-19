# Reporting only: all large aggregations remain in Spark.
from html import escape

from IPython.display import HTML, display
from pyspark.sql import functions as F

from .engine import RECENT, TOP_K, TRIGGERS
from .evaluation import assert_unique


def report_table(title, frame, limit=50):
    rows = frame.take(limit + 1)
    cols = frame.columns

    def fmt(v):
        if v is None:
            return "Unavailable"
        if isinstance(v, float):
            return f"{v:,.4f}"
        return str(v)

    body = "".join(
        "<tr>"
        + "".join(
            '<td style="padding:6px;border-bottom:1px solid #aaa">'
            + escape(fmt(r[c]))
            + "</td>"
            for c in cols
        )
        + "</tr>"
        for r in rows[:limit]
    )
    display(
        HTML(
            "<h3>"
            + escape(title)
            + '</h3><div style="overflow:auto"><table><thead><tr>'
            + "".join('<th style="padding:6px">' + escape(c) + "</th>" for c in cols)
            + "</tr></thead><tbody>"
            + body
            + "</tbody></table></div>"
            + ("Showing first " + str(limit) + " rows" if len(rows) > limit else "")
        )
    )


def count_if(c):
    return F.sum(F.when(c, 1).otherwise(0))


def grouped_merchants(m, keys):
    return m.groupBy(*keys).agg(
        F.count("*").alias("merchants"),
        F.sum("recent_loans").alias("loans"),
        F.sum("principal").alias("principal"),
        F.sum("direct_principal").alias("direct_principal"),
        F.sum("associated_principal").alias("associated_only_principal"),
    )


def report_group(m):
    other = (
        F.col("breadth_trigger") | F.col("rate_trigger") | F.col("statistical_trigger")
    )
    return m.withColumn(
        "trigger_group",
        F.when(F.col("exposure_trigger") & other, "Both")
        .when(F.col("exposure_trigger"), "Exposure only")
        .when(other, "Other only")
        .otherwise("Neither"),
    )


def bar_report(title, rows, label, value):
    mx = max([float(r[value] or 0) for r in rows] + [1])
    html = "<h3>" + escape(title) + "</h3>"
    for r in rows:
        v = float(r[value] or 0)
        html += f'<div style="margin:8px 0">{escape(str(r[label]))}: {v:,.0f}<div style="background:#527ca5;height:14px;width:{100 * v / mx:.2f}%"></div></div>'
    display(HTML(html))


def report_workbench(result):
    m = result["merchant"]
    g = report_group(m)
    report_table(
        "Recent portfolio (unique customers across shops)", result["portfolio"]
    )
    report_table(
        "Action summary — principal is exposure, not loss",
        grouped_merchants(m, ["action"]).orderBy("action"),
    )
    t = m.agg(
        *[
            count_if(F.col(c)).alias(c)
            for c in TRIGGERS + ["rapid_exposure", "quality_review"]
        ]
    ).first()
    bar_report(
        "Trigger counts (overlapping; rapid and quality are separate flags)",
        [{"trigger": c, "count": t[c]} for c in t.asDict()],
        "trigger",
        "count",
    )
    groups = grouped_merchants(g, ["trigger_group"]).orderBy("trigger_group")
    report_table("Mutually exclusive trigger populations", groups)
    report_table(
        "Evidence coverage",
        m.agg(
            F.count("*").alias("merchants"),
            F.count("peer_rate").alias("peer_available"),
            F.count("robust_score").alias("score_available"),
            F.avg("evidence_coverage").alias("mean_weight_coverage"),
            F.avg("unknown_rate").alias("mean_shop_unknown_rate"),
        ),
    )
    bins = (
        m.withColumn(
            "score_band",
            F.when(F.col("robust_score").isNull(), "Unavailable").otherwise(
                (F.floor(F.least(F.col("robust_score"), F.lit(99.999)) / 10) * 10)
                .cast("int")
                .cast("string")
            ),
        )
        .groupBy("score_band")
        .count()
        .orderBy("score_band")
    )
    bar_report(
        "Score bands (lower bound, 90 includes 100)",
        bins.collect(),
        "score_band",
        "count",
    )
    thresholds = [60, 70, 80, 90]
    fixed = F.col("exposure_trigger") | F.col("breadth_trigger") | F.col("rate_trigger")
    a = m.agg(
        *[
            expr
            for t in thresholds
            for expr in (
                count_if(
                    fixed | F.coalesce(F.col("robust_score") >= t, F.lit(False))
                ).alias(f"n{t}"),
                F.sum(
                    F.when(
                        fixed | F.coalesce(F.col("robust_score") >= t, F.lit(False)),
                        F.col("direct_principal"),
                    ).otherwise(0)
                ).alias(f"p{t}"),
            )
        ]
    ).first()
    display(
        HTML(
            "<h3>Threshold sensitivity — same snapshot, not outcome validation</h3><table><tr><th>Threshold</th><th>Eligible merchants</th><th>Direct principal</th></tr>"
            + "".join(
                f"<tr><td>{t}</td><td>{a[f'n{t}'] or 0:,}</td><td>{a[f'p{t}'] or 0:,.0f}</td></tr>"
                for t in thresholds
            )
            + "</table>"
        )
    )
    report_table(
        "Top investigation queue — explicit reasons",
        result["top"]
        .select(
            "priority",
            "shop",
            "n",
            "k",
            "raw_rate",
            "direct_principal",
            "direct_7d",
            "robust_score",
            *TRIGGERS,
            "rapid_exposure",
            "quality_review",
        )
        .orderBy("priority"),
        TOP_K,
    )
    s = m.agg(
        F.count("*").alias("total"),
        count_if(F.col("action") == "INVESTIGATE").alias("selected"),
        count_if(F.col("action") == "INVESTIGATE").alias("eligible"),
        F.sum(
            F.when(
                F.col("action") == "INVESTIGATE", F.col("direct_principal")
            ).otherwise(0)
        ).alias("exposure"),
        count_if((F.col("action") == "INVESTIGATE") & ~F.col("exposure_trigger")).alias(
            "additional"
        ),
    ).first()
    display(
        HTML(
            f"<h3>Management summary</h3><p>{s.selected or 0:,} of {s.total:,} recent merchants qualify for investigation; {s.additional or 0:,} are outside the exposure trigger. Selected direct suspicious principal: VND {s.exposure or 0:,.0f}. Top-K display is not the full eligible queue. No confirmed fraud or preventable loss is inferred.</p>"
        )
    )


def merchant_profile(result, shop):
    m = result["merchant"].filter(F.col("shop") == shop)
    report_table(
        "Merchant profile — rates are fractions",
        m.select(
            "shop",
            "action",
            "n",
            "k",
            "raw_rate",
            "peer_rate",
            "historical_change",
            "enhanced_rate",
            "volume_ratio",
            "direct_principal",
            "direct_7d",
            "associated_principal",
            "robust_score",
            "evidence_coverage",
            *TRIGGERS,
            "rapid_exposure",
            "quality_review",
        ),
        1,
    )
    report_table(
        "Daily direct exposure",
        result["loans"]
        .filter(F.col("shop") == shop)
        .groupBy("date")
        .agg(F.sum(F.col("direct") * F.col("amount")).alias("direct_principal"))
        .orderBy("date"),
        RECENT,
    )


def report_outcomes(result, outcomes, cutoff):
    # One snapshot only; outcome contract is identical to evaluate_fpd.
    keys = ["as_of_date", "loan"]
    assert_unique(outcomes, keys)
    g = report_group(result["merchant"]).select("as_of_date", "shop", "trigger_group")
    j = (
        result["loans"]
        .join(g, ["as_of_date", "shop"])
        .join(outcomes.select(*keys, "fpd30", "fpd30_available_date"), keys, "left")
        .filter(F.col("as_of_date") < F.lit(cutoff))
    )
    valid = F.col("fpd30").isin(0, 1) & (F.col("fpd30_available_date") < F.lit(cutoff))
    bad = valid & (F.col("fpd30") == 1)
    a = j.groupBy("trigger_group", "direct").agg(
        F.count("*").alias("loans"),
        count_if(valid).alias("eligible"),
        count_if(bad).alias("fpd30_events"),
        F.sum(F.when(valid, F.col("amount")).otherwise(0)).alias("eligible_principal"),
        F.sum(F.when(bad, F.col("amount")).otherwise(0)).alias("fpd30_principal"),
    )
    a = a.withColumn(
        "fpd30_rate",
        F.when(F.col("eligible") > 0, F.col("fpd30_events") / F.col("eligible")),
    )
    report_table(
        "FPD30 by merchant trigger population and direct loan flag",
        a.orderBy("trigger_group", "direct"),
    )


def preventable_loss_scenario(
    future_principal, net_loss_rate, intervention_effectiveness
):
    if (
        future_principal < 0
        or not 0 <= net_loss_rate <= 1
        or not 0 <= intervention_effectiveness <= 1
    ):
        raise ValueError("Invalid scenario assumptions")
    print(
        f"Illustrative preventable loss: VND {future_principal * net_loss_rate * intervention_effectiveness:,.0f}; not a validated forecast"
    )


def _ev_fmt(v, kind):
    if v is None:
        return "—"
    if kind == "pct":
        return f"{v:.2%}"
    if kind == "money":
        return f"{float(v) / 1e6:,.2f}"
    if kind == "lift":
        return f"{v:.2f}×"
    if kind == "num":
        return f"{v:,}"
    return str(v)


def _ev_table(title, rows, columns, note=""):
    # Each table is bounded by configured strategy/group count, not by portfolio size.
    html = "<h3>" + escape(title) + "</h3>"
    if note:
        html += '<p style="font-size:13px">' + escape(note) + "</p>"
    html += '<div style="overflow-x:auto"><table style="border-collapse:collapse;font-size:13px;white-space:nowrap"><thead><tr>'
    for key, label, kind in columns:
        html += (
            '<th style="text-align:left;padding:8px;border-bottom:2px solid #8795a4">'
            + escape(label)
            + "</th>"
        )
    html += "</tr></thead><tbody>"
    for x in rows:
        html += (
            "<tr>"
            + "".join(
                '<td style="padding:7px;border-bottom:1px solid #c8d0d8">'
                + escape(_ev_fmt(x.get(key), kind))
                + "</td>"
                for key, label, kind in columns
            )
            + "</tr>"
        )
    display(HTML(html + "</tbody></table></div>"))


def private_report(ev):
    """Display internal-only aggregate results; no saving or network transfer."""
    rows = ev["rows"]
    total = next(x for x in rows if x["family"] == "portfolio")

    def fam(f):
        return [x for x in rows if x["family"] == f]

    def rec(f, n):
        return next(x for x in rows if (x["family"], x["cohort"]) == (f, n))

    cap = ev["capacity"]
    names = ["Exposure baseline", "Score only", "V3 all triggers"]
    main = [rec("capacity", n) for n in names]
    b, v = main[0], main[2]
    added = rec("capacity overlap", "V3 queue only")
    dropped = rec("capacity overlap", "Exposure queue only")
    display(
        HTML(
            f"<h2>Private performance dashboard</h2><p><b>Report date:</b> {escape(ev['report_date'])} (exclusive) &nbsp; <b>Outcome cutoff:</b> {escape(ev['evaluation_cutoff'])} (exclusive)</p>"
            f"<p>{total['merchants']:,} active merchants · {total['loans']:,} recent loans · VND {float(total['loan_principal']) / 1e9:,.3f}B principal. Capacity ceiling: {cap:,} merchant reviews per snapshot.</p>"
            "<p>All figures are local and confidential. Exposure is original principal, not a loss estimate. Save/share only under company policy; notebook outputs may contain sensitive aggregates.</p>"
        )
    )
    pop = [
        ("cohort", "Population", "text"),
        ("merchants", "Shops", "num"),
        ("loans", "Loans", "num"),
        ("loan_coverage", "Loan coverage", "pct"),
        ("k", "Direct shop-customer pairs", "num"),
        ("direct_customer_pair_rate", "Direct pair rate", "pct"),
        ("loan_principal", "Principal (M VND)", "money"),
        ("direct_principal", "Direct exposure (M VND)", "money"),
        ("direct_7d", "7d direct exposure (M VND)", "money"),
        ("direct_exposure_capture", "Direct exposure capture", "pct"),
    ]
    _ev_table(
        "1. Trigger concentration — before capacity limit",
        fam("triggers"),
        pop,
        "Mutually exclusive. Exposure without score may also have rate/breadth triggers; score without exposure may also have them. Neither means no investigation trigger (may still be WATCH).",
    )
    _ev_table(
        "2. Eligible population vs actual capacity",
        fam("eligible")[:3],
        pop,
        "All merchants eligible under each strategy. Strategies overlap; do not sum their totals.",
    )
    _ev_table(
        "3. Investigation queue at capacity ceiling",
        main,
        pop[:2] + [("eligible_merchants", "Eligible shops", "num")] + pop[2:],
        "Each strategy selects up to K, never forces extra reviews. All triggered shops are eligible even when only K are selected.",
    )
    bar_report(
        "Direct exposure within investigation capacity (VND)",
        main,
        "cohort",
        "direct_principal",
    )
    _ev_table(
        "4. What changed vs exposure baseline",
        fam("capacity overlap"),
        pop,
        "V3 queue only = added workload; Exposure queue only = displaced baseline reviews. Both queues = retained. This compares the two actual queues, not the raw triggers.",
    )
    if ev["matched"]:
        _ev_table(
            f"5. Equal workload — {ev['matched']} shops per strategy",
            fam("matched"),
            pop,
            "Three-way matched size = smallest eligible candidate count, capped at K.",
        )
    else:
        display(
            HTML(
                "<h3>5. Equal workload</h3><p>Three-way comparison unavailable: one strategy has no eligible shops. The evaluation does not fill queues with untriggered merchants.</p>"
            )
        )
    if ev["pair_matched"]:
        _ev_table(
            f"Equal workload — exposure vs V3 ({ev['pair_matched']} shops each)",
            fam("pair matched"),
            pop,
            "Pairwise comparison remains available even if score-only has no candidates.",
        )
    else:
        display(
            HTML(
                "<p>Pairwise workload match unavailable: one of the two queues is empty.</p>"
            )
        )
    for h in ev["horizons"]:
        f = "fpd" + str(h)
        cols = [
            ("cohort", "Population", "text"),
            ("merchants", "Shops", "num"),
            ("loans", "Loans", "num"),
            (f + "_mature", "Outcome observed", "num"),
            (f + "_maturity", "Outcome coverage", "pct"),
            (f + "_events", "FPD events", "num"),
            (f + "_rate", "FPD rate", "pct"),
            (f + "_lift", "Lift vs portfolio", "lift"),
            (f + "_event_principal", "FPD principal (M VND)", "money"),
            (f + "_volume_rate", "FPD volume rate", "pct"),
            (f + "_event_capture", "Observed event capture", "pct"),
            (f + "_event_principal_capture", "Observed FPD principal capture", "pct"),
            (f + "_wilson_low", "95% Wilson low*", "pct"),
            (f + "_wilson_high", "95% Wilson high*", "pct"),
        ]
        _ev_table(
            f"6. FPD{h} — outcome performance at capacity",
            [total] + main,
            cols,
            "Only binary outcomes available before cutoff enter denominators. FPD principal is original principal of bad loans, not actual unpaid loss. *Wilson bounds are descriptive and assume independent loans; not a formal cluster-adjusted significance test.",
        )
        bar_report(
            f"FPD{h} captured principal within investigation capacity (VND)",
            main,
            "cohort",
            f + "_event_principal",
        )
        if ev["matched"]:
            _ev_table(
                f"FPD{h} — equal workload across three strategies", fam("matched"), cols
            )
        if ev["pair_matched"]:
            _ev_table(f"FPD{h} — matched exposure vs V3", fam("pair matched"), cols)
            _ev_table(
                f"FPD{h} — matched workload: retained vs added vs displaced",
                fam("pair overlap")[:3],
                cols,
                "The added and displaced groups are a direct comparison of distinct loans from distinct shop memberships within this snapshot.",
            )
        _ev_table(f"FPD{h} — disjoint trigger populations", fam("triggers"), cols)
        jc = [
            ("trigger_group", "Merchant trigger group", "text"),
            ("joint_status", "Loan joint status", "text"),
            ("loans", "Loans", "num"),
            (f + "_mature", "Outcome observed", "num"),
            (f + "_maturity", "Outcome coverage", "pct"),
            (f + "_events", "FPD events", "num"),
            (f + "_rate", "FPD rate", "pct"),
            (f + "_lift_vs_observed_negative", "Lift vs observed negative", "lift"),
            (f + "_event_principal", "FPD principal (M VND)", "money"),
            (f + "_volume_rate", "FPD volume rate", "pct"),
        ]
        _ev_table(
            f"7. FPD{h} — known positive, observed negative and unknown joint flag",
            sorted(
                ev["joint"],
                key=lambda x: (
                    x["trigger_group"] != "All merchants",
                    x["trigger_group"],
                    x["joint_status"],
                ),
            ),
            jc,
            "Unknown means joint cannot be determined; not proof of negative or fraud. All loans at shops in each trigger group are evaluated, not just directly flagged loans. Lift uses the observed-negative rate within the same group.",
        )
        _ev_table(
            f"8. FPD{h} — threshold sensitivity at capacity",
            fam("capacity")[3:],
            cols[:2] + [("eligible_merchants", "Eligible shops", "num")] + cols[2:],
            "Fixed exposure, breadth and rate triggers remain active; only the candidate score threshold changes. Use calibration/validation dates, never tune on the final test.",
        )
    if not ev["horizons"]:
        display(
            HTML(
                "<h3>6–8. FPD outcomes not supplied</h3><p>Exposure coverage and workload above are valid descriptive results. FPD performance, lift and FPD capture cannot be evaluated.</p>"
            )
        )
        _ev_table(
            "8. Threshold sensitivity — capacity only",
            fam("capacity")[3:],
            pop[:2] + [("eligible_merchants", "Eligible shops", "num")] + pop[2:],
            "No outcome data; do not pick a threshold on exposure capture alone.",
        )
    if ev["has_labels"]:
        lc = [
            ("cohort", "Population", "text"),
            ("merchants", "Shops", "num"),
            ("confirmed", "Confirmed", "num"),
            ("cleared", "Cleared", "num"),
            ("unresolved", "Unresolved", "num"),
            ("resolution_coverage", "Resolved coverage", "pct"),
            ("precision_resolved", "Confirmed / resolved", "pct"),
            ("precision_lower", "Lower bound", "pct"),
            ("precision_upper", "Upper bound", "pct"),
            ("confirmed_amount", "Known confirmed principal (M VND)", "money"),
            ("missing_confirmed_amount", "Missing confirmed amount", "num"),
            (
                "known_confirmed_exposure_capture",
                "Known confirmed exposure capture",
                "pct",
            ),
        ]
        _ev_table(
            "9. Investigation outcomes — not a complete fraud ground truth",
            [total] + main,
            lc,
            "Do not count uninvestigated, pending or inconclusive cases as cleared. Lower/upper bounds assume all unresolved nonfraud/fraud respectively; resolved precision can be selection-biased. Capture refers only to known confirmed principal, not true recall.",
        )
        _ev_table(
            "Investigation outcomes — matched workload and incremental groups",
            fam("pair matched") + fam("pair overlap")[:3],
            lc,
        )
    else:
        display(
            HTML(
                "<h3>9. Investigation outcomes not supplied</h3><p>Confirmed-fraud precision and recall are unknown. FPD is a repayment proxy, never a confirmed fraud label.</p>"
            )
        )
    # Plain-language diagnostic summary, deliberately not an empirical deployment recommendation.
    notes = [
        f"At capacity {cap:,}, the V3 queue reviews {v['merchants']:,} shops versus {b['merchants']:,} under the exposure rule. V3 adds {added['merchants']:,} and displaces {dropped['merchants']:,} shops. Direct exposure selected: {_ev_fmt(v['direct_principal'], 'money')}M vs {_ev_fmt(b['direct_principal'], 'money')}M VND."
    ]
    for h in ev["horizons"]:
        f = "fpd" + str(h)
        n = ev["pair_matched"]
        if not n:
            notes.append(
                f"FPD{h}: no equal-workload comparison. Inspect candidate availability first."
            )
            continue
        mb = rec("pair matched", "Exposure baseline")
        mv = rec("pair matched", "V3 all triggers")
        a = rec("pair overlap", "V3 queue only")
        d = rec("pair overlap", "Exposure queue only")
        notes.append(
            f"FPD{h} at {n} reviews each: V3 captured {mv[f + '_events']:,} observed events ({_ev_fmt(mv[f + '_rate'], 'pct')} rate), exposure baseline {mb[f + '_events']:,} ({_ev_fmt(mb[f + '_rate'], 'pct')}). Added shops contributed {a[f + '_events']:,} events / {_ev_fmt(a[f + '_event_principal'], 'money')}M VND, displaced shops {d[f + '_events']:,} / {_ev_fmt(d[f + '_event_principal'], 'money')}M VND."
        )
        if not mb[f + "_mature"] or not mv[f + "_mature"]:
            notes.append(
                "No observed outcome denominator for one queue; cannot compare its rate."
            )
        elif min(mb[f + "_events"], mv[f + "_events"]) < 10:
            notes.append(
                "Few observed events (fewer than 10 in at least one queue); this is an illustrative caution flag, not a significance threshold. Do not infer statistical reliability from lift."
            )
        if mb[f + "_maturity"] != mv[f + "_maturity"]:
            notes.append(
                f"Outcome coverage differs ({_ev_fmt(mb[f + '_maturity'], 'pct')} vs {_ev_fmt(mv[f + '_maturity'], 'pct')}); check cohort age, missingness and outcome availability before comparing rates."
            )
        notes.append(
            "FPD events are observed among existing loans, not necessarily future defaults prevented. Confirm using independent, chronological test dates and actual investigation results."
        )
    if ev["has_labels"]:
        notes.append(
            f"Resolved precision covers only resolved cases. V3 resolution coverage is {_ev_fmt(v['resolution_coverage'], 'pct')}; use the bounds and review sampling bias."
        )
    else:
        notes.append(
            "Investigation labels were not provided; confirmation yield is not measured."
        )
    notes += [
        "If the score-only or V3-only additions show material incremental FPD principal and credible investigation yield at equal workload, keep the exposure baseline and test the challenger on later frozen dates.",
        "If additions mostly have immature/missing outcomes, only a few events, or displace stronger baseline cases, keep them in watchlist or a limited pilot until evidence improves.",
        "No automatic threshold changes, shop sanctions, fraud claims, or preventable-loss estimate are made by this report.",
    ]
    display(
        HTML(
            "<h3>10. What this means / next action</h3><ul>"
            + "".join("<li>" + escape(x) + "</li>" for x in notes)
            + "</ul>"
        )
    )
