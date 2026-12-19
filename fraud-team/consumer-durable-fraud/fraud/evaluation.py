from datetime import date
from functools import reduce

from pyspark import StorageLevel
from pyspark.sql import Window
from pyspark.sql import functions as F

from .engine import TRIGGERS


def assert_unique(frame, keys):
    if (
        frame.filter(reduce(lambda a, b: a | b, [F.col(k).isNull() for k in keys]))
        .limit(1)
        .count()
        or frame.groupBy(*keys).count().filter("count > 1").limit(1).count()
    ):
        raise ValueError("Null or duplicate evaluation keys: " + str(keys))


def evaluate_merchants(merchant, labels, cutoff, k=50):
    keys = ["as_of_date", "shop"]
    assert_unique(merchant, keys)
    assert_unique(labels, keys)
    l = labels.filter(F.col("decision_available_date") < F.lit(cutoff)).select(
        *keys, "status", "confirmed_principal"
    )
    j = merchant.join(l, keys, "left").filter(F.col("as_of_date") < F.lit(cutoff))
    confirmed = F.col("status") == "CONFIRMED"
    cleared = F.col("status") == "CLEARED"
    top = F.coalesce((F.col("priority") <= k) & (F.col("priority") > 0), F.lit(False))

    def count_if(c):
        return F.sum(F.when(c, 1).otherwise(0))

    def principal_if(c):
        return F.sum(F.when(c, F.col("confirmed_principal")).otherwise(0))

    a = j.groupBy("as_of_date").agg(
        count_if(top).alias("selected"),
        count_if(top & confirmed).alias("confirmed"),
        count_if(top & cleared).alias("cleared"),
        principal_if(top & confirmed).alias("captured_known_principal"),
        principal_if(confirmed).alias("all_known_principal"),
        count_if(confirmed & F.col("confirmed_principal").isNull()).alias(
            "missing_confirmed_amount"
        ),
    )
    a = a.withColumn("resolved", F.col("confirmed") + F.col("cleared")).withColumn(
        "unresolved", F.col("selected") - F.col("resolved")
    )
    for name, num, den in [
        ("precision_resolved", "confirmed", "resolved"),
        ("resolution_coverage", "resolved", "selected"),
        ("precision_lower", "confirmed", "selected"),
        ("known_exposure_capture", "captured_known_principal", "all_known_principal"),
    ]:
        a = a.withColumn(name, F.when(F.col(den) > 0, F.col(num) / F.col(den)))
    return a.withColumn(
        "known_exposure_capture",
        F.when(F.col("missing_confirmed_amount") == 0, F.col("known_exposure_capture")),
    ).withColumn(
        "precision_upper",
        F.when(
            F.col("selected") > 0,
            (F.col("confirmed") + F.col("unresolved")) / F.col("selected"),
        ),
    )


def evaluate_fpd(loans, outcomes, cutoff):
    keys = ["as_of_date", "loan"]
    assert_unique(loans, keys)
    assert_unique(outcomes, keys)
    j = (
        loans.select(*keys, "direct")
        .join(outcomes, keys, "left")
        .filter(F.col("as_of_date") < F.lit(cutoff))
    )
    frames = []
    for h in (1, 7, 30):
        f = "fpd" + str(h)
        valid = F.col(f).isin(0, 1) & (F.col(f + "_available_date") < F.lit(cutoff))
        a = j.groupBy("as_of_date").agg(
            *[
                expr
                for flag in (0, 1)
                for expr in (
                    F.sum(
                        F.when(valid & (F.col("direct") == flag), 1).otherwise(0)
                    ).alias("n" + str(flag)),
                    F.sum(
                        F.when(
                            valid & (F.col("direct") == flag) & (F.col(f) == 1), 1
                        ).otherwise(0)
                    ).alias("bad" + str(flag)),
                )
            ]
        )
        a = (
            a.withColumn("horizon", F.lit(h))
            .withColumn(
                "flagged_rate", F.when(F.col("n1") > 0, F.col("bad1") / F.col("n1"))
            )
            .withColumn(
                "unflagged_rate", F.when(F.col("n0") > 0, F.col("bad0") / F.col("n0"))
            )
            .withColumn(
                "lift",
                F.when(
                    F.col("unflagged_rate") > 0,
                    F.col("flagged_rate") / F.col("unflagged_rate"),
                ),
            )
        )
        frames.append(a)
    return reduce(lambda a, b: a.unionByName(b), frames)


def split_periods(frame, calibration_end, validation_end):
    if calibration_end >= validation_end:
        raise ValueError("Invalid split")
    return frame.withColumn(
        "evaluation_split",
        F.when(F.col("as_of_date") < F.lit(calibration_end), "CALIBRATION")
        .when(F.col("as_of_date") < F.lit(validation_end), "VALIDATION")
        .otherwise("TEST"),
    )


# V3.2 private evaluation. Neither this module nor its display functions write files,
# request external services, or collect record-level rows. All report outputs are aggregates.
from math import sqrt


def _ev_ratio(a, b):
    return float(a) / float(b) if b is not None and b > 0 and a is not None else None


def _ev_wilson(events, n):
    # Descriptive binomial interval ONLY; loans from the same shop/customer are correlated.
    if not n:
        return (None, None)
    z = 1.95996398454
    p = events / n
    den = 1 + z * z / n
    mid = (p + z * z / (2 * n)) / den
    half = z * sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / den
    return max(0.0, mid - half), min(1.0, mid + half)


def _ev_need(frame, cols, name):
    missing = set(cols) - set(frame.columns)
    if missing:
        raise ValueError(f"{name} missing columns: {sorted(missing)}")


def _ev_single(frame, day, cols, name):
    _ev_need(frame, ["as_of_date"] + list(cols), name)
    if dict(frame.dtypes)["as_of_date"] != "date":
        raise ValueError(
            f"{name}.as_of_date must be Spark date (not string or timestamp)"
        )
    return frame.filter(F.col("as_of_date") == F.lit(day)).select(*cols)


def _ev_zero(x):
    return F.coalesce(x, F.lit(0))


def _ev_bool(x):
    return F.coalesce(F.col(x), F.lit(False))


def _ev_sum(c, value=None):
    return F.sum(F.when(c, F.lit(1) if value is None else value).otherwise(0))


def _ev_order():
    # Same ordering as V3.1 investigation queue, applied only to eligible candidates.
    return [
        F.desc("rapid_exposure"),
        F.desc("exposure_band"),
        F.desc("k"),
        F.desc_nulls_last("robust_score"),
        F.desc("direct_principal"),
        F.desc("evidence_coverage"),
        F.asc("shop"),
    ]


def private_evaluate(
    merchant,
    loans,
    report_date,
    evaluation_cutoff,
    *,
    outcomes=None,
    labels=None,
    capacity=50,
    horizons=(30,),
    thresholds=(60, 70, 80, 90),
):
    """Single dated snapshot; returns bounded lists of aggregate dictionaries.
    Outcome dates and status reflect what was available strictly before evaluation_cutoff.
    No automatic blocking, calibration, external calls, file writes, or raw rows returned.
    """
    if (
        type(report_date) is not date
        or type(evaluation_cutoff) is not date
        or evaluation_cutoff <= report_date
    ):
        raise ValueError(
            "Use date objects; evaluation_cutoff must be later than report_date"
        )
    if type(capacity) is not int or capacity < 1:
        raise ValueError("capacity must be a positive integer")
    horizons = tuple(dict.fromkeys(horizons))
    thresholds = tuple(sorted(set(thresholds)))
    if not horizons or any(h not in (1, 7, 30) for h in horizons):
        raise ValueError("horizons: subset of (1,7,30)")
    if len(thresholds) > 12 or any(not 0 <= t <= 100 for t in thresholds):
        raise ValueError("Up to 12 score thresholds, 0..100")
    hc = [f"fpd{h}" for h in horizons] if outcomes is not None else []
    mcols = [
        "shop",
        "n",
        "k",
        "recent_loans",
        "principal",
        "direct_principal",
        "direct_7d",
        "exposure_band",
        "rapid_exposure",
        "evidence_coverage",
        "robust_score",
        "action",
    ] + TRIGGERS
    versions = ["model_version", "config_version", "source_version"]
    if any(c in merchant.columns or c in loans.columns for c in versions):
        _ev_need(merchant, versions, "merchant")
        _ev_need(loans, versions, "loans")
        mv = _ev_single(merchant, report_date, versions, "merchant").distinct()
        lv = _ev_single(loans, report_date, versions, "loans").distinct()
        if (
            mv.count() != 1
            or lv.count() != 1
            or mv.filter(
                reduce(lambda a, b: a | b, [F.col(c).isNull() for c in versions])
            )
            .limit(1)
            .count()
            or mv.join(lv, versions, "left_anti").limit(1).count()
        ):
            raise ValueError("Mismatched, missing or mixed snapshot version metadata")
    m = _ev_single(merchant, report_date, mcols, "merchant")
    l = _ev_single(loans, report_date, ["shop", "loan", "amount", "joint"], "loans")
    held = []

    def hold(x):
        x = x.persist(StorageLevel.MEMORY_AND_DISK)
        held.append(x)
        return x

    try:
        # Validate the selected date. Do not silently treat missing loan evidence as zero.
        m = hold(m)
        l = hold(l)
        assert_unique(m, ["shop"])
        assert_unique(l, ["loan"])
        if not m.limit(1).count():
            raise ValueError("No merchant snapshot for report_date")
        if (
            l.filter(
                F.col("shop").isNull()
                | F.col("amount").isNull()
                | (F.col("amount") < 0)
                | (F.col("joint").isNotNull() & ~F.col("joint").isin(0, 1))
            )
            .limit(1)
            .count()
        ):
            raise ValueError("Invalid loan evidence")
        if (
            m.filter(
                reduce(
                    lambda a, b: a | b,
                    [
                        F.col(c).isNull()
                        for c in TRIGGERS
                        + [
                            "shop",
                            "action",
                            "recent_loans",
                            "principal",
                            "direct_principal",
                            "direct_7d",
                            "k",
                            "n",
                        ]
                    ],
                )
            )
            .limit(1)
            .count()
        ):
            raise ValueError("Incomplete merchant snapshot")
        # For the selected date only; contract requires matched merchant/loan source versions.
        if l.join(m.select("shop"), "shop", "left_anti").limit(1).count():
            raise ValueError(
                "Loan evidence contains shops absent from merchant snapshot"
            )
        if outcomes is not None:
            ocols = ["loan"] + [c for f in hc for c in (f, f + "_available_date")]
            o = _ev_single(outcomes, report_date, ocols, "outcomes")
            assert_unique(o, ["loan"])
            for f in hc:
                if dict(o.dtypes)[f + "_available_date"] != "date":
                    raise ValueError(f"{f}_available_date must be Spark date")
                if (
                    o.filter(F.col(f).isNotNull() & ~F.col(f).isin(0, 1))
                    .limit(1)
                    .count()
                ):
                    raise ValueError(f"{f} must be 0, 1 or NULL")
            l2 = l.join(o, "loan", "left")
        else:
            l2 = l
        # Direct means observed joint=1; observed joint=0 differs from unknown joint.
        l2 = l2.withColumn(
            "joint_status",
            F.when(F.col("joint") == 1, "Direct positive")
            .when(F.col("joint") == 0, "Observed negative")
            .otherwise("Unknown"),
        )
        expr = [
            F.count("*").alias("loans"),
            F.sum("amount").alias("loan_principal"),
            _ev_sum(F.col("joint") == 1, F.col("amount")).alias("direct_check"),
        ]
        for f in hc:
            valid = F.col(f).isin(0, 1) & (
                F.col(f + "_available_date") < F.lit(evaluation_cutoff)
            )
            bad = valid & (F.col(f) == 1)
            expr += [
                _ev_sum(valid).alias(f + "_mature"),
                _ev_sum(bad).alias(f + "_events"),
                _ev_sum(valid, F.col("amount")).alias(f + "_mature_principal"),
                _ev_sum(bad, F.col("amount")).alias(f + "_event_principal"),
            ]
        # Large Spark computation: only one outcome join and one shop x joint-state aggregation.
        j = hold(l2.groupBy("shop", "joint_status").agg(*expr))
        metric_cols = [e for e in j.columns if e not in ("shop", "joint_status")]
        per_shop = j.groupBy("shop").agg(*[F.sum(c).alias(c) for c in metric_cols])
        a = m.join(per_shop, "shop", "left")
        if (
            a.filter(
                F.col("loans").isNull()
                | (F.col("loans") != F.col("recent_loans"))
                | (F.abs(F.col("loan_principal") - F.col("principal")) > 0.01)
                | (F.abs(F.col("direct_check") - F.col("direct_principal")) > 0.01)
            )
            .limit(1)
            .count()
        ):
            raise ValueError(
                "Merchant and loan tables do not reconcile: use same date and source/model/config"
            )
        if labels is not None:
            ll = _ev_single(
                labels,
                report_date,
                ["shop", "status", "decision_available_date", "confirmed_principal"],
                "labels",
            )
            assert_unique(ll, ["shop"])
            if dict(ll.dtypes)["decision_available_date"] != "date":
                raise ValueError("decision_available_date must be Spark date")
            if (
                ll.filter(
                    (
                        F.col("status").isNotNull()
                        & ~F.col("status").isin(
                            "CONFIRMED", "CLEARED", "PENDING", "INCONCLUSIVE"
                        )
                    )
                    | (F.col("confirmed_principal") < 0)
                )
                .limit(1)
                .count()
            ):
                raise ValueError("Invalid investigation label")
            ll = ll.filter(F.col("decision_available_date") < F.lit(evaluation_cutoff))
            a = a.join(
                ll.select("shop", "status", "confirmed_principal"), "shop", "left"
            )
            a = a.withColumn(
                "confirmed", F.when(F.col("status") == "CONFIRMED", 1).otherwise(0)
            ).withColumn(
                "cleared", F.when(F.col("status") == "CLEARED", 1).otherwise(0)
            )
            a = a.withColumn(
                "confirmed_amount",
                F.when(
                    F.col("confirmed") == 1, _ev_zero(F.col("confirmed_principal"))
                ).otherwise(0),
            ).withColumn(
                "missing_confirmed_amount",
                F.when(
                    (F.col("confirmed") == 1) & F.col("confirmed_principal").isNull(), 1
                ).otherwise(0),
            )
        a = hold(a)
        # Disjoint trigger groups. "Other rules only" excludes exposure and statistics.
        e, s, b, r = [
            _ev_bool(c)
            for c in [
                "exposure_trigger",
                "statistical_trigger",
                "breadth_trigger",
                "rate_trigger",
            ]
        ]
        fixed = e | b | r
        current = F.col("action") == "INVESTIGATE"
        eligible = {"Exposure baseline": e, "Score only": s, "V3 all triggers": current}
        eligible.update(
            {
                f"Score threshold {t:g} + fixed rules": fixed
                | F.coalesce(F.col("robust_score") >= t, F.lit(False))
                for t in thresholds
            }
        )
        if a.filter(current != (e | s | b | r)).limit(1).count():
            raise ValueError("Action does not match V3.1 trigger logic")
        # Rank once per strategy on merchant summary only. Score-only strategy prioritizes score,
        # then breadth and impact; baseline and full V3 retain V3.1 priority order.
        names = list(eligible)
        candidates = a.select(
            "shop",
            "rapid_exposure",
            "exposure_band",
            "k",
            "robust_score",
            "direct_principal",
            "evidence_coverage",
            F.explode(
                F.array(*[F.when(cond, F.lit(name)) for name, cond in eligible.items()])
            ).alias("strategy"),
        ).filter(F.col("strategy").isNotNull())
        score_order = F.when(F.col("strategy") == "Score only", F.col("robust_score"))
        ranked = hold(
            candidates.withColumn(
                "rank",
                F.row_number().over(
                    Window.partitionBy("strategy").orderBy(
                        score_order.desc_nulls_last(), *_ev_order()
                    )
                ),
            )
        )
        counts = {
            x["strategy"]: x["count"]
            for x in ranked.groupBy("strategy").count().collect()
        }
        # Matched workload across the 3 main strategies, if all have candidates.
        # Also compute pairwise baseline-vs-V3 at identical workload even if score-only is empty.
        matched = min(capacity, *(counts.get(n, 0) for n in names[:3]))
        pair = min(capacity, counts.get(names[0], 0), counts.get(names[2], 0))
        # Expand only top-ranked membership, then collapse each shop's selection indicators.
        flags = []
        for i, name in enumerate(names):
            flags.append(
                F.max(
                    F.when(
                        (F.col("strategy") == name) & (F.col("rank") <= capacity), 1
                    ).otherwise(0)
                ).alias(f"cap_{i}")
            )
            if i < 3:
                flags.append(
                    F.max(
                        F.when(
                            (F.col("strategy") == name) & (F.col("rank") <= matched), 1
                        ).otherwise(0)
                    ).alias(f"match_{i}")
                )
            if i in (0, 2):
                flags.append(
                    F.max(
                        F.when(
                            (F.col("strategy") == name) & (F.col("rank") <= pair), 1
                        ).otherwise(0)
                    ).alias(f"pair_{i}")
                )
        selected = ranked.filter(F.col("rank") <= capacity).groupBy("shop").agg(*flags)
        a = a.join(selected, "shop", "left").fillna(
            0, subset=[x for x in selected.columns if x != "shop"]
        )
        cap0 = F.col("cap_0") == 1
        cap2 = F.col("cap_2") == 1
        p0 = F.col("pair_0") == 1
        p2 = F.col("pair_2") == 1
        group = (
            F.when(e & s, "Exposure + score")
            .when(e, "Exposure without score")
            .when(s, "Score without exposure")
            .when(b | r, "Other rules only")
            .otherwise("Neither")
        )
        # Full descriptive coverage and actual capacity. Groups are disjoint within each family.
        memberships = [("portfolio", "All merchants", F.lit(True))]
        memberships += [("eligible", name, cond) for name, cond in eligible.items()]
        memberships += [
            ("capacity", name, F.col(f"cap_{i}") == 1) for i, name in enumerate(names)
        ]
        memberships += [
            ("matched", name, F.col(f"match_{i}") == 1)
            for i, name in enumerate(names[:3])
        ]
        memberships += [
            ("pair matched", names[i], F.col(f"pair_{i}") == 1) for i in (0, 2)
        ]
        memberships += [
            ("capacity overlap", "Both queues", cap0 & cap2),
            ("capacity overlap", "Exposure queue only", cap0 & ~cap2),
            ("capacity overlap", "V3 queue only", cap2 & ~cap0),
            ("capacity overlap", "Neither queue", ~cap0 & ~cap2),
        ]
        memberships += [
            ("pair overlap", "Both queues", p0 & p2),
            ("pair overlap", "Exposure queue only", p0 & ~p2),
            ("pair overlap", "V3 queue only", p2 & ~p0),
            ("pair overlap", "Neither queue", ~p0 & ~p2),
        ]
        trigger_names = [
            "Exposure + score",
            "Exposure without score",
            "Score without exposure",
            "Other rules only",
            "Neither",
        ]
        memberships += [("triggers", g, group == g) for g in trigger_names]
        # Group membership lives at shop level. Loan/principal totals are summed exactly once
        # within each cohort, not added across overlapping strategy cohorts.
        summary_cols = [
            "loans",
            "loan_principal",
            "direct_principal",
            "direct_7d",
            "n",
            "k",
        ] + [
            f + suf
            for f in hc
            for suf in ("_mature", "_events", "_mature_principal", "_event_principal")
        ]
        if labels is not None:
            summary_cols += [
                "confirmed",
                "cleared",
                "confirmed_amount",
                "missing_confirmed_amount",
            ]
        expanded = a.select(
            *summary_cols,
            F.explode(
                F.array(
                    *[
                        F.when(
                            cond,
                            F.struct(
                                F.lit(family).alias("family"),
                                F.lit(name).alias("cohort"),
                            ),
                        )
                        for family, name, cond in memberships
                    ]
                )
            ).alias("_cohort"),
        ).filter(F.col("_cohort").isNotNull())
        summary = expanded.groupBy("_cohort.family", "_cohort.cohort").agg(
            F.count("*").alias("merchants"), *[F.sum(c).alias(c) for c in summary_cols]
        )
        records = {(x["family"], x["cohort"]): x.asDict() for x in summary.collect()}
        rows = []
        for family, name, _ in memberships:
            rec = records.get(
                (family, name),
                dict(
                    family=family,
                    cohort=name,
                    merchants=0,
                    **{c: 0 for c in summary_cols},
                ),
            )
            rows.append(rec)
        total = records[("portfolio", "All merchants")]
        for x in rows:
            x["report_date"] = report_date.isoformat()
            x["eligible_merchants"] = (
                counts.get(x["cohort"], 0)
                if x["family"] in ("capacity", "matched", "pair matched")
                else None
            )
            x["loan_coverage"] = _ev_ratio(x["loans"], total["loans"])
            x["direct_customer_pair_rate"] = _ev_ratio(x["k"], x["n"])
            x["principal_coverage"] = _ev_ratio(
                x["loan_principal"], total["loan_principal"]
            )
            x["direct_exposure_capture"] = _ev_ratio(
                x["direct_principal"], total["direct_principal"]
            )
            for f in hc:
                n, events = x[f + "_mature"], x[f + "_events"]
                rate = _ev_ratio(events, n)
                base = _ev_ratio(total[f + "_events"], total[f + "_mature"])
                x[f + "_maturity"] = _ev_ratio(n, x["loans"])
                x[f + "_rate"] = rate
                x[f + "_lift"] = _ev_ratio(rate, base)
                x[f + "_volume_rate"] = _ev_ratio(
                    x[f + "_event_principal"], x[f + "_mature_principal"]
                )
                x[f + "_event_capture"] = _ev_ratio(events, total[f + "_events"])
                x[f + "_event_principal_capture"] = _ev_ratio(
                    x[f + "_event_principal"], total[f + "_event_principal"]
                )
                x[f + "_wilson_low"], x[f + "_wilson_high"] = _ev_wilson(events, n)
            if labels is not None:
                resolved = x["confirmed"] + x["cleared"]
                unresolved = x["merchants"] - resolved
                x.update(
                    resolved=resolved,
                    unresolved=unresolved,
                    precision_resolved=_ev_ratio(x["confirmed"], resolved),
                    resolution_coverage=_ev_ratio(resolved, x["merchants"]),
                    precision_lower=_ev_ratio(x["confirmed"], x["merchants"]),
                    precision_upper=_ev_ratio(
                        x["confirmed"] + unresolved, x["merchants"]
                    ),
                    known_confirmed_exposure_capture=(
                        _ev_ratio(x["confirmed_amount"], total["confirmed_amount"])
                        if total["missing_confirmed_amount"] == 0
                        else None
                    ),
                )
        # Separate direct / observed negative / unknown, overall and by trigger group.
        jg = j.join(m.select("shop", group.alias("trigger_group")), "shop")
        joint_rows = [
            x.asDict()
            for x in jg.groupBy("trigger_group", "joint_status")
            .agg(*[F.sum(c).alias(c) for c in metric_cols])
            .collect()
        ]
        joint_rows += [
            dict(x.asDict(), trigger_group="All merchants")
            for x in j.groupBy("joint_status")
            .agg(*[F.sum(c).alias(c) for c in metric_cols])
            .collect()
        ]
        negative_rates = {
            (x["trigger_group"], f): _ev_ratio(x[f + "_events"], x[f + "_mature"])
            for x in joint_rows
            if x["joint_status"] == "Observed negative"
            for f in hc
        }
        for x in joint_rows:
            for f in hc:
                x[f + "_rate"] = _ev_ratio(x[f + "_events"], x[f + "_mature"])
                x[f + "_maturity"] = _ev_ratio(x[f + "_mature"], x["loans"])
                x[f + "_lift_vs_observed_negative"] = _ev_ratio(
                    x[f + "_rate"], negative_rates.get((x["trigger_group"], f))
                )
                x[f + "_volume_rate"] = _ev_ratio(
                    x[f + "_event_principal"], x[f + "_mature_principal"]
                )
        return dict(
            report_date=report_date.isoformat(),
            evaluation_cutoff=evaluation_cutoff.isoformat(),
            capacity=capacity,
            matched=matched,
            pair_matched=pair,
            horizons=horizons if outcomes is not None else (),
            has_labels=labels is not None,
            rows=rows,
            joint=joint_rows,
        )
    finally:
        # Unpersist only caches created here, not the caller's engine result.
        for frame in reversed(held):
            frame.unpersist()
