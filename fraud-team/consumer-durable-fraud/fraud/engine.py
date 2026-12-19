"""Merchant detection, policy configuration and historical snapshots."""

import hashlib
import json
from datetime import date, timedelta
from functools import reduce
from operator import add
from time import perf_counter

from pyspark import StorageLevel
from pyspark.sql import Window
from pyspark.sql import functions as F

AS_OF = date.fromisoformat("2026-12-10")
COLS = dict(
    shop="shop_id",
    customer="customer_id",
    loan="loan_id",
    date="disbursement_date",
    product="product_name",
    cash="cash_flag",
    amount="principal",
)
PEER_LEVELS = []  # e.g. ["partner_id", "region"] in preferred fallback order
MODELS = ["iphone 17", "iphone 18"]
LIQUID_COL = None  # optional upstream binary product-risk proxy
RECENT, HISTORY = 30, 60
LOOKBACKS = (1, 7, 30)  # inclusive elapsed calendar days
PRIOR, WATCH_PRIOR = 30, 5
MIN_CUSTOMERS, MIN_HISTORY_LOANS = 10, 30
MIN_PEER_CUSTOMERS, MIN_PEER_SHOPS, MAX_PEER_SHARE = 500, 5, 0.5
EXPOSURE_LIMIT = 200_000_000
ABS_RATE, PEER_EXCESS_LIMIT, WATCH_RATE = 0.30, 0.15, 0.20
MIN_FLAGGED_CUSTOMERS = 40  # illustrative
EXPOSURE_BAND = 250_000_000  # illustrative; sensitivity test required
ROBUST_MIN_SHOPS, ROBUST_CAP = 20, 5.0
TOP_K = 10
assert RECENT >= 7 and HISTORY >= RECENT and LOOKBACKS and min(LOOKBACKS) >= 1
assert PRIOR >= 0 and WATCH_PRIOR >= 0 and EXPOSURE_BAND > 0
assert len(set(PEER_LEVELS)) == len(PEER_LEVELS)


SOURCE_DAYS = 90  # verified source coverage, not inferred from min/max loan dates
SHUFFLE_PARTITIONS = 64


def tune_spark(spark):
    for k, v in {
        "spark.sql.shuffle.partitions": str(SHUFFLE_PARTITIONS),
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": "67108864",
    }.items():
        spark.conf.set(k, v)


class CacheScope:
    def __init__(self):
        self.frames = []

    def hold(self, frame, label):
        t = perf_counter()
        frame = frame.persist(StorageLevel.MEMORY_AND_DISK)
        self.frames.append(frame)
        count = frame.count()
        print(f"{label}: {count:,} rows; {perf_counter() - t:.1f}s")
        return frame

    def close(self):
        for frame in reversed(self.frames):
            frame.unpersist()
        self.frames.clear()


# Provisional scoring policy; calibrate on historical outcomes.
SCORE_WEIGHTS = {
    "raw_rate": 0.40,
    "enhanced_rate": 0.30,
    "historical_change": 0.20,
    "volume_reliable": 0.10,
}
SCORE_THRESHOLD = 80.0
# Inclusive start, exclusive end, threshold; empty until approved. ISO dates.
SEASONAL_THRESHOLDS = []


def score_threshold(end):
    matches = [
        t
        for a, b, t in SEASONAL_THRESHOLDS
        if date.fromisoformat(a) <= end < date.fromisoformat(b)
    ]
    if len(matches) > 1:
        raise ValueError("Overlapping seasonal thresholds")
    t = matches[0] if matches else SCORE_THRESHOLD
    if not 0 <= t <= 100:
        raise ValueError("Invalid score threshold")
    return t


TRIGGERS = [
    "exposure_trigger",
    "breadth_trigger",
    "rate_trigger",
    "statistical_trigger",
]


def src(name):
    return F.col("`" + name.replace("`", "``") + "`")


def prepare(df):
    cols = [src(v).alias(k) for k, v in COLS.items()]
    cols += [
        src(v).cast("string").alias(f"peer_{i}") for i, v in enumerate(PEER_LEVELS)
    ]
    if LIQUID_COL:
        cols += [src(LIQUID_COL).alias("liquid_raw")]
    x = df.select(*cols).withColumn("cash_raw", F.col("cash"))
    x = (
        x.withColumn("date", F.to_date("date"))
        .withColumn("amount", F.col("amount").cast("decimal(28,2)"))
        .withColumn("cash", F.col("cash").cast("double"))
    )
    bad = (
        reduce(
            lambda a, b: a | b,
            [F.col(k).isNull() for k in ("shop", "customer", "loan", "date", "amount")],
        )
        | (F.col("amount") < 0)
        | (
            F.col("cash_raw").isNotNull()
            & (F.col("cash").isNull() | ~F.col("cash").isin(0, 1))
        )
    )
    if LIQUID_COL:
        x = x.withColumn("liquid", F.col("liquid_raw").cast("double"))
        bad = bad | (
            F.col("liquid_raw").isNotNull()
            & (F.col("liquid").isNull() | ~F.col("liquid").isin(0, 1))
        )
    else:
        assert MODELS
        p = F.regexp_replace(F.lower(F.trim("product")), r"[^a-z0-9]", "")
        import re

        patterns = [re.sub(r"[^a-z0-9]", "", m.lower()) for m in MODELS]
        x = x.withColumn(
            "liquid",
            F.when(
                F.col("product").isNotNull(),
                reduce(
                    lambda a, b: a | b,
                    [p.startswith(m) | p.startswith("apple" + m) for m in patterns],
                ).cast("int"),
            ),
        )
    if x.filter(bad).limit(1).count():
        raise ValueError("Invalid input; correct source before running")
    if x.groupBy("loan").count().filter("count > 1").limit(1).count():
        raise ValueError("Duplicate loan IDs")
    for i in range(len(PEER_LEVELS)):
        p = f"peer_{i}"
        if (
            x.groupBy("shop")
            .agg(F.countDistinct(F.struct(p)).alias("v"))
            .filter("v > 1")
            .limit(1)
            .count()
        ):
            raise ValueError("Peer mapping changes within merchant: " + p)
    return x.withColumn(
        "joint", ((F.col("cash") == 1) & (F.col("liquid") == 1)).cast("int")
    )


def snapshot(x, end):
    start = end - timedelta(days=RECENT)
    d = max(LOOKBACKS)
    z = x.filter(
        (F.col("date") >= F.lit(start - timedelta(days=d)))
        & (F.col("date") < F.lit(end))
    ).withColumn("day", F.datediff("date", F.lit("1970-01-01")))
    # One row per customer/day. min/max shop suffice for the binary cross-shop flag,
    # but retain exact distinct shop count for compatibility via bounded day join.
    daily = z.groupBy("customer", "day").agg(
        F.count("*").alias("day_loans"), F.max("joint").alias("day_joint")
    )
    for k in LOOKBACKS:
        w = Window.partitionBy("customer").orderBy("day").rangeBetween(-k, 0)
        daily = daily.withColumn(f"loans_{k}", F.sum("day_loans").over(w)).withColumn(
            f"joint_{k}", F.max("day_joint").over(w)
        )
    # Earliest future trigger within d days is exactly the original episode link.
    future = Window.partitionBy("customer").orderBy("day").rangeBetween(0, d)
    daily = daily.withColumn(
        "first_link_day",
        F.min(
            F.when(
                (F.col(f"loans_{d}") >= 2) & (F.col(f"joint_{d}") == 1), F.col("day")
            )
        ).over(future),
    )
    # Exact rolling distinct count: union intervals of shop presence using last visit.
    # Each visit contributes +1 on visit day, -1 at expiry unless refreshed.
    visits = z.select("customer", "shop", "day").distinct()
    w = Window.partitionBy("customer", "shop").orderBy("day")
    visits = visits.withColumn("prev", F.lag("day").over(w)).withColumn(
        "next", F.lead("day").over(w)
    )
    plus = visits.filter(
        F.col("prev").isNull() | (F.col("day") - F.col("prev") > d + 1)
    ).select("customer", "day", F.lit(1).alias("delta"))
    minus = visits.filter(
        F.col("next").isNull() | (F.col("next") - F.col("day") > d + 1)
    ).select("customer", (F.col("day") + d + 1).alias("day"), F.lit(-1).alias("delta"))
    events = (
        plus.unionByName(minus)
        .unionByName(daily.select("customer", "day", F.lit(0).alias("delta")))
        .groupBy("customer", "day")
        .agg(F.sum("delta").alias("delta"))
    )
    running = (
        Window.partitionBy("customer")
        .orderBy("day")
        .rowsBetween(Window.unboundedPreceding, 0)
    )
    breadth = events.withColumn("shops_rolling", F.sum("delta").over(running)).select(
        "customer", "day", "shops_rolling"
    )
    daily = daily.join(breadth, ["customer", "day"]).drop("day_loans", "day_joint")
    return (
        z.join(daily, ["customer", "day"])
        .withColumn("direct", F.coalesce(F.col("joint"), F.lit(0)))
        .withColumn("enhanced", F.col("first_link_day").isNotNull().cast("int"))
        .withColumn(
            "associated_only",
            ((F.col("enhanced") == 1) & (F.col("direct") == 0)).cast("int"),
        )
        .filter(F.col("date") >= F.lit(start))
    )


def metrics(z, end):
    peers = [f"peer_{i}" for i in range(len(PEER_LEVELS))]
    c = z.groupBy("shop", "customer", *peers).agg(
        F.max("direct").alias("direct"),
        F.max("enhanced").alias("enhanced"),
        F.max((F.col("cash").isNull()).cast("int")).alias("cash_unknown"),
        F.max((F.col("joint").isNull()).cast("int")).alias("joint_unknown"),
        F.max("cash").alias("cash"),
        F.max("liquid").alias("liquid"),
        F.max((F.col("shops_rolling") >= 2).cast("int")).alias("cross_shop"),
        *[
            F.max((F.col(f"loans_{d}") >= 2).cast("int")).alias(f"repeat_{d}")
            for d in LOOKBACKS
        ],
    )
    m = c.groupBy("shop", *peers).agg(
        F.count("*").alias("n"),
        F.sum("direct").alias("k"),
        F.avg("enhanced").alias("enhanced_rate"),
        F.avg("cash_unknown").alias("unknown_rate"),
        F.avg("cash").alias("cash_observed_rate"),
        F.avg("liquid").alias("liquid_observed_rate"),
        F.avg("cross_shop").alias("cross_shop_rate"),
        F.sum(
            F.when((F.col("direct") == 0) & (F.col("joint_unknown") == 1), 1).otherwise(
                0
            )
        ).alias("possible_extra"),
        *[F.avg(f"repeat_{d}").alias(f"repeat_rate_{d}") for d in LOOKBACKS],
    )
    a = z.groupBy("shop").agg(
        F.count("*").alias("recent_loans"),
        F.sum("amount").alias("principal"),
        F.sum(F.col("amount") * F.col("direct")).alias("direct_principal"),
        F.sum(F.col("amount") * F.col("associated_only")).alias("associated_principal"),
        F.sum(F.when(F.col("joint").isNull(), F.col("amount")).otherwise(0)).alias(
            "unknown_principal"
        ),
        F.sum(
            F.when(
                F.col("date") >= F.lit(end - timedelta(days=7)),
                F.col("amount") * F.col("direct"),
            ).otherwise(0)
        ).alias("direct_7d"),
    )
    return (
        m.join(a, "shop")
        .withColumn("raw_rate", F.col("k") / F.col("n"))
        .withColumn("upper_rate", (F.col("k") + F.col("possible_extra")) / F.col("n"))
    )


def portfolio(z):
    return z.agg(
        F.countDistinct("customer").alias("customers"),
        F.countDistinct(F.when(F.col("direct") == 1, F.col("customer"))).alias(
            "direct_customers"
        ),
        F.count("*").alias("loans"),
        F.sum("amount").alias("principal"),
        F.sum(F.col("direct") * F.col("amount")).alias("direct_principal"),
        F.sum(F.col("associated_only") * F.col("amount")).alias("associated_principal"),
    )


def benchmark(r, b):
    q = r.join(
        b.select(
            "shop",
            F.col("n").alias("baseline_n"),
            F.col("raw_rate").alias("baseline_rate"),
            F.col("unknown_rate").alias("baseline_unknown"),
        ),
        "shop",
        "left",
    )
    choices = []
    for i, p in enumerate([f"peer_{j}" for j in range(len(PEER_LEVELS))] + [None]):
        key = p or "_portfolio"
        h = b if p else b.withColumn(key, F.lit(1))
        a = r.select("shop", p) if p else r.select("shop").withColumn(key, F.lit(1))
        h = h.filter(F.col(key).isNotNull())
        w = Window.partitionBy(key).orderBy(F.desc("n"), F.asc("shop"))
        ranked = h.withColumn("_rank", F.row_number().over(w))
        totals = ranked.groupBy(key).agg(
            F.sum("n").alias("tn"),
            F.sum("k").alias("tk"),
            F.count("*").alias("ts"),
            F.sum(F.col("n").cast("double") ** 2).alias("ss"),
            F.sum(F.col("n") * F.col("unknown_rate")).alias("us"),
            F.max(F.when(F.col("_rank") == 1, F.col("shop"))).alias("top_shop"),
            F.max(F.when(F.col("_rank") == 1, F.col("n"))).alias("top_n"),
            F.max(F.when(F.col("_rank") == 2, F.col("n"))).alias("second_n"),
        )
        own = h.select(
            key,
            "shop",
            F.col("n").alias("on"),
            F.col("k").alias("ok"),
            (F.col("n") * F.col("unknown_rate")).alias("ou"),
        )
        ref = (
            a.join(totals, key)
            .join(own, [key, "shop"], "left")
            .fillna(0, subset=["on", "ok", "ou"])
        )
        ref = (
            ref.withColumn("ref_n", F.col("tn") - F.col("on"))
            .withColumn("ref_k", F.col("tk") - F.col("ok"))
            .withColumn("ref_shops", F.col("ts") - (F.col("on") > 0).cast("int"))
            .withColumn(
                "max_n",
                F.when(F.col("shop") == F.col("top_shop"), F.col("second_n")).otherwise(
                    F.col("top_n")
                ),
            )
            .withColumn("sum_sq", F.col("ss") - F.col("on").cast("double") ** 2)
            .withColumn("unknown_sum", F.col("us") - F.col("ou"))
        )
        ref = (
            ref.filter(
                (F.col("ref_n") >= MIN_PEER_CUSTOMERS)
                & (F.col("ref_shops") >= MIN_PEER_SHOPS)
            )
            .filter(F.col("max_n") / F.col("ref_n") <= MAX_PEER_SHARE)
            .withColumn("peer_rate", F.col("ref_k") / F.col("ref_n"))
            .withColumn("peer_unknown", F.col("unknown_sum") / F.col("ref_n"))
            .withColumn("peer_max_share", F.col("max_n") / F.col("ref_n"))
            .withColumn(
                "effective_shops", F.col("ref_n").cast("double") ** 2 / F.col("sum_sq")
            )
            .withColumn("reference", F.lit(PEER_LEVELS[i] if p else "portfolio"))
            .withColumn("level", F.lit(i))
        )
        choices.append(
            ref.select(
                "shop",
                "ref_n",
                "ref_k",
                "ref_shops",
                "peer_rate",
                "peer_unknown",
                "peer_max_share",
                "effective_shops",
                "reference",
                "level",
            )
        )
    refs = (
        reduce(lambda a, b: a.unionByName(b), choices)
        .withColumn(
            "rn", F.row_number().over(Window.partitionBy("shop").orderBy("level"))
        )
        .filter("rn=1")
        .drop("rn", "level")
    )
    return (
        q.join(refs, "shop", "left")
        .withColumn(
            "adjusted_rate",
            (F.col("k") + PRIOR * F.col("peer_rate")) / (F.col("n") + PRIOR),
        )
        .withColumn(
            "watch_adjusted_rate",
            (F.col("k") + WATCH_PRIOR * F.col("peer_rate"))
            / (F.col("n") + WATCH_PRIOR),
        )
        .withColumn("peer_excess", F.col("adjusted_rate") - F.col("peer_rate"))
        .withColumn("historical_change", F.col("raw_rate") - F.col("baseline_rate"))
        .withColumn("unknown_change", F.col("unknown_rate") - F.col("baseline_unknown"))
    )


def robust(q):
    fields = list(
        dict.fromkeys(
            list(SCORE_WEIGHTS) + ["peer_excess", f"repeat_rate_{min(LOOKBACKS)}"]
        )
    )
    if any(w <= 0 for w in SCORE_WEIGHTS.values()):
        raise ValueError("Weights must be positive")
    v = q.filter(F.col("n") >= MIN_CUSTOMERS).select(*fields)
    stats = v.agg(
        *[
            expr
            for f in fields
            for expr in (
                F.count(f).alias(f + "_cnt"),
                F.percentile_approx(
                    F.col(f).cast("double"), [0.25, 0.5, 0.75], 10000
                ).alias(f + "_p"),
            )
        ]
    ).first()
    mad = v.agg(
        *[
            F.percentile_approx(
                F.abs(
                    F.col(f)
                    - F.lit(stats[f + "_p"][1] if stats[f + "_p"] else None).cast(
                        "double"
                    )
                ),
                0.5,
                10000,
            ).alias(f)
            for f in fields
        ]
    ).first()
    scores = []
    for f in fields:
        p = stats[f + "_p"]
        m = mad[f]
        scale = (
            m * 1.4826
            if m and m > 0
            else (p[2] - p[0]) / 1.349
            if p and p[2] > p[0]
            else None
        )
        name = f + "_score"
        scores.append(name)
        q = (
            q.withColumn(f + "_cnt", F.lit(stats[f + "_cnt"]))
            .withColumn(f + "_median", F.lit(p[1] if p else None).cast("double"))
            .withColumn(f + "_scale", F.lit(scale).cast("double"))
        )
        q = q.withColumn(
            name,
            F.when(
                (F.col(f + "_cnt") >= ROBUST_MIN_SHOPS)
                & F.col(f + "_scale").isNotNull()
                & F.col(f).isNotNull()
                & (F.col("n") >= MIN_CUSTOMERS),
                100
                * F.least(
                    F.lit(ROBUST_CAP),
                    F.greatest(
                        F.lit(0.0),
                        (F.col(f) - F.col(f + "_median")) / F.col(f + "_scale"),
                    ),
                )
                / ROBUST_CAP,
            ),
        )
    weighted = [(f + "_score", w) for f, w in SCORE_WEIGHTS.items()]
    count = reduce(add, [F.col(f).isNotNull().cast("int") for f, w in weighted])
    available = reduce(
        add,
        [F.when(F.col(f).isNotNull(), F.lit(w)).otherwise(0.0) for f, w in weighted],
    )
    total = reduce(add, [F.coalesce(F.col(f), F.lit(0.0)) * w for f, w in weighted])
    return (
        q.withColumn("score_components", count)
        .withColumn("evidence_coverage", available / sum(SCORE_WEIGHTS.values()))
        .withColumn("robust_score", F.when(available > 0, total / available))
    )


def _run_engine(df, end, cache):
    if SOURCE_DAYS < RECENT + max(HISTORY, RECENT + max(LOOKBACKS)):
        raise ValueError("Insufficient declared source history")
    cut = end - timedelta(days=RECENT)
    x = cache.hold(
        prepare(df).filter(
            (
                F.col("date")
                >= F.lit(
                    end - timedelta(days=RECENT + max(HISTORY, RECENT + max(LOOKBACKS)))
                )
            )
            & (F.col("date") < F.lit(end))
        ),
        "prepared",
    )
    recent = cache.hold(snapshot(x, end), "recent evidence")
    base = cache.hold(snapshot(x, cut), "baseline evidence")
    r = cache.hold(metrics(recent, end), "recent merchants")
    b = cache.hold(metrics(base, cut), "baseline merchants")
    q = benchmark(r, b)
    hist = (
        x.filter(
            (F.col("date") >= F.lit(cut - timedelta(days=HISTORY)))
            & (F.col("date") < F.lit(cut))
        )
        .groupBy("shop")
        .agg(F.count("*").alias("historical_loans"))
    )
    q = (
        q.join(hist, "shop", "left")
        .fillna(0, subset=["historical_loans"])
        .withColumn(
            "volume_ratio",
            F.when(
                F.col("historical_loans") > 0,
                (F.col("recent_loans") / RECENT)
                / (F.col("historical_loans") / HISTORY),
            ),
        )
        .withColumn(
            "volume_reliable",
            F.when(
                F.col("historical_loans") >= MIN_HISTORY_LOANS, F.col("volume_ratio")
            ),
        )
        .withColumn(
            "daily_volume_change",
            F.col("recent_loans") / RECENT - F.col("historical_loans") / HISTORY,
        )
    )
    q = robust(cache.hold(q, "benchmark and volume"))
    q = route(q, end)
    q = cache.hold(q, "final merchants")
    investigation = q.filter("action = 'INVESTIGATE'").withColumn(
        "priority",
        F.row_number().over(
            Window.orderBy(
                F.desc("rapid_exposure"),
                F.desc("exposure_band"),
                F.desc("k"),
                F.desc_nulls_last("robust_score"),
                F.desc("direct_principal"),
                F.desc("evidence_coverage"),
                F.asc("shop"),
            )
        ),
    )
    return dict(
        cache=cache,
        merchant=q,
        investigation=investigation,
        top=investigation.filter(F.col("priority") <= TOP_K),
        watch=q.filter("action = 'WATCH'"),
        quality=q.filter("quality_review"),
        portfolio=portfolio(recent),
        loans=recent,
    )


def run_engine(df, end=AS_OF):
    cache = CacheScope()
    try:
        result = _run_engine(df, end, cache)
        for key in (
            "merchant",
            "investigation",
            "top",
            "watch",
            "quality",
            "portfolio",
            "loans",
        ):
            result[key] = result[key].withColumn("as_of_date", F.lit(end).cast("date"))
        return result
    except Exception:
        cache.close()
        raise


def route(q, end):
    q = (
        q.withColumn("exposure_trigger", F.col("direct_principal") >= EXPOSURE_LIMIT)
        .withColumn("rapid_exposure", F.col("direct_7d") >= EXPOSURE_LIMIT)
        .withColumn("breadth_trigger", F.col("k") >= MIN_FLAGGED_CUSTOMERS)
        .withColumn(
            "rate_trigger",
            (F.col("n") >= MIN_CUSTOMERS)
            & (
                (F.col("raw_rate") >= ABS_RATE)
                | F.coalesce(F.col("peer_excess") >= PEER_EXCESS_LIMIT, F.lit(False))
            ),
        )
        .withColumn(
            "quality_review",
            F.coalesce(F.col("unknown_change") >= 0.20, F.lit(False))
            & (F.col("unknown_rate") >= 0.20),
        )
    )
    q = q.withColumn("statistical_threshold", F.lit(score_threshold(end))).withColumn(
        "statistical_trigger",
        F.coalesce(
            F.col("robust_score") >= F.col("statistical_threshold"), F.lit(False)
        ),
    )
    q = (
        q.withColumn(
            "action",
            F.when(
                F.col("exposure_trigger")
                | F.col("breadth_trigger")
                | F.col("rate_trigger")
                | F.col("statistical_trigger"),
                "INVESTIGATE",
            )
            .when(
                (F.col("k") > 0)
                & (
                    (F.col("raw_rate") >= WATCH_RATE)
                    | F.coalesce(
                        F.col("watch_adjusted_rate") >= WATCH_RATE, F.lit(False)
                    )
                ),
                "WATCH",
            )
            .otherwise("MONITOR"),
        )
        .withColumn("exposure_band", F.floor(F.col("direct_principal") / EXPOSURE_BAND))
        .withColumn("as_of", F.lit(end))
    )
    return q


MODEL_VERSION = "3.0.2-yarn"
CONFIG_KEYS = (
    "COLS",
    "PEER_LEVELS",
    "MODELS",
    "LIQUID_COL",
    "RECENT",
    "HISTORY",
    "LOOKBACKS",
    "PRIOR",
    "WATCH_PRIOR",
    "MIN_CUSTOMERS",
    "MIN_HISTORY_LOANS",
    "MIN_PEER_CUSTOMERS",
    "MIN_PEER_SHOPS",
    "MAX_PEER_SHARE",
    "EXPOSURE_LIMIT",
    "ABS_RATE",
    "PEER_EXCESS_LIMIT",
    "WATCH_RATE",
    "MIN_FLAGGED_CUSTOMERS",
    "EXPOSURE_BAND",
    "ROBUST_MIN_SHOPS",
    "ROBUST_CAP",
    "TOP_K",
    "SCORE_WEIGHTS",
    "SCORE_THRESHOLD",
    "SEASONAL_THRESHOLDS",
)


def config_version():
    return hashlib.sha256(
        json.dumps({k: globals()[k] for k in CONFIG_KEYS}, sort_keys=True).encode()
    ).hexdigest()[:16]


def required_days():
    return RECENT + max(HISTORY, RECENT + max(LOOKBACKS))


def reporting_dates(first, last, coverage_start, coverage_end, step=7):
    if step < 1 or first > last:
        raise ValueError("Invalid date range or step")
    if first - timedelta(days=required_days()) < coverage_start or last > coverage_end:
        raise ValueError("Requested dates exceed verified source coverage")
    return [first + timedelta(days=i) for i in range(0, (last - first).days + 1, step)]


def run_backtest(
    spark,
    source_provider,
    first,
    last,
    coverage_start,
    coverage_end,
    output_root,
    source_version,
    step=7,
    save_loans=False,
):
    if not output_root or not source_version:
        raise ValueError("Provide approved output root and source version")
    dates = reporting_dates(first, last, coverage_start, coverage_end, step)
    tune_spark(spark)
    version = config_version()
    source_key = hashlib.sha256(source_version.encode()).hexdigest()[:16]
    root = (
        output_root.rstrip("/")
        + "/"
        + MODEL_VERSION
        + "/"
        + version
        + "/"
        + source_key
        + ("/with_loans" if save_loans else "/merchant_only")
    )
    jvm = spark._jvm
    conf = spark._jsc.hadoopConfiguration()

    def exists(path):
        p = jvm.org.apache.hadoop.fs.Path(path)
        return p.getFileSystem(conf).exists(p)

    for end in dates:
        path = root + "/as_of_date=" + end.isoformat()
        if exists(path + "/complete/_SUCCESS"):
            print("Skip completed", end)
            continue
        start = end - timedelta(days=required_days())
        source = source_provider(start, end)
        # Filter before validation and expensive transformations.
        d = F.to_date(src(COLS["date"]))
        source = source.filter((d >= F.lit(start)) & (d < F.lit(end)))
        out = run_engine(source, end)
        try:
            ranked = out["merchant"].join(
                out["investigation"].select("shop", "priority"), "shop", "left"
            )
            tables = {"merchant": ranked, "portfolio": out["portfolio"]}
            if save_loans:
                tables["loans"] = out["loans"]
            for name, frame in tables.items():
                frame.withColumn("model_version", F.lit(MODEL_VERSION)).withColumn(
                    "config_version", F.lit(version)
                ).withColumn("source_version", F.lit(source_version)).write.mode(
                    "overwrite"
                ).parquet(path + "/" + name)
            spark.createDataFrame(
                [(end, version, source_version)],
                "as_of_date date, config_version string, source_version string",
            ).write.mode("overwrite").parquet(path + "/complete")
            print("Completed", end)
        finally:
            out["cache"].close()
    return root
