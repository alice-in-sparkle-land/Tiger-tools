"""Aggregate application-level evidence without exporting identifiers."""


def spark_aggregate(apps, hits):
    """Return bounded counts by decision and exact set of triggered rules.

    Callers must apply eligibility, maturity and availability cutoffs upstream.
    A recorded zero confirmation counts as known, without implying clearance.
    """
    from pyspark.sql import functions as F
    from pyspark.sql.types import NumericType, StringType

    key = "application_id"
    outcomes = {"suspicious": "reviewed", "confirmed": "known", "fpd": "mature"}
    has_amount = "principal" in apps.columns

    def blank(name):
        col = F.col(name)
        return col.isNull() | ~col.rlike(r"\S")

    for frame, field in ((apps, "decision"), (hits, "trigger")):
        for name in (key, field):
            if name not in frame.columns or not isinstance(
                frame.schema[name].dataType, StringType
            ):
                raise ValueError(f"{name} must be a string column")
        if frame.filter(blank(key) | blank(field)).limit(1).count():
            raise ValueError(f"Missing or blank {key} or {field}")

    if apps.groupBy(key).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError("Duplicate application_id")
    if hits.join(apps.select(key), key, "left_anti").limit(1).count():
        raise ValueError("Orphan trigger hits")

    invalid = F.lit(False)
    metrics = [F.count("*").alias("n")]
    for name, denominator in outcomes.items():
        if name not in apps.columns or not isinstance(
            apps.schema[name].dataType, NumericType
        ):
            raise ValueError(f"{name} must be a numeric column")
        col = F.col(name)
        invalid = invalid | (col.isNotNull() & ~col.isin(0, 1))
        metrics.extend(
            [
                F.count(F.when(col == 1, 1)).alias(name),
                F.count(col).alias(denominator),
            ]
        )
    if has_amount:
        if not isinstance(apps.schema["principal"].dataType, NumericType):
            raise ValueError("principal must be numeric")
        amount = F.col("principal").cast("double")
        invalid = invalid | amount.isNull() | (amount < 0) | (amount >= float("inf"))
        metrics.append(F.sum(amount).alias("principal"))
    if apps.filter(invalid).limit(1).count():
        raise ValueError(
            "Expected binary or null outcomes and finite nonnegative principal"
        )

    sets = hits.groupBy(key).agg(
        F.sort_array(F.collect_set("trigger")).alias("triggers")
    )
    fields = [key, "decision", *outcomes]
    if has_amount:
        fields.append("principal")
    grouped = (
        apps.select(*fields)
        .join(sets, key, "left")
        .groupBy("triggers", "decision")
        .agg(*metrics)
    )
    rows = grouped.take(20_001)
    if len(rows) > 20_000:
        raise ValueError("More than 20000 trigger and decision groups")
    result = []
    for row in rows:
        record = row.asDict()
        record["triggers"] = tuple(record["triggers"] or ())
        record.setdefault("principal", None)
        result.append(record)
    return sorted(result, key=lambda item: (item["triggers"], item["decision"]))
