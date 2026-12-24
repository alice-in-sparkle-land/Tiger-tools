"""
fraud_engine.py - weekly fraud monitoring engine driven by a JSON config.

The config is built in fraud_tool.html (Configure tab). Nothing about columns,
segments, metrics or thresholds is hard-coded here: every name comes from the
config. Real column names live only in the config file, which stays inside
your environment.

Usage (PySpark):

    from pyspark.sql import SparkSession
    import fraud_engine as fe

    spark = SparkSession.builder.getOrCreate()
    results = fe.run("fraud_config.json", spark,
                     out_path="fraud_results.json",
                     history_path="incident_history.json")   # optional

Or from a shell:

    python fraud_engine.py fraud_config.json fraud_results.json [incident_history.json]

To look back at a past week (for example a spike two months ago), give any date
in that week. It is judged against the baseline weeks just before it, and the
incident history is left untouched:

    results = fe.run("fraud_config.json", spark, out_path="review_2026-10-14.json",
                     report_week="2026-10-14")
    python fraud_engine.py fraud_config.json review.json --week 2026-10-14

Open fraud_results.json in fraud_tool.html (Report tab) to read the report.
The results file holds only aggregates by segment. If a sample for the
investigation team is configured, application ids go to a separate restricted
CSV, never into the results file.
"""

from __future__ import annotations

import builtins as _bi
import json
import math
import os
import sys
import time
from datetime import datetime, timedelta

import numpy as np

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

# A notebook may have run `from pyspark.sql.functions import *`, which replaces these built-ins.
_sum, _max, _min, _abs, _round = _bi.sum, _bi.max, _bi.min, _bi.abs, _bi.round

ENGINE_VERSION = "1.1"

BASE_AGGS = {"count", "count_distinct", "sum", "mean", "min", "max", "median"}
DERIVED_AGGS = {"ratio", "diff"}
STATUS_RANK = {"red": 3, "amber": 2, "green": 1, "low_volume": 0, "no_data": 0}


# --------------------------------------------------------------------------
# Config
# --------------------------------------------------------------------------

def load_config(path_or_dict) -> dict:
    """Read the config file (or accept an already-loaded dict) and fill defaults."""
    if isinstance(path_or_dict, dict):
        cfg = json.loads(json.dumps(path_or_dict))
    else:
        with open(path_or_dict, "r", encoding="utf-8") as fh:
            cfg = json.load(fh)
    cfg.setdefault("columns", {})
    cfg.setdefault("filters", [])
    cfg.setdefault("derived", [])
    cfg.setdefault("dimensions", [{"name": "All", "columns": []}])
    cfg.setdefault("metrics", [])
    t = cfg.setdefault("time", {})
    t.setdefault("week_start", "monday")
    t.setdefault("baseline_weeks", 4)
    t.setdefault("report_week", "")
    a = cfg.setdefault("alerts", {})
    a.setdefault("red_pct", 0.5)
    a.setdefault("amber_pct", 0.15)
    a.setdefault("watch_ratio", 0.7)
    a.setdefault("min_volume", 0)
    cfg.setdefault("triggers", {"format": "none"})
    cfg.setdefault("strategy", {})
    cfg.setdefault("investigation", {})
    cfg.setdefault("actions", [])
    cfg.setdefault("incidents", {})
    cfg.setdefault("report", {"top_incidents": 3})
    return cfg


def check_config(cfg: dict) -> tuple[dict, list[str], list[str]]:
    """Make the config follow the columns you declared, before Spark starts.

    Returns (cleaned config, errors, notes).
    Anything built on a column that is not declared is switched off, down the chain: a derived
    column, the metrics built on it, the metrics built on those, segment levels, levers, triggers,
    and every investigation, action or report choice that names them. Each one gets a note.
    The run stops (errors) only when: the date column is not declared, a filter uses a column that is
    not declared (dropping it would change which applications every number covers), a definition is
    incomplete or broken (unknown calculation, duplicate id, a ratio naming something that is not a
    metric), or nothing is left to report on.
    A column is declared when it has a real column name. An empty mapping nothing uses is ignored.
    """
    cfg = json.loads(json.dumps(cfg))
    errs, notes = [], []
    declared = {a for a, r in cfg["columns"].items() if r not in (None, "", "<column>")}
    known = set(declared) | {"WEEK"}
    off_cols: dict = {}          # column made by the config but switched off -> root columns it needs
    fmt_needs = lambda n: ", ".join(sorted(n))

    def need(c) -> set:
        if not c:
            return {"(empty)"}
        if c in known:
            return set()
        if c in off_cols:
            return off_cols[c]
        if str(c).startswith("LEVER_EDGE__"):
            return set()
        if str(c).startswith("TRG__"):
            return set() if "ANY_TRIGGER" in known else off_cols.get("ANY_TRIGGER", {"TRIGGERS"})
        return {c}

    def need_conds(conds) -> set:
        out = set()
        for c in conds or []:
            out |= need(c.get("column"))
        return out

    # --- the run stops on these ---
    if not (cfg.get("source", {}) or {}).get("table") and not cfg.get("_df_given"):
        errs.append("Basics: the table or path is empty.")
    dc = cfg["time"].get("date_column")
    if need(dc):
        errs.append(f"Time: date column '{dc or '(empty)'}' is not declared.")
    for c in cfg["filters"]:
        if need(c.get("column")):
            errs.append(f"Filter: column '{c.get('column') or '(empty)'}' is not declared. Declare it or remove the filter.")

    # --- triggers ---
    trig = cfg.setdefault("triggers", {"format": "none"})
    tf = trig.get("format", "none")
    if tf == "concat" and need(trig.get("column")):
        notes.append(f"Off: triggers (needs {trig.get('column') or 'a trigger column'}).")
        off_cols["ANY_TRIGGER"] = need(trig.get("column"))
        trig["format"] = "none"
    elif tf == "flags" and trig.get("flags"):
        known.add("ANY_TRIGGER")
        known |= {_trig_col(n) for n in trig["flags"]}
    elif tf == "concat":
        known.add("ANY_TRIGGER")
    else:
        off_cols["ANY_TRIGGER"] = {"TRIGGERS"}

    # --- derived columns, in order ---
    names = [d.get("name") for d in cfg["derived"]]
    dups = sorted({n for n in names if names.count(n) > 1})
    if dups:
        errs.append("Derived columns: duplicate names " + ", ".join(map(str, dups)) + ".")
    keep_derived = []
    for d in cfg["derived"]:
        typ = d.get("type", "condition")
        srcs = {"condition": [], "shared": [d.get("column")], "shared_count": [d.get("column")],
                "bucket": [d.get("column")], "days_between": [d.get("start"), d.get("end")]}.get(typ)
        if srcs is None:
            errs.append(f"Derived {d.get('name')}: unknown type '{typ}'.")
            continue
        if typ == "bucket" and not d.get("edges"):
            errs.append(f"Derived {d.get('name')}: no cut points.")
        n = need_conds(d.get("where"))
        for c in srcs:
            n |= need(c)
        if n:
            off_cols[d.get("name")] = n
            notes.append(f"Off: derived column {d.get('name')} (needs {fmt_needs(n)}).")
        else:
            known.add(d.get("name"))
            keep_derived.append(d)
    cfg["derived"] = keep_derived

    # --- levers ---
    s = cfg.setdefault("strategy", {})
    levers, lever_ids = [], {}
    for lv in s.get("levers", []) or []:
        n = need(lv.get("column")) | need_conds(lv.get("where"))
        ids = {f"lever_{lv.get('name')}_{k}" for k in ("mean", "edge_n", "base_n", "edge_share")}
        for i in ids:
            lever_ids[i] = n
        if n:
            notes.append(f"Off: lever {lv.get('name')} (needs {fmt_needs(n)}).")
        else:
            levers.append(lv)
    s["levers"] = levers

    # --- metrics, following ratios and differences ---
    ids = [m.get("id") for m in cfg["metrics"]]
    dupm = sorted({i for i in ids if ids.count(i) > 1}, key=str)
    if dupm:
        errs.append("Metrics: duplicate ids " + ", ".join(map(str, dupm)) + ".")
    mdef = {m.get("id"): m for m in cfg["metrics"]}
    memo: dict = {}

    def metric_needs(i, stack=()):
        """Root columns a metric needs (empty set = on); None = not a metric at all."""
        if i in memo:
            return memo[i]
        if i in lever_ids:
            return lever_ids[i]
        if isinstance(i, str) and i.startswith("trg_") and i.endswith("_n") and i not in mdef:
            return set() if "ANY_TRIGGER" in known else off_cols.get("ANY_TRIGGER", {"TRIGGERS"})
        m = mdef.get(i)
        if m is None or i in stack:
            return None
        agg = m.get("agg")
        n = need_conds(m.get("where")) if agg not in DERIVED_AGGS else set()
        if agg in BASE_AGGS - {"count"} and m.get("column"):
            n |= need(m.get("column"))
        if agg in DERIVED_AGGS:
            for k in ("numerator", "denominator") if agg == "ratio" else ("left", "right"):
                sub = metric_needs(m.get(k), stack + (i,))
                if sub is not None:
                    n |= sub
        memo[i] = n
        return n

    keep_metrics = []
    for m in cfg["metrics"]:
        mid, agg = m.get("id"), m.get("agg")
        if agg not in BASE_AGGS | DERIVED_AGGS:
            errs.append(f"Metric {mid}: unknown calculation '{agg}'.")
            continue
        if agg in BASE_AGGS - {"count"} and not m.get("column"):
            errs.append(f"Metric {mid}: '{agg}' needs a column.")
            continue
        broken = False
        if agg in DERIVED_AGGS:
            for k in ("numerator", "denominator") if agg == "ratio" else ("left", "right"):
                if metric_needs(m.get(k), (mid,)) is None:
                    errs.append(f"Metric {mid}: {k} '{m.get(k) or '(empty)'}' is not a metric.")
                    broken = True
        if broken:
            continue
        n = metric_needs(mid)
        if n:
            notes.append(f"Off: metric {mid} (needs {fmt_needs(n)}).")
        else:
            keep_metrics.append(m)
    cfg["metrics"] = keep_metrics
    idset = {m.get("id") for m in keep_metrics} | {i for i, n in lever_ids.items() if not n}
    if "ANY_TRIGGER" in known:
        idset.add("trg_any_n")
    is_metric = lambda x: x in idset or (isinstance(x, str) and x.startswith("trg_") and x.endswith("_n") and "ANY_TRIGGER" in known)
    ok = lambda c: bool(c) and not need(c)
    bad_conds = lambda conds: [c.get("column") or "(empty)" for c in conds or [] if need(c.get("column"))]

    # --- segment levels ---
    dims = []
    for d in cfg["dimensions"]:
        n = set()
        for c in d.get("columns", []) or []:
            n |= need(c)
        if n:
            notes.append(f"Off: segment level '{d.get('name')}' (needs {fmt_needs(n)}).")
        else:
            dims.append(d)
    cfg["dimensions"] = dims
    if not dims:
        errs.append("Segments: no segment level is left on. Declare its columns or add one.")
    if not keep_metrics:
        errs.append("Metrics: no metric is left on.")

    # --- optional parts that name a column or metric: skipped with a note ---
    a = cfg["alerts"]
    if a.get("volume_metric") and not is_metric(a["volume_metric"]):
        notes.append(f"Alert rules: volume metric '{a['volume_metric']}' is off, so the minimum volume rule is off.")
        a["volume_metric"] = ""
    if s.get("score_column") and not ok(s["score_column"]):
        notes.append(f"Underwriting changes: score column '{s['score_column']}' not declared, so the score mix check (PSI) is skipped.")
        s["score_column"] = ""
    if bad_conds(s.get("approved_where")):
        notes.append("Underwriting changes: approved population uses " + ", ".join(bad_conds(s.get("approved_where"))) + ", not declared, so PSI covers applicants only.")
        s["approved_where"] = []
    dim_names = [d["name"] for d in cfg["dimensions"]]
    levels = strategy_levels(cfg, all_names=True)
    off_lv = [x for x in levels if x not in dim_names]
    if off_lv:
        notes.append("Underwriting changes: segment level " + ", ".join(off_lv) + " is off, so it is not checked.")
    s["dimensions"] = [x for x in levels if x in dim_names] or dim_names[:1]
    s.pop("dimension", None)
    drop = [x for x in s.get("step_metrics", []) or [] if not is_metric(x)]
    if drop:
        notes.append("Underwriting changes: step metrics " + ", ".join(drop) + " are off and are skipped.")
        s["step_metrics"] = [x for x in s.get("step_metrics", []) if is_metric(x)]

    iv = cfg.setdefault("investigation", {})
    for key, label in (("drill_columns", "drill-down"), ("cluster_columns", "cluster"), ("merge_on", "merge")):
        drop = [c for c in iv.get(key, []) or [] if not ok(c)]
        if drop:
            notes.append(f"Investigation: {label} on " + ", ".join(drop) + " skipped (not declared).")
            iv[key] = [c for c in iv.get(key, []) if ok(c)]
    hist = {}
    for k, cols in (iv.get("history_columns", {}) or {}).items():
        if not ok(k):
            notes.append(f"Investigation: history for {k} skipped ({k} not declared).")
            continue
        good = [c for c in cols or [] if ok(c)]
        if len(good) < len(cols or []):
            notes.append(f"Investigation: history for {k} leaves out " + ", ".join(c for c in cols if not ok(c)) + " (not declared).")
        if good:
            hist[k] = good
    iv["history_columns"] = hist
    if iv.get("fraud_flag_column") and not ok(iv["fraud_flag_column"]):
        notes.append(f"Investigation: fraud signal column '{iv['fraud_flag_column']}' not declared, so clusters show no fraud rate.")
        iv["fraud_flag_column"] = ""
    # which applications already went to investigators: INV_SENT unless the config names another column
    if iv.get("sent_column") and not ok(iv["sent_column"]):
        notes.append(f"Investigation: sent-to-investigators column '{iv['sent_column']}' not declared, so cases cannot be marked as already investigated.")
        iv["sent_column"] = ""
    elif not iv.get("sent_column"):
        iv["sent_column"] = "INV_SENT" if "INV_SENT" in declared else ""
    drop = [x for x in iv.get("fraud_signal_metrics", []) or [] if not is_metric(x)]
    if drop:
        notes.append("Investigation: fraud signal metrics " + ", ".join(drop) + " are off and are skipped.")
        iv["fraud_signal_metrics"] = [x for x in iv["fraud_signal_metrics"] if is_metric(x)]
    if int(iv.get("sample_size", 0) or 0):
        miss = ([] if ok(iv.get("sample_id_column")) else [iv.get("sample_id_column") or "(empty)"]) + bad_conds(iv.get("sample_where"))
        if miss:
            notes.append("Investigation: sample for investigators skipped (" + ", ".join(miss) + " not declared).")
            iv["sample_size"] = 0
        elif iv.get("sample_rank_column") and not ok(iv["sample_rank_column"]):
            notes.append(f"Investigation: sample not ranked ({iv['sample_rank_column']} not declared).")
            iv["sample_rank_column"] = ""

    acts = []
    for act in cfg.get("actions", []) or []:
        name = act.get("name") or act.get("entity_column")
        miss = [c or "(empty)" for c in (act.get("entity_column"), act.get("date_column")) if not ok(c)]
        if miss or not is_metric(act.get("metric")):
            why = ", ".join(miss) + " not declared" if miss else f"metric '{act.get('metric') or '(empty)'}' is off"
            notes.append(f"Actions: '{name}' skipped ({why}).")
            continue
        for k, label in (("type_column", "split by type"), ("neighbor_column", "neighbour check")):
            if act.get(k) and not ok(act[k]):
                notes.append(f"Actions: '{name}' without {label} ({act[k]} not declared).")
                act[k] = ""
        acts.append(act)
    cfg["actions"] = acts

    ic = cfg.setdefault("incidents", {})
    ic.pop("likelihood_metric", None)   # older configs: fed the expected loss, which is gone
    if ic.get("exposure_metric") and not is_metric(ic["exposure_metric"]):
        notes.append(f"Incidents: exposure metric '{ic['exposure_metric']}' is off, so incidents show no amount at risk and are not ranked by it.")
        ic["exposure_metric"] = ""
    rp = cfg.setdefault("report", {})
    for k in ("headline_metrics", "capacity_metrics"):
        drop = [x for x in rp.get(k, []) or [] if not is_metric(x)]
        if drop:
            notes.append(f"Report: {k.replace('_', ' ')} " + ", ".join(drop) + " are off and are left out.")
            rp[k] = [x for x in rp[k] if is_metric(x)]
    drop = [x for x in rp.get("trend_dimensions", []) or [] if x not in dim_names]
    if drop:
        notes.append("Report: trend segment levels " + ", ".join(drop) + " do not exist and are left out.")
        rp["trend_dimensions"] = [x for x in rp["trend_dimensions"] if x in dim_names]

    # empty mappings nothing uses are ignored; used ones are already reported above
    for alias in [x for x, r in cfg["columns"].items() if x not in declared]:
        del cfg["columns"][alias]
    return cfg, errs, notes


def validate_config(cfg: dict, available_aliases: set | None = None) -> list[str]:
    """Problems that stop the run (kept for older callers; see check_config)."""
    return check_config(cfg)[1]


class _KnownCols(set):
    """Aliases, derived columns, and auto columns made by the engine (TRG__*, LEVER_EDGE__*)."""
    def __contains__(self, item):
        return set.__contains__(self, item) or str(item).startswith(("TRG__", "LEVER_EDGE__"))


def _trig_col(name: str) -> str:
    safe = "".join(ch if ch.isalnum() else "_" for ch in str(name))
    return f"TRG__{safe}"


# --------------------------------------------------------------------------
# Loading and preparing data
# --------------------------------------------------------------------------

def load_data(spark: SparkSession, cfg: dict, df: DataFrame | None = None) -> DataFrame:
    """Read the source and rename real columns to the config aliases."""
    if df is None:
        df = read_source(spark, cfg)
    return _select_columns(df, cfg)


def read_source(spark: SparkSession, cfg: dict) -> DataFrame:
    """The source table or files as they are (real column names), read lazily."""
    src = cfg.get("source", {})
    fmt = (src.get("format") or "table").lower()
    path = src.get("table") or src.get("path")
    if not path:
        raise ValueError("source.table is not set in the config.")
    if fmt == "table":
        return spark.table(path)
    if fmt == "csv":
        return spark.read.option("header", True).option("inferSchema", True).csv(path)
    return spark.read.format(fmt).load(path)


def _select_columns(df: DataFrame, cfg: dict) -> DataFrame:
    """Rename the real columns in use to the fixed names; stop if one is missing."""
    real_cols = set(df.columns)
    used = used_aliases(cfg)
    missing = [f"{a} -> {r}" for a, r in cfg["columns"].items() if r and a in used and r not in real_cols]
    if missing:
        lower = {c.lower(): c for c in real_cols}
        hints = [f"{m} (did you mean '{lower[m.split(' -> ')[1].strip().lower()]}'?)" if m.split(" -> ")[1].strip().lower() in lower else m for m in missing]
        raise ValueError("These mapped columns were not found in the data: " + ", ".join(hints))
    keep = [F.col(f"`{r}`").alias(a) for a, r in cfg["columns"].items() if r and a in used]
    trig = cfg.get("triggers", {})
    if trig.get("format") == "flags":
        for name, real in (trig.get("flags") or {}).items():
            if real not in real_cols:
                raise ValueError(f"Trigger flag column '{real}' for trigger '{name}' was not found.")
            keep.append(F.col(f"`{real}`").alias(_trig_col(name)))
    return df.select(*keep)


def used_aliases(cfg: dict) -> set:
    """Fixed names the config actually uses anywhere (metrics, segments, rules...).
    Only these columns are read, so a wide table costs no more than the columns you use."""
    found = set()

    def walk(o):
        if isinstance(o, dict):
            for k, v in o.items():
                found.add(str(k))
                walk(v)
        elif isinstance(o, (list, tuple)):
            for v in o:
                walk(v)
        elif isinstance(o, str):
            found.add(o)

    walk({k: v for k, v in cfg.items() if k != "columns"})
    return {a for a in cfg["columns"] if a in found}


def _cond(c: dict):
    """One condition -> Spark Column."""
    col = F.col(c["column"])
    op = c.get("op", "eq")
    vals = c.get("values")
    if vals is None:
        vals = c.get("value")
    if isinstance(vals, str) and op in ("in", "not_in"):
        vals = [v.strip() for v in vals.split(",") if v.strip() != ""]
    if not isinstance(vals, list):
        vals = [vals]
    v0 = vals[0] if vals else None
    if op == "eq":
        return col == F.lit(v0)
    if op == "ne":
        return col != F.lit(v0)
    if op == "in":
        return col.isin(vals)
    if op == "not_in":
        return ~col.isin(vals)
    if op == "gt":
        return col > F.lit(v0)
    if op == "gte":
        return col >= F.lit(v0)
    if op == "lt":
        return col < F.lit(v0)
    if op == "lte":
        return col <= F.lit(v0)
    if op == "is_null":
        return col.isNull()
    if op == "not_null":
        return col.isNotNull()
    if op == "is_true":
        return col.cast("string").isin("1", "true", "True", "TRUE", "Y", "y", "yes")
    if op == "is_false":
        return ~col.cast("string").isin("1", "true", "True", "TRUE", "Y", "y", "yes") | col.isNull()
    if op == "contains":
        return col.cast("string").contains(str(v0))
    if op == "col_gte":
        return col >= F.col(v0)
    if op == "col_lt":
        return col < F.col(v0)
    raise ValueError(f"Unknown condition operator '{op}'.")


def where_expr(conds, logic: str = "all"):
    """All conditions must hold (logic='all') or any one of them (logic='any')."""
    if not conds:
        return F.lit(True)
    e = None
    for c in conds:
        x = F.coalesce(_cond(c), F.lit(False))
        e = x if e is None else ((e | x) if logic == "any" else (e & x))
    return e


def add_triggers(df: DataFrame, cfg: dict) -> tuple[DataFrame, list[str]]:
    """Normalise triggers to one 0/1 column per trigger (TRG__<name>) plus ANY_TRIGGER."""
    trig = cfg.get("triggers", {})
    fmt = trig.get("format", "none")
    names: list[str] = []
    if fmt == "concat":
        col = trig.get("column")
        sep = trig.get("separator", ",")
        if not col:
            raise ValueError("triggers.column is not set for the concat format.")
        arr = F.expr(f"filter(transform(split(coalesce(cast(`{col}` as string), ''), '{_re_escape(sep)}'), x -> trim(x)), x -> x != '')")
        df = df.withColumn("__trg_arr", arr)
        names = sorted(r[0] for r in df.select(F.explode("__trg_arr").alias("t")).distinct().collect())
        for n in names:
            df = df.withColumn(_trig_col(n), F.array_contains("__trg_arr", n).cast("int"))
        df = df.withColumn("ANY_TRIGGER", (F.size("__trg_arr") > 0).cast("int")).drop("__trg_arr")
    elif fmt == "flags":
        names = list((trig.get("flags") or {}).keys())
        cols = [_trig_col(n) for n in names]
        for c in cols:
            df = df.withColumn(c, F.coalesce(F.col(c).cast("int"), F.lit(0)))
        any_expr = F.greatest(*[F.col(c) for c in cols]) if len(cols) > 1 else (F.col(cols[0]) if cols else F.lit(0))
        df = df.withColumn("ANY_TRIGGER", any_expr.cast("int"))
    else:
        df = df.withColumn("ANY_TRIGGER", F.lit(0))
    return df, names


def _re_escape(s: str) -> str:
    out = ""
    for ch in s:
        out += ("\\\\" + ch) if ch in ".^$*+?()[]{}|\\" else ch
    return out.replace("'", "\\'")


def add_derived(df: DataFrame, cfg: dict) -> DataFrame:
    """Derived columns defined in the config.

    type 'condition'   : 1/0 flag where all conditions hold
    type 'shared'      : 1/0 flag where the value of `column` is used by at least
                         `min_count` applications in the loaded window (rings).
                         Empty values and `ignore_values` (dummy phones...) never count.
    type 'shared_count': how many applications share this value of `column`
    type 'bucket'      : label from numeric `column` cut at `edges`
    type 'days_between': whole days from `start` column to `end` column
    """
    for d in cfg["derived"]:
        name, typ = d["name"], d.get("type", "condition")
        if typ == "condition":
            df = df.withColumn(name, where_expr(d.get("where"), d.get("logic", "all")).cast("int"))
        elif typ in ("shared", "shared_count"):
            # Count applications per value with a groupBy and join it back. A window would send every
            # empty value (and dummy values such as 0000000) to one task, which can run out of memory.
            c = d["column"]
            keep = F.col(c).isNotNull()
            ignore = [v for v in (d.get("ignore_values") or []) if v not in (None, "")]
            if ignore:
                keep = keep & ~F.col(c).cast("string").isin([str(v) for v in ignore])
            tmp = f"__cnt__{name}"
            counts = df.where(keep).groupBy(c).agg(F.count(F.lit(1)).alias(tmp))
            if ignore:
                counts = counts.where(~F.col(c).cast("string").isin([str(v) for v in ignore]))
            df = df.join(counts, on=c, how="left")
            if typ == "shared_count":
                df = df.withColumn(name, F.col(tmp)).drop(tmp)
            else:
                df = df.withColumn(name, F.coalesce((F.col(tmp) >= int(d.get("min_count", 3))).cast("int"), F.lit(0))).drop(tmp)
        elif typ == "bucket":
            edges = [float(x) for x in d["edges"]]
            c = F.col(d["column"])
            e = F.when(c.isNull(), F.lit(None))
            labels = d.get("labels") or []
            prev = None
            for i, edge in enumerate(edges):
                lab = labels[i] if i < len(labels) else (f"<{edge:g}" if prev is None else f"{prev:g}-{edge:g}")
                e = e.when(c < edge, F.lit(lab))
                prev = edge
            last = labels[len(edges)] if len(labels) > len(edges) else f">={edges[-1]:g}"
            df = df.withColumn(name, e.otherwise(F.lit(last)))
        elif typ == "days_between":
            df = df.withColumn(name, F.datediff(F.col(d["end"]), F.col(d["start"])))
        else:
            raise ValueError(f"Unknown derived column type '{typ}'.")
    return df


def prepare(df: DataFrame, cfg: dict) -> tuple[DataFrame, list[str], dict]:
    """Filters, week column, triggers, derived columns, lever helper columns."""
    t = cfg["time"]
    df = df.withColumn("__date", F.to_date(F.col(t["date_column"])))
    if cfg["filters"]:
        df = df.where(where_expr(cfg["filters"]))
    df, trig_names = add_triggers(df, cfg)
    # week start date (Monday by default)
    if t.get("week_start", "monday").lower() == "sunday":
        df = df.withColumn("WEEK", F.date_sub(F.next_day(F.col("__date"), "Sun"), 7))
    else:
        df = df.withColumn("WEEK", F.date_trunc("week", F.col("__date")).cast("date"))
    lb = t.get("lookback_weeks")
    if lb:
        # matured / pooled metrics need their own window plus a baseline before it
        nb_ = int(t.get("baseline_weeks", 4))
        need = [math.ceil((int(m.get("maturity_days") or (42 if m.get("coverage_min") else 0)) + 6) / 7)
                + _max(_max(1, int(m.get("pool_weeks") or 1)) + nb_, _trend_cfg(m)[0] + _trend_cfg(m)[1])
                for m in cfg.get("metrics", []) if is_windowed(m)]
        if need and _max(need) > int(lb):
            lb = _max(need)
        # the window counts back from the chosen report week, or from the latest week in the data.
        # Weeks after a past report week are kept, so FPD30/FPD60 maturity is judged on today's data.
        anchor = _week_start(t["report_week"], t.get("week_start", "monday")).date() if t.get("report_week") else df.agg(F.max("WEEK")).collect()[0][0]
        if anchor:
            df = df.where(F.col("WEEK") >= F.lit(anchor - timedelta(weeks=int(lb) - 1)))
    df = add_derived(df, cfg)
    df, lever_info = add_lever_columns(df, cfg)
    return df, trig_names, lever_info


# --------------------------------------------------------------------------
# Levers (product strategy settings: down payment, limit, amount, term...)
# --------------------------------------------------------------------------

def add_lever_columns(df: DataFrame, cfg: dict) -> tuple[DataFrame, dict]:
    """For each lever, add a 0/1 column that marks rows sitting at the edge value
    (the minimum down payment, the maximum limit...), and register two metrics:
    the lever mean and the share of rows at the edge."""
    info = {}
    for lv in cfg.get("strategy", {}).get("levers", []) or []:
        name, col = lv["name"], lv["column"]
        scope = where_expr(lv.get("where"))
        edge = lv.get("edge", "min")
        edge_val = lv.get("edge_value")
        if edge_val in (None, ""):
            agg = F.min if edge == "min" else F.max
            edge_val = df.where(scope).agg(agg(F.col(col))).collect()[0][0]
        edge_val = float(edge_val) if edge_val is not None else None
        tol = float(lv.get("tolerance", 0) or 0)
        flag = f"LEVER_EDGE__{name}"
        if edge_val is None:
            df = df.withColumn(flag, F.lit(None).cast("int"))
        elif edge == "min":
            df = df.withColumn(flag, F.when(scope & F.col(col).isNotNull(), (F.col(col) <= edge_val + tol).cast("int")))
        else:
            df = df.withColumn(flag, F.when(scope & F.col(col).isNotNull(), (F.col(col) >= edge_val - tol).cast("int")))
        info[name] = {"column": col, "edge": edge, "edge_value": edge_val, "flag": flag, "where": lv.get("where") or []}
    return df, info


def lever_metrics(cfg: dict, lever_info: dict) -> list[dict]:
    out = []
    for name, li in lever_info.items():
        out.append({"id": f"lever_{name}_mean", "label": f"{name}: average", "agg": "mean",
                    "column": li["column"], "where": li["where"], "format": "num", "alert": "none",
                    "group": "lever", "auto": True})
        out.append({"id": f"lever_{name}_edge_n", "label": f"{name}: at {li['edge']}", "agg": "sum",
                    "column": li["flag"], "where": [], "format": "int", "alert": "none", "auto": True, "hidden": True})
        out.append({"id": f"lever_{name}_base_n", "label": f"{name}: rows", "agg": "count",
                    "where": li["where"] + [{"column": li["column"], "op": "not_null"}], "format": "int",
                    "alert": "none", "auto": True, "hidden": True})
        out.append({"id": f"lever_{name}_edge_share", "label": f"{name}: share at {li['edge']} ({_nice(li['edge_value'])})" if li["edge_value"] is not None else f"{name}: share at edge",
                    "agg": "ratio", "numerator": f"lever_{name}_edge_n", "denominator": f"lever_{name}_base_n",
                    "format": "pct", "alert": "none", "group": "lever", "auto": True})
    return out


def _nice(v):
    return f"{v:,.0f}" if _abs(v) >= 1000 else f"{v:g}"


def trigger_metrics(trig_names: list[str]) -> list[dict]:
    out = [{"id": "trg_any_n", "label": "Applications hitting any trigger", "agg": "sum", "column": "ANY_TRIGGER",
            "format": "int", "alert": "none", "auto": True, "group": "trigger"}]
    for n in trig_names:
        out.append({"id": f"trg_{_trig_col(n)[5:]}_n", "label": f"Trigger {n}: hits", "agg": "sum",
                    "column": _trig_col(n), "format": "int", "alert": "none", "auto": True,
                    "group": "trigger", "trigger": n, "hidden": True})
    return out


# --------------------------------------------------------------------------
# Metrics
# --------------------------------------------------------------------------

def all_metrics(cfg: dict, trig_names, lever_info) -> list[dict]:
    ms = list(cfg["metrics"])
    ids = {m["id"] for m in ms}
    for m in trigger_metrics(trig_names) + lever_metrics(cfg, lever_info):
        if m["id"] not in ids:
            ms.append(m)
            ids.add(m["id"])
    return ms


def _base_agg_expr(m: dict):
    cond = where_expr(m.get("where"), m.get("logic", "all"))
    agg = m["agg"]
    if agg == "count":
        return F.sum(F.when(cond, 1).otherwise(0))
    c = F.col(m["column"])
    v = F.when(cond, c)
    if agg == "count_distinct":
        return F.countDistinct(v)
    if agg == "sum":
        return F.sum(v.cast("double"))
    if agg == "mean":
        return F.avg(v.cast("double"))
    if agg == "min":
        return F.min(v)
    if agg == "max":
        return F.max(v)
    if agg == "median":
        return F.percentile_approx(v.cast("double"), 0.5)
    raise ValueError(agg)


def compute_metrics(df: DataFrame, metrics: list[dict], group_cols: list[str]) -> pd.DataFrame:
    """Aggregate every metric by group_cols (+ WEEK). Returns a wide pandas frame."""
    base = [m for m in metrics if m["agg"] in BASE_AGGS]
    exprs = [_base_agg_expr(m).alias(m["id"]) for m in base]
    pdf = df.groupBy(*(group_cols + ["WEEK"])).agg(*exprs).toPandas()
    for m in base:
        pdf[m["id"]] = pd.to_numeric(pdf[m["id"]], errors="coerce")
    _add_derived_metrics(pdf, metrics)
    pdf["WEEK"] = pd.to_datetime(pdf["WEEK"])
    return pdf


def _add_derived_metrics(pdf: pd.DataFrame, metrics: list[dict]):
    pending = [m for m in metrics if m["agg"] in DERIVED_AGGS]
    for _ in range(len(pending) + 1):
        left = []
        for m in pending:
            a, b = (m.get("numerator"), m.get("denominator")) if m["agg"] == "ratio" else (m.get("left"), m.get("right"))
            if a in pdf.columns and b in pdf.columns:
                if m["agg"] == "ratio":
                    den = pdf[b].where(pdf[b] != 0)
                    pdf[m["id"]] = pdf[a] / den
                else:
                    pdf[m["id"]] = pdf[a] - pdf[b]
            else:
                left.append(m)
        pending = left
        if not pending:
            break
    for m in pending:
        pdf[m["id"]] = float("nan")


def apply_maturity(pdf: pd.DataFrame, metrics: list[dict], max_date) -> None:
    """Blank out metrics whose cohort is too young to have matured (FPD30, FPD60...)."""
    max_date = pd.Timestamp(max_date)
    for m in metrics:
        days = m.get("maturity_days")
        if days:
            cutoff = max_date - pd.Timedelta(days=int(days) + 6)
            pdf.loc[pdf["WEEK"] > cutoff, m["id"]] = float("nan")


def segment_label(row, cols) -> str:
    if not cols:
        return "All"
    return " | ".join(f"{c}={row[c]}" for c in cols)


def _labels(p: pd.DataFrame, cols: list) -> pd.Series:
    """Vectorised segment_label for a whole frame."""
    if not cols:
        return pd.Series(["All"] * len(p), index=p.index, dtype=object)
    out = None
    for c in cols:
        part = c + "=" + p[c].astype(object).map(str)
        out = part if out is None else out + " | " + part
    return out


def to_long(pdf: pd.DataFrame, dim: dict, metrics: list[dict]) -> pd.DataFrame:
    cols = dim.get("columns", [])
    p = pdf.copy()
    p["segment"] = _labels(p, cols)
    ids = [m["id"] for m in metrics if m["id"] in p.columns]
    long = p.melt(id_vars=["segment", "WEEK"] + cols, value_vars=ids, var_name="metric", value_name="value")
    long["dimension"] = dim["name"]
    return long


# --------------------------------------------------------------------------
# Baselines and status
# --------------------------------------------------------------------------

def _week_start(day, week_start: str = "monday") -> pd.Timestamp:
    """Any date -> the first day of its week, so any day in the week of interest can be given."""
    ts = pd.Timestamp(day).normalize()
    back = ts.weekday() if week_start.lower() != "sunday" else (ts.weekday() + 1) % 7
    return ts - pd.Timedelta(days=back)


def pick_report_week(pdf_all: pd.DataFrame, cfg: dict, max_date) -> pd.Timestamp:
    rw = cfg["time"].get("report_week")
    if rw:
        return _week_start(rw, cfg["time"].get("week_start", "monday"))
    weeks = sorted(pdf_all["WEEK"].dropna().unique())
    if not weeks:
        raise ValueError("No data in the selected window.")
    last = pd.Timestamp(weeks[-1])
    # the last week is partial if data stops before its Sunday
    if pd.Timestamp(max_date) < last + pd.Timedelta(days=6) and len(weeks) > 1:
        return pd.Timestamp(weeks[-2])
    return last


def is_windowed(m: dict) -> bool:
    """Judged on its own weeks rather than the report week: outcomes that take time to be seen."""
    return bool(m.get("maturity_days") or m.get("coverage_min") or int(m.get("pool_weeks") or 1) > 1)


def _trend_cfg(m: dict) -> tuple[int, int]:
    """(rising weeks, reference weeks) for a windowed metric; 0 switches a check off."""
    t = m.get("trend_weeks")
    t = 4 if t is None or t == "" else int(t)
    rm = m.get("reference_months")
    rm = 3 if rm is None or rm == "" else float(rm)
    return t, int(_round(rm * 52 / 12))


def observed_weeks(data: DataFrame, metrics: list[dict], report_week) -> dict:
    """For rates with coverage_min: the latest week (up to the report week) where the observed
    loans (the rate's denominator) are at least coverage_min of coverage_of (e.g. approved),
    over the whole table. Returns {metric id: {"week", "coverage"} or {"week": None, ...}}."""
    mdef = {m["id"]: m for m in metrics}
    todo = [m for m in metrics if m.get("coverage_min") and m.get("agg") == "ratio"
            and m.get("denominator") in mdef and m.get("coverage_of") in mdef]
    if not todo:
        return {}
    need = {}
    for m in todo:
        for k in (m["denominator"], m["coverage_of"]):
            if mdef[k]["agg"] in BASE_AGGS:
                need[k] = mdef[k]
    tot = compute_metrics(data, list(need.values()), []).sort_values("WEEK")
    tot = tot[tot["WEEK"] <= pd.Timestamp(report_week)]
    out = {}
    for m in todo:
        d, c = m["denominator"], m["coverage_of"]
        if d not in tot or c not in tot:
            continue
        with np.errstate(divide="ignore", invalid="ignore"):
            cov = tot[d] / tot[c].where(tot[c] > 0)
        ok = tot.loc[cov >= float(m["coverage_min"]), "WEEK"]
        last_cov = cov.iloc[-1] if len(cov) else np.nan
        if ok.empty:
            out[m["id"]] = {"week": None, "coverage": None if pd.isna(last_cov) else float(last_cov)}
        else:
            w = pd.Timestamp(ok.max())
            out[m["id"]] = {"week": w, "coverage": float(cov[tot["WEEK"] == w].iloc[0])}
    return out


def _windowed(long: pd.DataFrame, metrics: list[dict], report_week, nb: int, ends: dict | None = None) -> pd.DataFrame:
    """Metrics that are not judged on the report week alone (FPD0 / FPD30 / FPD60...):
    - judged week: the latest well-observed week (`ends`, from coverage_min), else the latest
      matured week (maturity_days), else the report week;
    - pool_weeks N > 1: the last N judged weeks pooled (sum of cases / sum of loans);
      baseline: the nb weeks before them, pooled the same way.
    For ratio metrics two more checks (see evaluate):
    - rising: the weekly rate went the same way every week over the last trend_weeks weeks;
    - level: the last trend_weeks weeks pooled vs the reference_months before them pooled.
    One row per segment and metric."""
    keys = ["dimension", "segment"]
    rw = pd.Timestamp(report_week)
    ends = ends or {}
    first_week = pd.Timestamp(long["WEEK"].min()) if not long.empty else rw
    W7 = pd.Timedelta(weeks=1)
    out = []
    for m in metrics:
        if not is_windowed(m):
            continue
        k = _max(1, int(m.get("pool_weeks") or 1))
        mid = m["id"]
        if mid in ends:
            if ends[mid]["week"] is None:
                continue
            end = pd.Timestamp(ends[mid]["week"])
        else:
            sub = long[(long["metric"] == mid) & (long["WEEK"] <= rw)]
            ok = sub.loc[sub["value"].notna(), "WEEK"]
            if ok.empty:
                continue
            end = pd.Timestamp(ok.max())
        start = end - (k - 1) * W7
        bstart = start - nb * W7
        as_of = f"{start:%Y-%m-%d} to {end + pd.Timedelta(days=6):%Y-%m-%d}"
        T, Rw = _trend_cfg(m)
        num, den = m.get("numerator"), m.get("denominator")
        if m.get("agg") == "ratio" and num and den and {num, den} <= set(long["metric"].unique()):
            lo = _min(bstart, end - (_max(T, 1) - 1 + Rw) * W7)
            L = long[long["metric"].isin([num, den]) & (long["WEEK"] >= lo) & (long["WEEK"] <= end)]
            weeks = list(pd.date_range(lo, end, freq="7D"))
            Nw = L[L["metric"] == num].pivot_table(index=keys, columns="WEEK", values="value", aggfunc="sum")
            Dw = L[L["metric"] == den].pivot_table(index=keys, columns="WEEK", values="value", aggfunc="sum")
            idx = Nw.index.union(Dw.index)
            Nw = Nw.reindex(index=idx, columns=weeks).fillna(0.0)
            Dw = Dw.reindex(index=idx, columns=weeks).fillna(0.0)
            with np.errstate(divide="ignore", invalid="ignore"):
                Rt = Nw / Dw.where(Dw > 0)

            def pooled(ws):
                ws = [w for w in ws if w in Nw.columns]
                n_, d_ = Nw[ws].sum(axis=1), Dw[ws].sum(axis=1)
                with np.errstate(divide="ignore", invalid="ignore"):
                    return n_ / d_.where(d_ > 0), d_, n_
            cur_w = list(pd.date_range(start, end, freq="7D"))
            base_w = [w for w in pd.date_range(bstart, start - W7, freq="7D") if w >= first_week]
            val, n_c, e_c = pooled(cur_w)
            bas, n_b, _ = pooled(base_w)
            r = pd.DataFrame({"value": val, "baseline": bas, "n": n_c, "events": e_c,
                              "n_base": n_b / _max(len(base_w), 1)})
            r["baseline_sd"] = Rt[[w for w in base_w if w in Rt.columns]].std(axis=1) if base_w else np.nan
            r["weeks_in_baseline"] = Rt[[w for w in base_w if w in Rt.columns]].notna().sum(axis=1) if base_w else 0
            r["drill_win"] = f"{start:%Y-%m-%d},{end:%Y-%m-%d},{(base_w[0] if base_w else bstart):%Y-%m-%d},{(start - W7):%Y-%m-%d}"
            r["trend"] = None
            if T >= 2:
                tw = list(pd.date_range(end - (T - 1) * W7, end, freq="7D"))
                if tw[0] >= first_week:
                    R = Rt[tw]
                    full = R.notna().all(axis=1)
                    dif = R.diff(axis=1).iloc[:, 1:]
                    r["rise_up"] = full & (dif > 0).all(axis=1)
                    r["rise_down"] = full & (dif < 0).all(axis=1)
                    r["rise_first"], r["rise_last"] = R[tw[0]], R[tw[-1]]
                    r["rise_n"], r["rise_events"] = Dw[tw[-1]], Nw[tw[-1]]
                    r["trend"] = [[None if pd.isna(x) else float(f"{x:.6g}") for x in row] for row in R.values]
                    r["trend_from"] = f"{tw[0]:%Y-%m-%d}"
                if Rw >= 1:
                    ref_w = [w for w in pd.date_range(tw[0] - Rw * W7, tw[0] - W7, freq="7D") if w >= first_week]
                    if len(ref_w) >= _min(4, Rw):
                        lv, ln, le = pooled(tw)
                        rv, rn, _ = pooled(ref_w)
                        r["lvl_value"], r["lvl_ref"], r["lvl_n"], r["lvl_events"] = lv, rv, ln, le
                        r["lvl_ref_n"] = rn
                        r["lvl_win"] = f"{tw[0]:%Y-%m-%d},{end:%Y-%m-%d},{ref_w[0]:%Y-%m-%d},{ref_w[-1]:%Y-%m-%d}"
                        r["lvl_full"] = len(ref_w) >= Rw
            r = r.reset_index()
        else:
            S = long[(long["metric"] == mid) & (long["WEEK"] >= bstart) & (long["WEEK"] <= end) & long["value"].notna()]
            c = S[S["WEEK"] >= start].groupby(keys)["value"].mean().rename("value")
            b = S[S["WEEK"] < start].groupby(keys)["value"].agg(baseline="mean", baseline_sd="std", weeks_in_baseline="count")
            r = pd.concat([c, b], axis=1).reset_index()
            r["n"] = r["events"] = r["n_base"] = np.nan
            r["drill_win"] = f"{start:%Y-%m-%d},{end:%Y-%m-%d},{bstart:%Y-%m-%d},{(start - W7):%Y-%m-%d}"
        r["metric"], r["as_of"] = mid, as_of
        out.append(r)
    if not out:
        return pd.DataFrame()
    return pd.concat(out, ignore_index=True)


def _judge(v, b, n, events, red, amber, min_abs, sign, a, n_ref=None):
    """Status of value v vs reference b with n loans behind v: same rules as the weekly check
    (% move, min_abs, binomial z, min cases). sign +1 = higher is worse, -1 = lower is worse."""
    v, b, n = v.astype(float), b.astype(float), n.astype(float)
    with np.errstate(divide="ignore", invalid="ignore"):
        pct = sign * (v - b) / b.abs()
        pct = pct.where(b != 0, np.where(sign * (v - b) > 0, np.inf, np.nan))
        fl = 0.5 / ((n_ref.astype(float) if n_ref is not None else n) + 1)
        p0 = np.minimum(np.maximum(b, fl), 1 - fl)
        z = sign * (v - p0) / np.sqrt(p0 * (1 - p0) / n)
    st = pd.Series(None, index=v.index, dtype=object)
    z_red, z_amber = float(a.get("z_red", 3)), float(a.get("z_amber", 2))
    ok = v.notna() & b.notna() & (n > 0) & ((v - b).abs() >= min_abs) & (events.astype(float) >= float(a.get("min_events", 5)))
    if a.get("min_volume"):
        ok &= n >= float(a["min_volume"])
    st[ok & (pct >= amber) & (z >= z_amber)] = "amber"
    st[ok & (pct >= red) & (z >= z_red)] = "red"
    return st, pct, z


def evaluate(long: pd.DataFrame, metrics: list[dict], cfg: dict, report_week: pd.Timestamp,
             ends: dict | None = None) -> pd.DataFrame:
    """For the report week: value, baseline, change and status per segment and metric.
    Whole-table pandas operations, so thousands of segments x dozens of metrics stay fast."""
    a = cfg["alerts"]
    nb = int(cfg["time"].get("baseline_weeks", 4))
    mdef = {m["id"]: m for m in metrics}
    vol_metric = a.get("volume_metric")
    min_vol = float(a.get("min_volume", 0) or 0)
    keys = ["dimension", "segment", "metric"]
    if long.empty:
        return pd.DataFrame()
    base_keys = long[keys].drop_duplicates()
    cur = long.loc[long["WEEK"] == report_week, keys + ["value"]].drop_duplicates(subset=keys)
    hist = long.loc[(long["WEEK"] < report_week) & long["value"].notna(), keys + ["WEEK", "value"]]
    hist = hist.sort_values("WEEK").groupby(keys, sort=False).tail(nb)
    hs = hist.groupby(keys, sort=False)["value"].agg(baseline="mean", baseline_sd="std", weeks_in_baseline="count").reset_index()
    ev = base_keys.merge(cur, on=keys, how="left").merge(hs, on=keys, how="left")
    # matured / pooled metrics: replace the report-week numbers with their own window
    W = _windowed(long, metrics, report_week, nb, ends)
    xcols = ["drill_win", "trend", "trend_from", "rise_up", "rise_down", "rise_first", "rise_last", "rise_n",
             "rise_events", "lvl_value", "lvl_ref", "lvl_n", "lvl_events", "lvl_ref_n", "lvl_win", "lvl_full"]
    if not W.empty:
        for c in xcols:
            if c not in W:
                W[c] = np.nan if c not in ("drill_win", "trend", "trend_from", "lvl_win") else None
        ev = ev.merge(W[keys + xcols], on=keys, how="left")
        W = W.drop(columns=xcols)
    else:
        for c in xcols:
            ev[c] = None
    ev["as_of"] = None
    ev["n_win"] = np.nan
    ev["events_win"] = np.nan
    ev["n_base_win"] = np.nan
    if not W.empty:
        ev = ev.merge(W.rename(columns={"value": "w_value", "baseline": "w_baseline", "baseline_sd": "w_sd",
                                        "weeks_in_baseline": "w_weeks", "as_of": "w_as_of", "n": "w_n",
                                        "events": "w_events", "n_base": "w_n_base"}), on=keys, how="left")
        hit = ev["w_as_of"].notna()
        for a_, b_ in (("value", "w_value"), ("baseline", "w_baseline"), ("baseline_sd", "w_sd"),
                       ("weeks_in_baseline", "w_weeks"), ("as_of", "w_as_of"), ("n_win", "w_n"),
                       ("events_win", "w_events"), ("n_base_win", "w_n_base")):
            ev[a_] = ev[a_].astype(object).where(~hit, ev[b_]) if a_ == "as_of" else ev[a_].where(~hit, ev[b_])
        ev = ev.drop(columns=[c for c in ev.columns if c.startswith("w_")])
    ev["weeks_in_baseline"] = ev["weeks_in_baseline"].fillna(0).astype(int)
    v, b = ev["value"].astype(float), ev["baseline"].astype(float)
    ev["value"], ev["baseline"] = v, b
    ev["baseline_sd"] = ev["baseline_sd"].astype(float)
    ch = v - b
    ev["change_abs"] = ch
    with np.errstate(divide="ignore", invalid="ignore"):
        pct = ch / b.abs()
    pct = pct.where(b != 0, np.where(ch > 0, np.inf, np.nan))
    ev["change_pct"] = pct.where(b.notna() & ch.notna() | (b == 0), np.nan)
    ev.loc[(b == 0) & ~(ch > 0), "change_pct"] = np.nan
    if vol_metric:
        vol = ev.loc[ev["metric"] == vol_metric, ["dimension", "segment", "value"]].rename(columns={"value": "volume"})
        ev = ev.merge(vol, on=["dimension", "segment"], how="left")
    else:
        ev["volume"] = np.nan
    # a matured or pooled rate is sized by the loans behind its window, not this week's applications
    ev["volume"] = ev["volume"].where(ev["n_win"].isna(), ev["n_win"])

    def per_metric(key, default=None):
        return ev["metric"].map({k: mm.get(key, default) for k, mm in mdef.items()})

    direction = per_metric("alert", "none").fillna("none")
    min_abs = pd.to_numeric(per_metric("min_abs", 0), errors="coerce").fillna(0)
    red = pd.to_numeric(per_metric("red_pct", None), errors="coerce").fillna(float(a["red_pct"]))
    amber = pd.to_numeric(per_metric("amber_pct", None), errors="coerce").fillna(float(a["amber_pct"]))
    watch_ratio = float(a.get("watch_ratio", 0.7))
    cp = ev["change_pct"]
    sdir = np.where(direction == "up", cp, np.where(direction == "down", -cp, cp.abs()))
    sdir = pd.Series(sdir, index=ev.index)
    st = pd.Series("green", index=ev.index, dtype=object)
    st[sdir >= amber * watch_ratio] = "watch"
    st[sdir >= amber] = "amber"
    st[sdir >= red] = "red"
    st[ev["change_abs"].abs() < min_abs] = "green"
    if min_vol:
        st[ev["volume"].isna() | (ev["volume"] < min_vol)] = "low_volume"
    st[ev["value"].isna() | ev["baseline"].isna()] = "no_data"
    st[direction == "none"] = "info"

    ev["z"] = _z_scores(ev, mdef, nb)
    # windowed rates: binomial z with the loans behind the window
    wn = ev["n_win"].astype(float)
    with np.errstate(divide="ignore", invalid="ignore"):
        fl = 0.5 / (np.maximum(ev["n_base_win"].astype(float), 1) * nb + 1)
        p0 = np.minimum(np.maximum(ev["baseline"].astype(float), fl), 1 - fl)
        zw = (ev["value"].astype(float) - p0) / np.sqrt(p0 * (1 - p0) / wn)
    wz = wn.notna() & (wn > 0) & ev["baseline"].notna()
    ev.loc[wz, "z"] = zw[wz].replace([np.inf, -np.inf], np.nan)
    z_red, z_amber = float(a.get("z_red", 3)), float(a.get("z_amber", 2))
    z = ev["z"]
    zdir = pd.Series(np.where(direction == "up", z, np.where(direction == "down", -z, z.abs())), index=ev.index)
    gate = st.isin(["red", "amber", "watch"]) & z.notna()
    # too few cases behind a rate to call it
    is_rate = (per_metric("agg") == "ratio") & (per_metric("format") == "pct")
    num_id = per_metric("numerator")
    look = ev.set_index(keys)["value"]
    num_val = pd.Series(look.reindex(pd.MultiIndex.from_arrays([ev["dimension"], ev["segment"], num_id])).values, index=ev.index)
    num_val = num_val.where(ev["events_win"].isna(), ev["events_win"])
    few = gate & is_rate & num_val.notna() & (num_val < float(a.get("min_events", 5)))
    g = gate & ~few
    st[g & (st == "red") & (zdir < z_red)] = "amber"
    st[g & (st == "amber") & (zdir < z_amber)] = "watch"
    st[g & (st == "watch") & (zdir < z_amber * watch_ratio)] = "green"
    st[few] = "watch"
    # long-run checks on windowed rates: rising every week, and above the usual level
    ev["reasons"] = None
    ev["level"] = None
    has = ev["lvl_value"].notna() | ev["rise_up"].notna()
    if has.any():
        rank = {"green": 0, "watch": 1, "amber": 2, "red": 3}
        x = ev[has & direction.isin(["up", "down", "both"])].copy()
        dirx = direction[x.index]
        reasons = {i: [] for i in x.index}
        best = pd.Series(None, index=x.index, dtype=object)
        best_src = pd.Series(None, index=x.index, dtype=object)
        for sign, dname in ((1, "up"), (-1, "down")):
            on = dirx.isin([dname, "both"])
            if not on.any():
                continue
            xs = x[on]
            ma, rd, am = min_abs[xs.index], red[xs.index], amber[xs.index]
            # rising (or falling) every week; amber at most
            rk = "rise_up" if sign > 0 else "rise_down"
            rflag = xs[rk].fillna(False).astype(bool)
            if rflag.any():
                st_r, pct_r, _ = _judge(xs["rise_last"], xs["rise_first"], xs["rise_n"], xs["rise_events"], rd, am, ma, sign, a)
                for i in xs.index[rflag & st_r.apply(lambda q: isinstance(q, str))]:
                    lab = mdef[ev.at[i, "metric"]].get("label", ev.at[i, "metric"])
                    fm = mdef[ev.at[i, "metric"]].get("format")
                    vals = " -> ".join(_fmt_val(t, fm) for t in ev.at[i, "trend"])
                    reasons[i].append(f"{lab} {'rising' if sign > 0 else 'falling'} {len(ev.at[i, 'trend'])} weeks in a row: {vals}")
                    if not isinstance(best[i], str) or rank["amber"] > rank[best[i]]:
                        best[i], best_src[i] = "amber", "rise"
            # above (or below) the usual level of the last months
            lv = xs["lvl_value"].notna()
            if lv.any():
                xl = xs[lv]
                st_l, pct_l, z_l = _judge(xl["lvl_value"], xl["lvl_ref"], xl["lvl_n"], xl["lvl_events"],
                                          rd[xl.index], am[xl.index], ma[xl.index], sign, a, n_ref=xl["lvl_ref_n"])
                for i in xl.index:
                    if not isinstance(st_l[i], str):
                        continue
                    lab = mdef[ev.at[i, "metric"]].get("label", ev.at[i, "metric"])
                    fm = mdef[ev.at[i, "metric"]].get("format")
                    w = ev.at[i, "lvl_win"].split(",")
                    reasons[i].append(f"{lab} {_fmt_val(ev.at[i, 'lvl_value'], fm)} in the weeks of {w[0]} to {w[1]} vs "
                                      f"{_fmt_val(ev.at[i, 'lvl_ref'], fm)} usual level (weeks of {w[2]} to {w[3]})"
                                      + ("" if ev.at[i, "lvl_full"] else ", shorter reference than set"))
                    ev.at[i, "level"] = {"value": float(ev.at[i, "lvl_value"]), "reference": float(ev.at[i, "lvl_ref"]),
                                         "change_pct": None if not np.isfinite(pct_l[i]) else float(sign * pct_l[i]),
                                         "z": None if not np.isfinite(z_l[i]) else float(z_l[i]), "status": st_l[i],
                                         "weeks": w[0] + " to " + w[1], "reference_weeks": w[2] + " to " + w[3]}
                    if not isinstance(best[i], str) or rank[st_l[i]] > rank[best[i]]:
                        best[i], best_src[i] = st_l[i], "level"
        for i in x.index:
            if reasons[i]:
                ev.at[i, "reasons"] = reasons[i]
            cur_st = st[i]
            if isinstance(best[i], str) and (cur_st not in rank or rank[best[i]] > rank[cur_st]):
                st[i] = best[i]
                if best_src[i] == "level":
                    ev.at[i, "drill_win"] = ev.at[i, "lvl_win"]
                elif best_src[i] == "rise":
                    t0 = pd.Timestamp(ev.at[i, "trend_from"])
                    e0 = ev.at[i, "lvl_win"].split(",")[1] if isinstance(ev.at[i, "lvl_win"], str) else ev.at[i, "drill_win"].split(",")[1]
                    ev.at[i, "drill_win"] = f"{e0},{e0},{t0:%Y-%m-%d},{t0:%Y-%m-%d}"
    ev["status"] = st
    ev["trend"] = ev["trend"].where(ev["reasons"].notna(), None)
    cols = ["dimension", "segment", "metric", "value", "baseline", "baseline_sd", "change_abs", "change_pct",
            "weeks_in_baseline", "volume", "z", "status", "as_of", "reasons", "level", "trend", "trend_from", "drill_win"]
    return ev[cols]


def _fmt_val(v, fmt) -> str:
    if v is None or (isinstance(v, float) and not np.isfinite(v)):
        return "-"
    if fmt == "pct":
        return f"{v * 100:.2f}%"
    if fmt == "int":
        return f"{v:,.0f}"
    return f"{v:.4g}"


def _z_scores(ev: pd.DataFrame, mdef: dict, nb: int) -> pd.Series:
    """How unusual the move is given the volume behind it.
    Proportions (ratio metrics shown as %): binomial z with the denominator as n.
    Counts: Poisson z. Anything else: no z, so only the % thresholds apply."""
    keys = ["dimension", "segment", "metric"]
    agg = ev["metric"].map({k: m.get("agg") for k, m in mdef.items()})
    fmt = ev["metric"].map({k: m.get("format") for k, m in mdef.items()})
    den_id = ev["metric"].map({k: m.get("denominator") for k, m in mdef.items()})
    idx = ev.set_index(keys)
    mi = pd.MultiIndex.from_arrays([ev["dimension"], ev["segment"], den_id])
    n = pd.Series(idx["value"].reindex(mi).values, index=ev.index).astype(float)
    nbase = pd.Series(idx["baseline"].reindex(mi).values, index=ev.index).astype(float)
    v, b = ev["value"].astype(float), ev["baseline"].astype(float)
    z = pd.Series(np.nan, index=ev.index)
    with np.errstate(divide="ignore", invalid="ignore"):
        floor = 0.5 / (np.maximum(nbase, 1) * nb + 1)
        floor = floor.where(nbase.notna())
        p0 = np.minimum(np.maximum(b, floor.fillna(-np.inf)), (1 - floor).fillna(np.inf))
        zr = (v - p0) / np.sqrt(p0 * (1 - p0) / n)
        zc = (v - b) / np.sqrt(np.maximum(b, 1))
    rate = (agg == "ratio") & (fmt == "pct") & (n > 0) & b.notna()
    z[rate] = zr[rate]
    cnt = (agg == "count") & b.notna()
    z[cnt] = zc[cnt]
    return z.replace([np.inf, -np.inf], np.nan)


def segment_status(ev: pd.DataFrame) -> pd.DataFrame:
    rank = {"red": 3, "amber": 2, "watch": 1, "green": 0}
    e = ev[ev["status"].isin(rank)][["dimension", "segment", "metric", "status"]].copy()
    if e.empty:
        return pd.DataFrame(columns=["dimension", "segment", "status", "drivers"])
    e["rank"] = e["status"].map(rank)
    keys = ["dimension", "segment"]
    top = e.groupby(keys, sort=False)["rank"].max().rename("top").reset_index()
    e = e.merge(top, on=keys, how="left")
    drv = e[(e["rank"] == e["top"]) & (e["top"] >= 1)].groupby(keys, sort=False)["metric"].agg(list).rename("drivers").reset_index()
    out = top.merge(drv, on=keys, how="left")
    out["status"] = out["top"].map({3: "red", 2: "amber", 1: "watch", 0: "green"})
    out["drivers"] = out["drivers"].apply(lambda x: x if isinstance(x, list) else [])
    return out[["dimension", "segment", "status", "drivers"]]


# --------------------------------------------------------------------------
# Strategy change detection
# --------------------------------------------------------------------------

def psi_table(df: DataFrame, cfg: dict, report_week, seg_cols: list[str], matrix: list | None = None) -> pd.DataFrame:
    """Population stability index of the score mix, report week vs baseline weeks,
    for applicants and for the approved population.
    Bins are the baseline deciles (strategy.psi_bins). If `matrix` is a list, one entry per
    segment and population is appended to it with the weekly share of each bin over the whole
    window and each week's PSI against the same baseline (the score-mix heatmap)."""
    s = cfg.get("strategy", {})
    score = s.get("score_column")
    if not score:
        return pd.DataFrame()
    nb = int(cfg["time"].get("baseline_weeks", 4))
    rw_ts = pd.Timestamp(report_week)
    rw = rw_ts.date()
    base_start_ts = rw_ts - pd.Timedelta(weeks=nb)
    base_start = base_start_ts.date()
    ref = df.where((F.col("WEEK") >= F.lit(base_start)) & (F.col("WEEK") < F.lit(rw)) & F.col(score).isNotNull())
    bins = int(s.get("psi_bins", 10))
    probs = [i / bins for i in range(1, bins)]
    edges = ref.approxQuantile(score, probs, 0.001) if ref.head(1) else []
    edges = sorted(set(edges))
    nbk = len(edges) + 1
    bucket = F.lit(0)
    for i, e in enumerate(edges):
        bucket = F.when(F.col(score) > e, F.lit(i + 1)).otherwise(bucket)
    seg_ok = F.lit(True)
    for c in seg_cols:   # no "nan" segment for rows without a value (e.g. a model on cash loans)
        seg_ok = seg_ok & F.col(c).isNotNull()
    win = F.col("WEEK") <= F.lit(rw)
    if matrix is None:
        win = win & (F.col("WEEK") >= F.lit(base_start))
    sub = df.where(win & F.col(score).isNotNull() & seg_ok).withColumn("__bucket", bucket)
    pops = [("applicants", F.lit(True))]
    if s.get("approved_where"):
        pops.append(("approved", where_expr(s["approved_where"])))
    eps = 1e-4

    def _psi(c, r):
        c, r = c + eps, r + eps
        return float(((c - r) * (c / r).apply(math.log)).sum())

    out = []
    for pop, cond in pops:
        h = sub.where(cond).groupBy(*(seg_cols + ["WEEK", "__bucket"])).count().toPandas()
        if h.empty:
            continue
        h["WEEK"] = pd.to_datetime(h["WEEK"])
        h["segment"] = h.apply(lambda r: segment_label(r, seg_cols), axis=1)
        for seg, g in h.groupby("segment"):
            piv = g.pivot_table(index="__bucket", columns="WEEK", values="count", aggfunc="sum")
            piv = piv.reindex(range(nbk)).fillna(0)
            ref_cols = [w for w in piv.columns if base_start_ts <= w < rw_ts]
            if rw_ts not in piv.columns or not ref_cols:
                continue
            refn = piv[ref_cols].sum(axis=1)
            r = refn / _max(refn.sum(), 1)
            cur = piv[rw_ts]
            c = cur / _max(cur.sum(), 1)
            out.append({"segment": seg, "population": pop, "psi": _psi(c, r),
                        "n_current": int(cur.sum()), "n_reference": int(refn.sum())})
            if matrix is not None:
                weeks = sorted(piv.columns)
                shares, psis, ns = [], [], []
                for w in weeks:
                    col = piv[w]
                    n = float(col.sum())
                    ns.append(int(n))
                    if n <= 0:
                        shares.append(None)
                        psis.append(None)
                        continue
                    sh = col / n
                    shares.append([_round(float(x), 4) for x in sh])
                    psis.append(_round(_psi(sh, r), 4))
                matrix.append({"segment": seg, "population": pop,
                               "weeks": [w.strftime("%Y-%m-%d") for w in weeks],
                               "baseline_share": [_round(float(x), 4) for x in r],
                               "shares": shares, "psi": psis, "n": ns,
                               "edges": [float(f"{e:.6g}") for e in edges],
                               "baseline": [base_start_ts.strftime("%Y-%m-%d"),
                                            (rw_ts - pd.Timedelta(days=1)).strftime("%Y-%m-%d")]})
    t = pd.DataFrame(out)
    if not t.empty:
        mod, maj = float(s.get("psi_moderate", 0.1)), float(s.get("psi_major", 0.25))
        t["level"] = t["psi"].apply(lambda x: "major" if x >= maj else ("moderate" if x >= mod else "stable"))
    return t


def strategy_levels(cfg: dict, all_names: bool = False) -> list:
    """Segment levels the underwriting check runs on: strategy.dimensions (a list), or the older
    single strategy.dimension. Defaults to the first segment level."""
    s = cfg.get("strategy", {}) or {}
    lv = s.get("dimensions")
    if isinstance(lv, str):
        lv = [lv]
    if not lv:
        lv = [s["dimension"]] if s.get("dimension") else []
    names = [d["name"] for d in cfg.get("dimensions", [])]
    lv = [x for x in lv if x]
    if all_names:
        return lv
    return [x for x in lv if x in names] or names[:1]


def _small_segments(long: pd.DataFrame, cfg: dict, dim_name: str, report_week) -> set:
    """Segments under the minimum volume in the report week: too small to log steps or score shifts."""
    a = cfg.get("alerts", {})
    vm, mv = a.get("volume_metric"), float(a.get("min_volume", 0) or 0)
    if not vm or not mv:
        return set()
    v = long[(long["dimension"] == dim_name) & (long["metric"] == vm) & (long["WEEK"] == report_week)]
    big = set(v.loc[v["value"] >= mv, "segment"])
    return set(long.loc[long["dimension"] == dim_name, "segment"]) - big


def change_log(long: pd.DataFrame, cfg: dict, report_week, dim_name: str, metrics: list | None = None) -> pd.DataFrame:
    """Inferred change log: for each step metric and segment, the week with the biggest jump
    between the weeks before (up to step_before_weeks, default 8) and all weeks from that date
    (at least step_window_weeks), if the jump is real:
    - a rate (ratio shown as %) uses the applications behind each side, like monitoring
      (binomial z of the two windows' pooled rates, at least strategy.step_z, default 3);
    - anything else must beat the series' own week-to-week wobble by the same z."""
    s = cfg.get("strategy", {})
    step_metrics = list(s.get("step_metrics", []) or [])
    for lv in s.get("levers", []) or []:
        step_metrics += [f"lever_{lv['name']}_mean", f"lever_{lv['name']}_edge_share"]
    thr = float(s.get("step_threshold_pct", 0.1))
    win = int(s.get("step_window_weeks", 2))
    nbef = _max(win, int(s.get("step_before_weeks", 8)))
    z_min = float(s.get("step_z", 3))
    mdef = {m["id"]: m for m in (metrics or [])}
    out = []
    lv_long = long[(long["dimension"] == dim_name) & (long["WEEK"] <= report_week)]
    small = _small_segments(long, cfg, dim_name, report_week)
    if small:
        lv_long = lv_long[~lv_long["segment"].isin(small)]
    vals = lv_long.pivot_table(index=["segment", "WEEK"], columns="metric", values="value", aggfunc="first")
    for met in [m for m in step_metrics if m in vals.columns]:
        md = mdef.get(met, {})
        den_id = md.get("denominator") if md.get("agg") == "ratio" and md.get("format") == "pct" else None
        num_id = md.get("numerator") if den_id else None
        for seg, g in vals.groupby(level="segment"):
            g = g.droplevel("segment").sort_index()
            v = g[met].dropna()
            if len(v) <= win:
                continue
            weeks = list(v.index)
            n = g[den_id].reindex(weeks).fillna(0).values if den_id in g.columns else None
            k = g[num_id].reindex(weeks).fillna(0).values if num_id in g.columns else None
            x = v.values
            moves = pd.Series(x).diff().abs().dropna()
            sd = 1.4826 * float(moves.median()) / math.sqrt(2) if len(moves) >= 3 else 0.0

            def z_of(i0, i1, j0, j1):
                """z of the step between weeks [i0, i1) and [j0, j1)."""
                if n is not None and k is not None:
                    n1, n2 = n[i0:i1].sum(), n[j0:j1].sum()
                    if n1 <= 0 or n2 <= 0:
                        return 0.0
                    p1, p2 = k[i0:i1].sum() / n1, k[j0:j1].sum() / n2
                    p = (k[i0:i1].sum() + k[j0:j1].sum()) / (n1 + n2)
                    se = math.sqrt(_max(p * (1 - p), 1e-12) * (1 / n1 + 1 / n2))
                    return _abs(p2 - p1) / se
                if not sd:
                    return float("inf")
                return _abs(x[j0:j1].mean() - x[i0:i1].mean()) / (sd * math.sqrt(1 / (i1 - i0) + 1 / (j1 - j0)))

            best = None
            # a real change persists: up to `step_before_weeks` weeks before vs every week since
            # (a two-week blip that reverts no longer counts); the last week alone is also tried
            cands = [(_max(0, i - nbef), i, i, len(x)) for i in range(win, len(x) - win + 1)] + [(_max(0, len(x) - 1 - nbef), len(x) - 1, len(x) - 1, len(x))]
            for i0, i1, j0, j1 in cands:
                if i0 < 0:
                    continue
                before, after = float(x[i0:i1].mean()), float(x[j0:j1].mean())
                if before == 0 or pd.isna(before):
                    continue
                rel = (after - before) / _abs(before)
                if _abs(rel) < thr or z_of(i0, i1, j0, j1) < z_min:
                    continue
                if best is None or _abs(rel) > _abs(best[1]):
                    best = (weeks[j0], rel, before, after)
            if best:
                out.append({"dimension": dim_name, "segment": seg, "metric": met, "change_week": pd.Timestamp(best[0]).strftime("%Y-%m-%d"),
                            "before": best[2], "after": best[3], "change_pct": best[1]})
    return pd.DataFrame(out)


# --------------------------------------------------------------------------
# Investigation
# --------------------------------------------------------------------------

def _seg_filter(seg: str):
    if seg == "All":
        return F.lit(True)
    e = None
    for part in seg.split(" | "):
        k, v = part.split("=", 1)
        x = F.col(k).cast("string") == F.lit(v)
        e = x if e is None else (e & x)
    return e


def _seg_dict(seg: str) -> dict:
    if seg == "All":
        return {}
    return dict(p.split("=", 1) for p in seg.split(" | "))


def investigate(df: DataFrame, cfg: dict, metrics: list[dict], ev: pd.DataFrame, seg_stat: pd.DataFrame,
                report_week, trig_names: list[str]) -> list[dict]:
    inv = cfg.get("investigation", {})
    statuses = inv.get("statuses", ["red"])
    max_seg = int(inv.get("max_segments", 5))
    drill_cols = inv.get("drill_columns", []) or []
    top_n = int(inv.get("top_n", 5))
    nb = int(cfg["time"].get("baseline_weeks", 4))
    mdef = {m["id"]: m for m in metrics}
    rw = pd.Timestamp(report_week)
    base_start = (rw - pd.Timedelta(weeks=nb)).date()
    flagged = seg_stat[seg_stat["status"].isin(statuses)].copy()
    if flagged.empty:
        return []
    flagged["rank"] = flagged["status"].map(STATUS_RANK)
    # rank segments by the size of their worst move
    def sev(r):
        e = ev[(ev["dimension"] == r["dimension"]) & (ev["segment"] == r["segment"]) & (ev["metric"].isin(r["drivers"]))]
        return float(e["change_pct"].replace([float("inf")], 10).abs().max() or 0)
    flagged["severity"] = flagged.apply(sev, axis=1)
    # broad levels first (a red product is always investigated), then the biggest moves; small
    # segments with huge % swings would otherwise take every slot
    order = {d["name"]: i for i, d in enumerate(cfg["dimensions"])}
    flagged["level"] = flagged["dimension"].map(order).fillna(len(order))
    flagged = flagged.sort_values(["rank", "level", "severity"], ascending=[False, True, False]).head(max_seg)
    window = df.where((F.col("WEEK") >= F.lit(base_start)) & (F.col("WEEK") <= F.lit(rw.date())))
    window.cache()
    hist_cols = inv.get("history_columns", {}) or {}
    findings = []
    for _, r in flagged.iterrows():
        seg = r["segment"]
        sdf = window.where(_seg_filter(seg))
        f = {"dimension": r["dimension"], "segment": seg, "status": r["status"], "drivers": r["drivers"],
             "moves": [], "drill": [], "clusters": [], "triggers": []}
        as_of = {}
        for met in r["drivers"]:
            e = ev[(ev["dimension"] == r["dimension"]) & (ev["segment"] == seg) & (ev["metric"] == met)].iloc[0]
            mv = {"metric": met, "label": mdef.get(met, {}).get("label", met), "value": _num(e["value"]),
                  "baseline": _num(e["baseline"]), "change_pct": _num(e["change_pct"])}
            if isinstance(e.get("as_of"), str) and e.get("as_of"):
                mv["as_of"] = e["as_of"]
            if isinstance(e.get("drill_win"), str) and e.get("drill_win"):
                as_of[met] = e["drill_win"]
            if isinstance(e.get("reasons"), list) and e.get("reasons"):
                mv["reasons"] = e["reasons"]
            f["moves"].append(mv)
        # drill on a report-week driver when there is one; a matured / pooled driver (FPD30...) is
        # drilled over its own weeks, since the report week has not matured
        drivers = [m for m in r["drivers"] if m not in as_of] + [m for m in r["drivers"] if m in as_of]
        lead = drivers[0] if drivers else None
        cur_w, base_w, sdf_d = [rw], None, sdf
        if lead in as_of:
            w0, w1, b0, b1 = [pd.Timestamp(x) for x in as_of[lead].split(",")]
            cur_w = list(pd.date_range(w0, w1, freq="7D"))
            base_w = list(pd.date_range(b0, b1, freq="7D"))
            sdf_d = df.where((F.col("WEEK") >= F.lit(_min(b0, w0).date())) & (F.col("WEEK") <= F.lit(_max(w1, b1).date()))).where(_seg_filter(seg))
            f["drill_weeks"] = f"{w0:%Y-%m-%d} to {w1 + pd.Timedelta(days=6):%Y-%m-%d} vs {b0:%Y-%m-%d} to {b1 + pd.Timedelta(days=6):%Y-%m-%d}"
        # which metric to attribute: numerator of the first ratio driver, or the driver itself
        drv = mdef.get(lead, {}) if lead else {}
        attr = drv.get("numerator") if drv.get("agg") == "ratio" else drv.get("id")
        seg_cols = list(_seg_dict(seg).keys())
        # the amount at risk per shop / employee..., only when the drill-down is on the report week like the incident's own amount
        exp_m = cfg.get("incidents", {}).get("exposure_metric") if base_w is None else None
        needed = _metric_closure([attr, drv.get("id"), exp_m], mdef)
        for dc in drill_cols:
            if dc in seg_cols:
                continue
            pdf = compute_metrics(sdf_d.where(F.col(dc).isNotNull()), needed, [dc])
            if pdf.empty:
                continue
            if base_w is None:
                cur = pdf[pdf["WEEK"] == rw].set_index(dc)
                base = pdf[pdf["WEEK"] < rw].groupby(dc).mean(numeric_only=True)
            else:
                # per-week averages over the window and over the baseline before it; a ratio pooled
                wk = pd.to_datetime(pdf["WEEK"])
                cs = pdf[wk.isin(cur_w)].groupby(dc).sum(numeric_only=True) / len(cur_w)
                bs = pdf[wk.isin(base_w)].groupby(dc).sum(numeric_only=True) / len(base_w)
                if drv.get("agg") == "ratio" and drv.get("numerator") in cs and drv.get("denominator") in cs:
                    with np.errstate(divide="ignore", invalid="ignore"):
                        cs[drv["id"]] = cs[drv["numerator"]] / cs[drv["denominator"]].where(cs[drv["denominator"]] > 0)
                cur, base = cs, bs
            exp_b = None
            if exp_m and exp_m in pdf:
                past = pdf[pdf["WEEK"] < rw]
                exp_b = past.groupby(dc)[exp_m].sum() / _max(past["WEEK"].nunique(), 1)
            keys = set(cur.index) | set(base.index)
            rows = []
            for k in keys:
                cv = cur[attr].get(k, 0) if attr in cur else 0
                bv = base[attr].get(k, 0) if attr in base else 0
                cv = 0 if pd.isna(cv) else cv
                bv = 0 if pd.isna(bv) else bv
                row = {"value": str(k), "current": float(cv), "baseline_avg": float(bv), "delta": float(cv - bv)}
                if drv.get("agg") == "ratio" and drv["id"] in cur:
                    rv = cur[drv["id"]].get(k)
                    row["driver_value"] = _num(rv)
                if exp_b is not None:
                    row["exposure"] = _num(cur[exp_m].get(k, 0)) or 0.0
                    row["exposure_base"] = _num(exp_b.get(k, 0)) or 0.0
                rows.append(row)
            rows.sort(key=lambda x: x["delta"], reverse=True)
            top = rows[:top_n]
            hc = hist_cols.get(dc) or []
            if hc and top:
                vals = [t["value"] for t in top]
                hp = (window.where(F.col(dc).cast("string").isin(vals))
                      .groupBy(F.col(dc).cast("string").alias("k"))
                      .agg(*[F.max(F.col(h)).cast("string").alias(h) for h in hc]).toPandas().set_index("k"))
                for t in top:
                    if t["value"] in hp.index:
                        t["history"] = {h: (None if pd.isna(hp.loc[t["value"], h]) else str(hp.loc[t["value"], h])) for h in hc}
            total = _sum(_max(x["delta"], 0) for x in rows) or 1
            for t in top:
                t["share_of_increase"] = _max(t["delta"], 0) / total
            f["drill"].append({"column": dc, "attributed_metric": attr, "top": top})
        # clusters of shared identifiers, in the weeks the segment was judged on (usually the report week)
        cur_df = sdf_d.where(F.col("WEEK").isin([w.date() for w in cur_w]))
        fraud_col = inv.get("fraud_flag_column")
        for cc in inv.get("cluster_columns", []) or []:
            minc = int(inv.get("cluster_min_count", 3))
            w = Window.partitionBy(cc)
            cl = cur_df.where(F.col(cc).isNotNull()).withColumn("__n", F.count(F.lit(1)).over(w)).where(F.col("__n") >= minc)
            aggs = [F.countDistinct(cc).alias("clusters"), F.count(F.lit(1)).alias("applications"), F.max("__n").alias("largest")]
            if fraud_col:
                aggs.append(F.avg(F.col(fraud_col).cast("double")).alias("fraud_signal_rate"))
            res = cl.agg(*aggs).collect()[0].asDict()
            res = {k: _num(v) for k, v in res.items()}
            res["column"] = cc
            f["clusters"].append(res)
        f["linked"] = _linked(cur_df, inv)
        # triggers: hits this week vs baseline average
        if trig_names:
            tcols = [_trig_col(n) for n in trig_names]
            tp = (sdf.groupBy(F.when(F.col("WEEK") == F.lit(rw.date()), "current").otherwise("baseline").alias("p"))
                  .agg(*[F.sum(F.col(c)).alias(c) for c in tcols]).toPandas().set_index("p"))
            rows = []
            for n, c in zip(trig_names, tcols):
                cv = float(tp.loc["current", c]) if "current" in tp.index else 0.0
                bv = float(tp.loc["baseline", c]) / nb if "baseline" in tp.index else 0.0
                rows.append({"trigger": n, "current": cv, "baseline_avg": bv, "delta": cv - bv})
            rows.sort(key=lambda x: x["delta"], reverse=True)
            f["triggers"] = rows[:top_n]
        findings.append(f)
    window.unpersist()
    return findings


def _is_true(c: str):
    """1 / true / yes in any type (a 0/1 column with blanks often arrives as 1.0)."""
    return F.coalesce(F.lower(F.trim(F.col(c).cast("string"))).isin("1", "1.0", "true", "y", "yes"), F.lit(False))


def _linked(cur_df: DataFrame, inv: dict) -> dict | None:
    """Applications sharing a phone, device... with cluster_min_count or more others: how many, how many
    already went to investigators, how many of those were suspicious or confirmed, and the shop / employee
    (merge_on columns) most of them went through."""
    ccs = [c for c in inv.get("cluster_columns", []) or [] if c in cur_df.columns]
    if not ccs:
        return None
    minc = int(inv.get("cluster_min_count", 3))
    d, hit = cur_df, F.lit(False)
    for cc in ccs:
        d = d.withColumn(f"__l_{cc}", F.when(F.col(cc).isNotNull(), F.count(F.lit(1)).over(Window.partitionBy(cc))))
        hit = hit | F.coalesce(F.col(f"__l_{cc}") >= minc, F.lit(False))
    sent_c, fr_c = inv.get("sent_column"), inv.get("fraud_flag_column")
    sent = _is_true(sent_c) if sent_c else F.lit(False)
    fraud = _is_true(fr_c) if fr_c else F.lit(False)
    ents = [c for c in inv.get("merge_on", []) or [] if c in cur_df.columns]
    aggs = [F.count(F.lit(1)).alias("n"), F.sum(F.when(sent, 1).otherwise(0)).alias("sent"),
            F.sum(F.when(sent & fraud, 1).otherwise(0)).alias("fraud")]
    g = d.where(hit).groupBy(*[F.col(c).cast("string").alias(c) for c in ents]).agg(*aggs).toPandas()
    n = int(g["n"].sum()) if len(g) else 0
    out = {"columns": ccs, "applications": n, "sent": None, "fraud": None, "entities": []}
    if sent_c:
        out["sent"] = int(g["sent"].sum()) if n else 0
        if fr_c:
            out["fraud"] = int(g["fraud"].sum()) if n else 0
    for c in ents if n else []:
        t = g.dropna(subset=[c]).groupby(c)["n"].sum().sort_values(ascending=False)
        if len(t):
            out["entities"].append({"column": c, "value": str(t.index[0]), "applications": int(t.iloc[0])})
    return out


def _metric_closure(ids, mdef: dict) -> list:
    """The metrics needed to compute these ids (a ratio needs its two parts, and so on)."""
    out, todo = [], [i for i in ids if i]
    while todo:
        i = todo.pop()
        m = mdef.get(i)
        if not m or m in out:
            continue
        out.append(m)
        todo += [m.get(k) for k in ("numerator", "denominator", "left", "right") if m.get(k)]
    return out


def write_sample(df: DataFrame, cfg: dict, findings: list[dict], report_week, path: str):
    """Restricted output: application ids for the investigation team. Never goes in the results file."""
    inv = cfg.get("investigation", {})
    n = int(inv.get("sample_size", 0) or 0)
    idc = inv.get("sample_id_column")
    if not n or not idc or not findings:
        return None
    rank_col = inv.get("sample_rank_column")
    base = df.where(F.col("WEEK") == F.lit(pd.Timestamp(report_week).date()))
    cond = None
    for f in findings:
        x = _seg_filter(f["segment"])
        cond = x if cond is None else (cond | x)
    s = base.where(cond)
    if inv.get("sample_where"):
        s = s.where(where_expr(inv["sample_where"]))
    if rank_col:
        s = s.orderBy(F.col(rank_col).desc_nulls_last())
    s.select(idc).limit(n).toPandas().to_csv(path, index=False)
    return path


def _export_col(df: DataFrame, c: str):
    """Dates as text, numbers stay numbers (no 1.48E7), anything else as text."""
    t = dict(df.dtypes).get(c, "string")
    if t.startswith(("int", "bigint", "smallint", "tinyint", "double", "float", "decimal", "long", "boolean")):
        return F.col(c).alias(c)
    if t.startswith(("date", "timestamp")):
        return F.date_format(F.col(c), "yyyy-MM-dd").alias(c)
    return F.col(c).cast("string").alias(c)


DEFAULT_EXPORT_COLUMNS = ["APP_ID", "APP_DATE", "PRODUCT", "SHOP_ID", "EMPLOYEE_ID", "PHONE", "DEVICE_ID",
                          "SCORE", "DECISION", "LOAN_AMOUNT", "INV_SENT", "INV_SUSPICIOUS", "INV_CONFIRMED"]


def _or(conds):
    e = F.lit(False)
    for c in conds:
        e = e | c
    return e


def write_cases(df: DataFrame, cfg: dict, incidents: list[dict], report_week, trig_names: list[str], path: str) -> dict:
    """Restricted output for investigators: the application rows behind each incident, each with
    the reasons it is included. Written to its own file (never the results file); the page loads
    it next to the results to select incidents and download a CSV.
    Rows: the incident's segment in the weeks it was judged on, matching any of
    - a drill-down value that explains >= 30% of the increase, on entity columns only
      (export.entity_columns, default investigation.merge_on: shops, staff; not regions or channels),
    - a shared identifier (cluster_columns) used by >= cluster_min_count applications,
    - a trigger whose hits went up by at least half and by 3 or more.
    PRIORITY says what to look at first: 1 = shares a phone, device... and not investigated yet;
    2 = trigger only, not investigated yet; 3 = same shop or employee only; Done = already sent to
    investigators (or already has a result).
    Capped at export.max_rows per incident (default 500), in priority order, most reasons first."""
    ex = cfg.get("export", {}) or {}
    inv = cfg.get("investigation", {}) or {}
    cap = int(ex.get("max_rows", 500))
    cols_alias = [c for c in (ex.get("columns") or DEFAULT_EXPORT_COLUMNS) if c in df.columns]
    trg_cols = [(n, _trig_col(n)) for n in trig_names if _trig_col(n) in df.columns]
    rw = pd.Timestamp(report_week)
    out, counts = {}, {}
    for inc in incidents:
        weeks = [rw]
        if inc.get("drill_weeks"):
            a0, a1 = inc["drill_weeks"].split(" vs ")[0].split(" to ")
            weeks = list(pd.date_range(pd.Timestamp(a0), pd.Timestamp(a1) - pd.Timedelta(days=6), freq="7D"))
        base = df.where(F.col("WEEK").isin([w.date() for w in weeks])).where(_seg_filter(inc["key"]))
        reasons = []        # (condition, text, kind)
        ent_cols = set(ex.get("entity_columns") or inv.get("merge_on") or [])
        for d in inc.get("drill") or []:
            if len(d.get("top") or []) <= 1 or d["column"] not in ent_cols:
                continue
            for t in [t for t in d["top"] if t["delta"] > 0 and t.get("share_of_increase", 0) >= 0.3][:2]:
                reasons.append((F.col(d["column"]).cast("string") == F.lit(str(t["value"])), f"{d['column']} {t['value']}", "entity"))
        minc = int(inv.get("cluster_min_count", 3))
        for cc in inv.get("cluster_columns", []) or []:
            if cc not in df.columns:
                continue
            nn = f"__n_{cc}"
            base = base.withColumn(nn, F.when(F.col(cc).isNotNull(), F.count(F.lit(1)).over(Window.partitionBy(cc))))
            reasons.append((F.col(nn) >= minc, F.concat(F.lit(f"{cc} shared by "), F.col(nn).cast("string"), F.lit(" apps")), "linked"))
        hot = {t["trigger"] for t in (inc.get("triggers") or [])
               if t.get("delta", 0) >= 3 and t.get("current", 0) >= 1.5 * t.get("baseline_avg", 0)}
        for n, c in trg_cols:
            if n in hot:
                reasons.append((F.col(c) == 1, f"trigger {n}", "trigger"))
        if not reasons:
            counts[inc["key"]] = {"rows": 0, "total": 0}
            continue
        parts = [F.when(cond, lab if not isinstance(lab, str) else F.lit(lab)) for cond, lab, _ in reasons]
        nr = _sum((F.when(cond, 1).otherwise(0) for cond, _, _ in reasons), F.lit(0))
        any_of = lambda kind: _or([F.coalesce(cond, F.lit(False)) for cond, _, k in reasons if k == kind])
        done = _or([_is_true(c) for c in (inv.get("sent_column"), inv.get("fraud_flag_column")) if c and c in df.columns])
        prio = (F.when(done, "Done").when(any_of("linked"), "1").when(any_of("trigger"), "2").otherwise("3"))
        sel = (base.withColumn("__reason", F.concat_ws("; ", *parts)).withColumn("__nr", nr)
               .where(F.col("__nr") > 0).withColumn("__prio", prio))
        fired = [F.when(F.col(c) == 1, F.lit(n)) for n, c in trg_cols]
        extra = [F.concat_ws(",", *fired).alias("TRIGGERS_FIRED")] if fired else []
        by_prio = {r["__prio"]: int(r["count"]) for r in sel.groupBy("__prio").count().collect()}
        total = _sum(by_prio.values())
        # "1" < "2" < "3" < "Done", so rows already investigated are the first to fall off the cap
        rows = (sel.orderBy(F.col("__prio"), F.col("__nr").desc(), *[F.col(c) for c in cols_alias[:1]])
                .select(F.col("__prio").alias("PRIORITY"), F.col("__reason").alias("REASON"), *[_export_col(sel, c) for c in cols_alias], *extra)
                .limit(cap).toPandas())
        rows = rows.astype(object).where(rows.notna(), None)
        out[inc["key"]] = rows.to_dict(orient="records")
        counts[inc["key"]] = {"rows": len(rows), "total": int(total), "priority": by_prio}
    with open(path, "w", encoding="utf-8") as fh:
        json.dump({"kind": "fraud_monitor_cases", "report_week": rw.strftime("%Y-%m-%d"),
                   "columns": ["INCIDENT", "PRIORITY", "REASON"] + cols_alias + (["TRIGGERS_FIRED"] if trg_cols else []),
                   "incidents": out}, fh, ensure_ascii=False, default=str)
    return counts


# --------------------------------------------------------------------------
# Classification
# --------------------------------------------------------------------------

def classify(findings: list[dict], ev: pd.DataFrame, psi: pd.DataFrame, clog: pd.DataFrame, cfg: dict, report_week,
             metrics: list | None = None) -> None:
    s = cfg.get("strategy", {})
    inv = cfg.get("investigation", {})
    fraud_metrics = set(inv.get("fraud_signal_metrics", []) or [])
    nb = int(cfg["time"].get("baseline_weeks", 4))
    lag = int(s.get("default_lag_weeks", 6))
    rw = pd.Timestamp(report_week)
    recent = rw - pd.Timedelta(weeks=nb + lag)
    psi_from = rw - pd.Timedelta(weeks=nb)     # a score mix shift against the baseline weeks happened after they began
    mlab = {m["id"]: m.get("label") or m["id"] for m in (metrics or [])}
    for f in findings:
        sd = _seg_dict(f["segment"])
        # A cause cannot come after its effect. FPD0 / FPD30... are judged on older applications than
        # the report week, so a change dated after the last of those weeks cannot explain them.
        ends, view = [], None
        for met in f["drivers"]:
            e = ev[(ev["dimension"] == f["dimension"]) & (ev["segment"] == f["segment"]) & (ev["metric"] == met)].iloc[0]
            dw = e.get("drill_win")
            if not (isinstance(dw, str) and dw):
                ends.append(rw)
                continue
            w0, w1 = [pd.Timestamp(x) for x in dw.split(",")[:2]]
            ends.append(w1)
            run_ = isinstance(e.get("reasons"), list) and any("weeks in a row" in x for x in e["reasons"]) and isinstance(e.get("trend_from"), str)
            if view is None or w1 > view["to"]:
                view = {"metric": met, "from": pd.Timestamp(e["trend_from"]) if run_ else w0, "to": w1, "in_a_row": bool(run_),
                        "up": not (e["change_abs"] < 0)}
        last = _max(ends) if ends else rw

        # strategy evidence: PSI or a step on a parent segment (same product etc.)
        def parent_match(seg):
            d = _seg_dict(seg)
            return all(sd.get(k) == v for k, v in d.items())
        strat, weak, late, view_late = [], [], [], []
        if not psi.empty:
            p = psi[psi["segment"].apply(parent_match) & (psi["level"] != "stable")]
            (strat if psi_from <= last else late).extend(f"PSI {r.population} {r.psi:.2f} ({r.level}) on {r.segment}" for r in p.itertuples())
        if not clog.empty:
            c = clog[clog["segment"].apply(parent_match)]
            c = c[pd.to_datetime(c["change_week"]) >= recent]
            for r in c.itertuples():
                line = f"{r.metric} stepped {r.change_pct:+.0%} in week of {r.change_week} on {r.segment}"
                wk = pd.Timestamp(r.change_week)
                if view and wk > view["to"]:
                    view_late.append({"label": mlab.get(r.metric, r.metric), "week": r.change_week})
                if wk > last:
                    late.append(line)
                else:
                    # a lever moving alone can be fraudsters choosing the easiest terms: weak evidence
                    (weak if str(r.metric).startswith("lever_") else strat).append(line)
        fraud = []
        e = ev[(ev["segment"] == f["segment"]) & (ev["metric"].isin(fraud_metrics)) & (ev["status"].isin(["red", "amber"]))]
        fraud += [f"{r.metric} {r.status} ({_pct(r.change_pct)} vs baseline)" for r in e.itertuples()]
        for cl in f.get("clusters", []):
            if (cl.get("clusters") or 0) > 0:
                fraud.append(f"{int(cl['clusters'])} shared {cl['column']} clusters covering {int(cl['applications'] or 0)} applications")
        if strat and fraud:
            cause = "Both: strategy change and fraud"
        elif strat:
            cause = "Likely underwriting change"
        elif fraud:
            cause = "Likely fraud attack"
        elif weak:
            cause = "Possible underwriting change (product terms moved)"
        elif late:
            cause = f"Unclear: the {'rise' if view is None or view['up'] else 'drop'} started before any change we found"
        else:
            cause = "Unclear"
        f["cause"] = cause
        f["evidence"] = {"strategy": strat[:6], "fraud": fraud[:6], "terms_moved": weak[:6], "too_late": late[:6]}
        if view and view_late:
            f["timing"] = {"metric": view["metric"], "label": mlab.get(view["metric"], view["metric"]), "up": view["up"],
                           "in_a_row": view["in_a_row"], "from": view["from"].strftime("%Y-%m-%d"),
                           "to": view["to"].strftime("%Y-%m-%d"), "later_changes": view_late[:6]}


def _pct(x):
    try:
        return f"{x:+.0%}"
    except Exception:
        return "n/a"


# --------------------------------------------------------------------------
# Actions: did blocks and sanctions work?
# --------------------------------------------------------------------------

def _action_before_after(pdf: pd.DataFrame, ent: str, tcol, m: dict, vol, need: list) -> tuple[list, list]:
    """(one row per action, summary per action type) from metrics already grouped by entity, date and period."""
    met = m["id"]
    idx = [ent, "__adate"] + ([tcol] if tcol else [])
    piv = pdf.pivot_table(index=idx, columns="__period", values=[x["id"] for x in need], aggfunc="first")
    ents = []
    for key, row in piv.iterrows():
        key = key if isinstance(key, tuple) else (key,)
        e = {"entity": str(key[0]), "action_date": str(key[1]), "type": str(key[2]) if tcol else None,
             "before": _num(row.get((met, "before"))), "after": _num(row.get((met, "after")))}
        if vol:
            e["volume_before"] = _num(row.get((vol["id"], "before")))
            e["volume_after"] = _num(row.get((vol["id"], "after")))
        dirn = m.get("alert", "up")
        if e["before"] is not None and e["after"] is not None:
            if e["after"] == e["before"]:
                e["improved"] = None
            else:
                better = e["after"] < e["before"] if dirn in ("up", "both") else e["after"] > e["before"]
                e["improved"] = bool(better)
        ents.append(e)
    summ = []
    df_e = pd.DataFrame(ents)
    if not df_e.empty:
        grp = df_e.groupby("type", dropna=False) if tcol else [("all", df_e)]
        for t, g in grp:
            summ.append({"type": str(t), "actions": int(len(g)),
                         "avg_before": _num(g["before"].mean()), "avg_after": _num(g["after"].mean()),
                         "improved_share": _num(g["improved"].dropna().astype(float).mean()) if "improved" in g and g["improved"].notna().any() else None})
    return ents, summ


def evaluate_actions(df: DataFrame, cfg: dict, metrics: list[dict], report_week) -> list[dict]:
    out = []
    mdef = {m["id"]: m for m in metrics}
    for a in cfg.get("actions", []) or []:
        ent, dcol = a["entity_column"], a["date_column"]
        tcol = a.get("type_column")
        met = a.get("metric")
        win = int(a.get("window_weeks", 4))
        m = mdef.get(met)
        if not m:
            continue
        need = [m] if m["agg"] in BASE_AGGS else [mdef[m.get("numerator") or m.get("left")], mdef[m.get("denominator") or m.get("right")], m]
        vol = mdef.get(cfg["alerts"].get("volume_metric"))
        if vol and vol not in need:
            need = [vol] + need
        d = (df.where(F.col(dcol).isNotNull())
               .withColumn("__adate", F.to_date(F.col(dcol)))
               .withColumn("__weeks", F.floor(F.datediff(F.col("__date"), F.col("__adate")) / 7))
               .where((F.col("__weeks") >= -win) & (F.col("__weeks") < win))
               .withColumn("__period", F.when(F.col("__weeks") < 0, "before").otherwise("after")))
        gcols = [ent, "__adate", "__period"] + ([tcol] if tcol else [])
        base = [x for x in need if x["agg"] in BASE_AGGS]
        pdf = d.groupBy(*gcols).agg(*[_base_agg_expr(x).alias(x["id"]) for x in base]).toPandas()
        if pdf.empty:
            out.append({"name": a.get("name", ent), "entities": [], "summary": []})
            continue
        _add_derived_metrics(pdf, need)
        ents, summ = _action_before_after(pdf, ent, tcol, m, vol, need)
        # the same per product, for the page's product picker (needs its own aggregation: medians don't add up)
        pcols = [c for c in cfg["dimensions"][0].get("columns", []) if c not in gcols]
        by_seg = {}
        if pcols:
            pp = d.groupBy(*(gcols + pcols)).agg(*[_base_agg_expr(x).alias(x["id"]) for x in base]).toPandas().dropna(subset=pcols)
            if not pp.empty:
                _add_derived_metrics(pp, need)
                for sg, g in pp.groupby(_labels(pp, pcols)):
                    by_seg[str(sg)] = _action_before_after(g, ent, tcol, m, vol, need)[1]
        # displacement: volume at neighbours of the blocked entity
        disp = []
        nc = a.get("neighbor_column")
        if nc:
            acts = df.where(F.col(dcol).isNotNull()).groupBy(ent).agg(F.min(F.to_date(F.col(dcol))).alias("adate"),
                                                                      F.first(nc, ignorenulls=True).alias("nb"))
            # Count per neighbour area, entity and day first (small), then match blocked entities in pandas.
            # Joining every application with every blocked entity of its area multiplies rows.
            ap = acts.where(F.col("nb").isNotNull()).toPandas()
            dp = pd.DataFrame()
            if not ap.empty:
                areas = [x for x in ap["nb"].dropna().unique().tolist()]
                day = (df.where(F.col(nc).isin(areas) & F.col(ent).isNotNull())
                         .groupBy(nc, ent, "__date").count().toPandas())
                if not day.empty:
                    j = day.merge(ap.rename(columns={"nb": nc, ent: "__blocked"}), on=nc)
                    j = j[j[ent].astype(str) != j["__blocked"].astype(str)]
                    wk = np.floor((pd.to_datetime(j["__date"]) - pd.to_datetime(j["adate"])).dt.days / 7)
                    j = j[(wk >= -win) & (wk < win)].assign(__period=np.where(wk[(wk >= -win) & (wk < win)] < 0, "before", "after"))
                    dp = j.groupby(["__blocked", "__period"], as_index=False)["count"].sum()
            if not dp.empty:
                dpv = dp.pivot_table(index="__blocked", columns="__period", values="count", aggfunc="sum").fillna(0)
                for k, rr in dpv.iterrows():
                    b, af = float(rr.get("before", 0)), float(rr.get("after", 0))
                    disp.append({"blocked_entity": str(k), "neighbour_apps_before": b / win, "neighbour_apps_after": af / win,
                                 "change_pct": _num((af - b) / b) if b else None})
                disp.sort(key=lambda x: (x["change_pct"] or 0), reverse=True)
        out.append({"name": a.get("name", ent), "entity_column": ent, "metric": met, "window_weeks": win,
                    "summary": summ, "summary_by_segment": by_seg, "entities": sorted(ents, key=lambda x: x["action_date"], reverse=True)[:50],
                    "displacement": disp[:20]})
    return out


# --------------------------------------------------------------------------
# Incidents: merge, rank, status
# --------------------------------------------------------------------------

def build_incidents(findings: list[dict], ev: pd.DataFrame, cfg: dict, report_week, history: dict | None) -> list[dict]:
    ic = cfg.get("incidents", {})
    exp_m = ic.get("exposure_metric")
    vol_m = cfg["alerts"].get("volume_metric")

    def mval(seg, met, col="value"):
        if not met:
            return None
        e = ev[(ev["segment"] == seg) & (ev["metric"] == met)]
        return _num(e.iloc[0][col]) if len(e) else None

    # merge: a finding whose segment sits inside another finding's segment joins it;
    # findings sharing a top drill entity join each other
    groups: list[list[dict]] = []
    for f in findings:
        merge_on = set(cfg.get("investigation", {}).get("merge_on", []) or [])
        f["_entities"] = {(d["column"], t["value"]) for d in f["drill"] for t in d["top"][:2]
                          if t["delta"] > 0 and d["column"] in merge_on}
        # nesting is judged on every drill column, merging across segments only on merge_on columns
        f["_drill_top"] = {(d["column"], t["value"]) for d in f["drill"] for t in d["top"][:2] if t["delta"] > 0}
        placed = False
        for g in groups:
            for h in g:
                a, b = _seg_dict(f["segment"]), _seg_dict(h["segment"])
                def explains(parent, pd_, child_d):
                    if not all(child_d.get(k) == v for k, v in pd_.items()):
                        return False
                    extra = {(k, v) for k, v in child_d.items() if k not in pd_}
                    return bool(extra) and extra <= parent["_drill_top"]
                nested = explains(h, b, a) or explains(f, a, b)
                if nested or (f["_entities"] & h["_entities"]):
                    g.append(f)
                    placed = True
                    break
            if placed:
                break
        if not placed:
            groups.append([f])
    incs = []
    for g in groups:
        g.sort(key=lambda x: len(_seg_dict(x["segment"])))
        lead = g[0]
        # the amount at risk, and how much of it is above a usual week (the ranking)
        exposure = mval(lead["segment"], exp_m) or 0.0
        exposure_base = mval(lead["segment"], exp_m, "baseline") or 0.0
        vol_now, vol_base = mval(lead["segment"], vol_m), mval(lead["segment"], vol_m, "baseline")
        growth = (vol_now / vol_base - 1) if vol_now and vol_base else 0.0
        key = lead["segment"]
        incs.append({"key": key, "segments": [x["segment"] for x in g], "status_flag": lead["status"],
                     "cause": lead.get("cause"), "evidence": lead.get("evidence"),
                     "moves": lead["moves"], "drill": lead["drill"], "drill_weeks": lead.get("drill_weeks"), "clusters": lead["clusters"],
                     "triggers": lead["triggers"], "linked": lead.get("linked"), "timing": lead.get("timing"),
                     "entity_columns": list(cfg.get("investigation", {}).get("merge_on", []) or []),
                     "exposure": exposure, "exposure_base": exposure_base, "exposure_extra": exposure - exposure_base,
                     "growth": growth,
                     "entities": sorted(f"{c}={v}" for x in g for c, v in x["_entities"])})
    for f in findings:
        f.pop("_entities", None)
        f.pop("_drill_top", None)
    incs.sort(key=lambda x: x["exposure_extra"], reverse=True)
    # status against history
    rw = pd.Timestamp(report_week).strftime("%Y-%m-%d")
    contained_w = int(ic.get("contained_weeks", 2))
    close_w = int(ic.get("close_weeks", 6))
    hist = (history or {}).get("incidents", {})
    new_hist = {}
    current_keys = set()
    for inc in incs:
        h = None
        for k, hv in hist.items():
            if k == inc["key"] or set(hv.get("entities", [])) & set(inc["entities"]):
                h = (k, hv)
                break
        if h:
            inc["status"] = "ongoing"
            inc["first_seen"] = h[1].get("first_seen", rw)
            current_keys.add(h[0])
        else:
            inc["status"] = "new"
            inc["first_seen"] = rw
        new_hist[inc["key"]] = {"first_seen": inc["first_seen"], "last_flagged": rw, "quiet_weeks": 0,
                                "entities": inc["entities"], "cause": inc["cause"], "status": inc["status"]}
    for k, hv in hist.items():
        if k in current_keys or k in new_hist:
            continue
        if hv.get("status") == "closed":
            continue
        q = int(hv.get("quiet_weeks", 0)) + 1
        st = "closed" if q >= close_w else ("contained" if q >= contained_w else "ongoing (quiet)")
        new_hist[k] = {**hv, "quiet_weeks": q, "status": st}
    return incs, {"report_week": rw, "incidents": new_hist}


# --------------------------------------------------------------------------
# Run
# --------------------------------------------------------------------------

def _num(x):
    try:
        if x is None:
            return None
        x = float(x)
        if math.isnan(x) or math.isinf(x):
            return None
        return x
    except Exception:
        return None


EVAL_FIELDS = ["dimension", "segment", "metric", "value", "baseline", "change_abs", "change_pct", "volume", "z",
               "status", "as_of", "reasons", "level", "trend", "trend_from"]


def _sig(v, n=6):
    """Round a number to n significant digits for the results file; leave anything else."""
    if isinstance(v, (float, np.floating)):
        if not np.isfinite(v):
            return None
        return float(f"{float(v):.{n}g}")
    if isinstance(v, np.integer):
        return int(v)
    return v


def _pack_rows(pdf: pd.DataFrame, fields: list[str]) -> dict:
    """Rows as columns + arrays (field names once), numbers rounded: about 3x smaller than a list of dicts.
    The page turns it back into rows."""
    cols = [c for c in fields if c in pdf.columns]
    data = []
    for row in pdf[cols].itertuples(index=False, name=None):
        data.append([None if (not isinstance(x, (list, dict)) and pd.isna(x)) else _sig(x) for x in row])
    return {"columns": cols, "rows": data}


def _pack_trends(tr: pd.DataFrame, weeks: list[str]) -> dict:
    """Weekly trends as one series per segment and metric (weeks listed once): about 10x smaller than
    one row per week."""
    ix = {w: i for i, w in enumerate(weeks)}
    out = []
    if not tr.empty:
        for (dim, seg, met), g in tr.groupby(["dimension", "segment", "metric"], sort=False):
            vals = [None] * len(weeks)
            for w, v in zip(g["WEEK"], g["value"]):
                vals[ix[pd.Timestamp(w).strftime("%Y-%m-%d")]] = None if pd.isna(v) else _sig(float(v))
            out.append([dim, seg, met, vals])
    return {"weeks": weeks, "series": out}


def write_details(ev: pd.DataFrame, path: str) -> None:
    """Every segment x metric of the week, green ones included, as CSV for Excel or Spark.
    Not for the page: it grows with the number of shops, staff and models."""
    cols = ["dimension", "segment", "metric", "value", "baseline", "change_abs", "change_pct", "volume", "z", "status", "as_of", "reasons"]
    d = ev[[c for c in cols if c in ev.columns]].copy()
    if "reasons" in d:
        d["reasons"] = d["reasons"].apply(lambda r: "; ".join(r) if isinstance(r, list) else "")
    d.to_csv(path, index=False, encoding="utf-8", float_format="%.6g")


def _records(pdf: pd.DataFrame) -> list[dict]:
    if pdf is None or pdf.empty:
        return []
    p = pdf.copy()
    for c in p.columns:
        if pd.api.types.is_datetime64_any_dtype(p[c]):
            p[c] = p[c].dt.strftime("%Y-%m-%d")
    recs = p.to_dict(orient="records")
    for r in recs:
        for k, v in r.items():
            if isinstance(v, float):
                r[k] = _num(v)
    return recs


# --------------------------------------------------------------------------
# Timing: how long each step takes, and how long is left
# --------------------------------------------------------------------------

def _fmt_secs(x: float) -> str:
    x = _max(0, int(_round(x)))
    return f"{x // 60}m{x % 60:02d}s" if x >= 60 else f"{x}s"


class _Clock:
    """Times each step of a run, counts the Spark jobs it starts, and prints how much is left.

    `plan` maps step -> estimated seconds (from the trial runs). As steps finish, the estimate of
    what is left is corrected by how far finished steps of the same kind ran over or under."""

    def __init__(self, spark, quiet: bool = False, plan: dict | None = None, replan=None):
        self.t0 = time.time()
        self.quiet, self.plan, self.replan = quiet, plan, replan
        self.actual, self.jobs, self.extra = {}, {}, {}
        self.cur, self.cur_t = None, None
        try:
            self.sc = spark.sparkContext
        except Exception:      # Spark Connect has no SparkContext: no job counts, timing still works
            self.sc = None

    def start(self, phase: str):
        self.cur, self.cur_t = phase, time.time()
        if self.sc is not None:
            try:
                self.sc.setJobGroup("fraud_monitor:" + phase, phase)
            except Exception:
                pass

    def done(self, msg: str | None = None):
        if self.cur is not None:
            self.actual[self.cur] = time.time() - self.cur_t
            if self.sc is not None:
                try:
                    self.jobs[self.cur] = len(self.sc.statusTracker().getJobIdsForGroup("fraud_monitor:" + self.cur))
                except Exception:
                    pass
            self.cur = None
            if self.replan:
                self.replan(self)
        if msg:
            self.say(msg)

    def left(self):
        """Estimated seconds left. A step is corrected only by how steps of the same kind ran
        (the metric steps by the finished metric steps): a slow load says little about the rest."""
        if not self.plan:
            return None
        kind = lambda p: p.split(":")[0]
        total = 0.0
        for p, est in self.plan.items():
            if p in self.actual:
                continue
            same = [q for q in self.actual if q in self.plan and kind(q) == kind(p)]
            e = _sum(self.plan[q] for q in same)
            corr = _min(2.0, _max(0.5, _sum(self.actual[q] for q in same) / e)) if same and e > 1 else 1.0
            total += est * corr
        return total

    def say(self, msg: str):
        if self.quiet:
            return
        left = self.left()
        tail = f" · about {_fmt_secs(left)} left" if left is not None and left >= 1 else ""
        print(f"[fraud_monitor {_fmt_secs(time.time() - self.t0):>6}] {msg}{tail}", flush=True)

    def stop(self):
        if self.sc is not None:
            try:
                self.sc.setLocalProperty("spark.jobGroup.id", None)
                self.sc.setLocalProperty("spark.job.description", None)
            except Exception:
                pass


def _trial(cfg: dict, spark, src, frac: float, seed: int):
    """Run the whole pipeline on a sample, investigating at most 3 segments; return its clock."""
    c = json.loads(json.dumps(cfg))
    c.setdefault("investigation", {})["max_segments"] = _min(3, int(c["investigation"].get("max_segments", 5)))
    sample = src if frac >= 1 else src.sample(fraction=frac, seed=seed)
    clock = _Clock(spark, quiet=True)
    try:
        rows = sample.count()
        _run(c, spark, None, None, sample, None, True, clock)
    finally:
        clock.stop()
    clock.extra["rows"] = rows
    return clock


def estimate(config, spark: SparkSession | None = None, df: DataFrame | None = None,
             report_week: str | None = None, say=print) -> dict:
    """Estimate how long a full run takes, without running it.

    After a warm-up on a few thousand rows, runs the whole pipeline on two samples (about 1.25% and
    5% of rows, 10k to 400k, investigating at most 3 segments) and times every step. For each Spark step the difference between the two shows the
    cost per row and the rest is its fixed cost, so each step is estimated as fixed + rows x cost
    per row. Status and writing grow with the number of segments, which a sample already shows,
    so they keep the larger sample's time. Investigation is time per flagged segment x segments;
    the real run fixes it once it knows how many segments are flagged.
    Returns {"seconds", "rows", "plan", "per_flagged_segment", ...}.
    """
    t_all = time.time()
    cfg = load_config(config)
    if report_week:
        cfg["time"]["report_week"] = str(report_week)
    spark = spark or SparkSession.builder.getOrCreate()
    checked, problems, _ = check_config({**cfg, "_df_given": df is not None})
    if problems:
        raise ValueError(f"Config problems ({len(problems)}), fix these and run again:\n- " + "\n- ".join(problems))
    src = df if df is not None else read_source(spark, checked)
    rows = src.count()
    if rows == 0:
        raise ValueError("The source has no rows.")
    target = _min(400_000, _max(40_000, 0.05 * rows))
    f2 = _min(1.0, target / rows)
    f1 = f2 / 4
    say(f"[fraud_monitor] estimating: {rows:,} rows; trial runs on about {int(rows * f1):,} and {int(rows * f2):,} rows")
    t = time.time()
    # warm-up on a few thousand rows: the first run in a session pays Spark's start-up and code
    # generation, which would otherwise make the small trial look slow and hide the cost per row
    _trial(cfg, spark, src.limit(3000), 1.0, 3)
    small = _trial(cfg, spark, src, f1, 11)
    big = _trial(cfg, spark, src, f2, 7)
    trial = time.time() - t
    n1, n2 = small.extra["rows"], big.extra["rows"]
    plan = {}
    for phase, t2 in big.actual.items():
        if phase == "investigate":
            continue
        t1 = small.actual.get(phase, t2)
        if phase in ("check", "status", "write") or n2 <= n1:
            plan[phase] = t2
            continue
        per_row = _max(0.0, (t2 - t1) / (n2 - n1))
        fixed = _max(0.0, t2 - per_row * n2)
        plan[phase] = fixed + per_row * rows
    # investigation: time per segment from the larger trial, scaled like the metric steps
    inv_n = _max(big.extra.get("investigated", 0), 0)
    m = [p for p in plan if p.startswith("metrics:")]
    if inv_n:
        per_seg = big.actual.get("investigate", 0) / inv_n
    else:
        iv = checked.get("investigation", {})
        passes = len(iv.get("drill_columns", []) or []) + len(iv.get("cluster_columns", []) or []) + 1
        per_seg = passes * (_sum(plan[p] for p in m) / _max(len(m), 1)) * 0.3
    # more rows give more statistical power, so the full data flags more segments than a sample
    seen = big.extra.get("flagged_all", 0)
    expect_flag = _min(int(checked.get("investigation", {}).get("max_segments", 5)),
                       _max(1, int(_round(seen * math.sqrt(rows / _max(n2, 1))))))
    plan["investigate"] = per_seg * expect_flag
    secs = _sum(plan.values())
    say(f"[fraud_monitor] estimated total: about {_fmt_secs(secs)} (estimating took {_fmt_secs(trial)}; "
        f"assumes {expect_flag} flagged segments, refined once the real run has its status)")
    return {"seconds": secs, "rows": rows, "trial_rows": [n1, n2], "trial_seconds": trial,
            "estimate_seconds_taken": time.time() - t_all, "plan": plan, "per_flagged_segment": per_seg,
            "trial_segment_weeks": big.extra.get("segment_weeks"), "assumed_flagged": expect_flag}


def run(config, spark: SparkSession | None = None, out_path: str | None = None,
        history_path: str | None = None, df: DataFrame | None = None, sample_path: str | None = None,
        report_week: str | None = None, estimate_first: bool = True, estimate_only: bool = False,
        cases_path: str | None = None, details_path: str | None = None) -> dict:
    """Run the full weekly pipeline and return (and optionally write) the results.

    estimate_first: before the real work, time a trial run on a sample and print the expected
    total; every step then prints how long is left. estimate_only: do just that and return the
    estimate (see estimate()) without running.

    report_week: any date inside a past week to look back at that week as if it were
    this week, judged against the baseline weeks just before it. In that review mode
    the incident history is read but never overwritten, so the weekly run is not disturbed.
    """
    cfg = load_config(config)
    review = bool(report_week)
    if report_week:
        cfg["time"]["report_week"] = str(report_week)
    spark = spark or SparkSession.builder.getOrCreate()
    # Arrow makes Spark -> pandas copies much faster; Spark falls back by itself when pyarrow is missing.
    try:
        import pyarrow  # noqa: F401
        arrow_keys = ["spark.sql.execution.arrow.pyspark.enabled", "spark.sql.execution.arrow.pyspark.fallback.enabled"]
    except ImportError:
        arrow_keys = []  # without pyarrow, leave Spark's settings as they are (no warning on every copy)
    arrow_before = {k: spark.conf.get(k, None) for k in arrow_keys}
    for k in arrow_keys:
        spark.conf.set(k, "true")
    try:
        est = None
        if estimate_first or estimate_only:
            est = estimate(cfg, spark, df=df)
            if estimate_only:
                return est
        clock = _Clock(spark, plan=dict(est["plan"]) if est else None, replan=_replanner(est) if est else None)
        try:
            return _run(cfg, spark, out_path, history_path, df, sample_path, review, clock, cases_path, details_path)
        finally:
            clock.stop()
    finally:
        for k, v in arrow_before.items():
            if v is None:
                spark.conf.unset(k)
            else:
                spark.conf.set(k, v)


def _replanner(est: dict):
    """Once the real run knows its segment-weeks and how many segments are flagged, fix the
    estimates of the steps that depend on them (status and investigation)."""
    def replan(clock):
        if clock.plan is None:
            return
        sw, sw_trial = clock.extra.get("segment_weeks"), est.get("trial_segment_weeks")
        if sw and sw_trial and "status" not in clock.actual and "status" in clock.plan:
            clock.plan["status"] = est["plan"]["status"] * sw / sw_trial
        if "flagged" in clock.extra and "investigate" not in clock.actual and est.get("per_flagged_segment") is not None:
            clock.plan["investigate"] = est["per_flagged_segment"] * clock.extra["flagged"]
    return replan


def _run(cfg, spark, out_path, history_path, df, sample_path, review, clock, cases_path=None, details_path=None) -> dict:
    clock.start("check")
    cfg, problems, notes = check_config({**cfg, "_df_given": df is not None})
    cfg.pop("_df_given", None)
    if problems:
        raise ValueError(f"Config problems ({len(problems)}), fix these and run again:\n- " + "\n- ".join(problems))
    clock.done()
    for n in notes:
        clock.say("skipped: " + n)
    clock.start("prepare")
    raw = load_data(spark, cfg, df)  # stops if a column in use is missing; reads only the columns in use
    data, trig_names, lever_info = prepare(raw, cfg)
    data.cache()
    max_date = data.agg(F.max("__date")).collect()[0][0]
    metrics = all_metrics(cfg, trig_names, lever_info)
    clock.done(f"prepared: {len(raw.columns)} columns, data through {max_date}; {len(trig_names)} triggers, {len(metrics)} metrics")

    longs, wide_by_dim = [], {}
    for dim in cfg["dimensions"]:
        dsrc = data
        if dim.get("drop_nulls", True):
            for c in dim.get("columns", []):
                dsrc = dsrc.where(F.col(c).isNotNull())
        clock.start("metrics:" + dim["name"])
        pdf = compute_metrics(dsrc, metrics, dim.get("columns", []))
        apply_maturity(pdf, metrics, max_date)
        wide_by_dim[dim["name"]] = pdf
        longs.append(to_long(pdf, dim, metrics))
        clock.extra["segment_weeks"] = clock.extra.get("segment_weeks", 0) + len(pdf)
        last = dim is cfg["dimensions"][-1]
        clock.done(f"metrics by {dim['name']}: {len(pdf):,} segment-weeks" if not last else None)
        if last:
            clock.say(f"metrics by {dim['name']}: {len(pdf):,} segment-weeks")
    clock.start("status")
    long = pd.concat(longs, ignore_index=True)
    first_dim = cfg["dimensions"][0]["name"]
    report_week = pick_report_week(wide_by_dim[first_dim], cfg, max_date)
    long = long[long["WEEK"] <= report_week]

    ends = observed_weeks(data, metrics, report_week)
    ev = evaluate(long, metrics, cfg, report_week, ends)
    seg_stat = segment_status(ev)
    _iv = cfg.get("investigation", {})
    clock.extra["flagged_all"] = int(seg_stat["status"].isin(_iv.get("statuses", ["red"])).sum())
    clock.extra["flagged"] = _min(int(_iv.get("max_segments", 5)),
                                  int(seg_stat["status"].isin(_iv.get("statuses", ["red"])).sum()))
    clock.done(f"status for week {report_week:%Y-%m-%d}: " + ", ".join(f"{k} {v}" for k, v in seg_stat["status"].value_counts().items()))

    clock.start("strategy")
    s = cfg.get("strategy", {})
    psis, clogs = [], []
    min_vol = float(cfg["alerts"].get("min_volume", 0) or 0)
    psi_mx: list = []
    mx_cap = int(s.get("psi_matrix_max_segments", 40))
    for lv in strategy_levels(cfg):
        sdim = next(d for d in cfg["dimensions"] if d["name"] == lv)
        mx_lv: list = []
        p_ = psi_table(data, cfg, report_week, sdim.get("columns", []), matrix=mx_lv)
        if not p_.empty:
            p_ = p_[p_["n_current"] >= min_vol] if min_vol else p_
            p_.insert(0, "dimension", lv)
            psis.append(p_)
            # heatmap: same segments as the PSI table, biggest first, capped per level
            keep = p_[p_["population"] == "applicants"].sort_values("n_current", ascending=False)["segment"].head(mx_cap)
            keep = set(keep)
            for m in mx_lv:
                if m["segment"] in keep:
                    m["dimension"] = lv
                    psi_mx.append(m)
        c_ = change_log(long, cfg, report_week, lv, metrics)
        if not c_.empty:
            clogs.append(c_)
    psi = pd.concat(psis, ignore_index=True) if psis else pd.DataFrame()
    clog = pd.concat(clogs, ignore_index=True) if clogs else pd.DataFrame()
    clock.done(f"underwriting changes: {len(clog)} steps logged")

    clock.start("investigate")
    findings = investigate(data, cfg, metrics, ev, seg_stat, report_week, trig_names)
    classify(findings, ev, psi, clog, cfg, report_week, metrics)
    clock.extra["investigated"] = len(findings)
    clock.done(f"investigated {len(findings)} flagged segments")

    clock.start("actions")
    history = None
    if history_path:
        try:
            with open(history_path, "r", encoding="utf-8") as fh:
                history = json.load(fh)
        except FileNotFoundError:
            history = None
    incidents, new_history = build_incidents(findings, ev, cfg, report_week, history)
    actions = evaluate_actions(data, cfg, metrics, report_week)
    if sample_path:
        write_sample(data, cfg, findings, report_week, sample_path)
    if cases_path and incidents:
        n_cases = write_cases(data, cfg, incidents, report_week, trig_names, cases_path)
        for inc in incidents:
            inc["case_rows"] = n_cases.get(inc["key"], {"rows": 0, "total": 0})
    clock.done(f"{len(incidents)} incidents; {len(actions)} action types followed up")

    clock.start("write")

    nb = int(cfg["time"].get("baseline_weeks", 4))
    trend_dims = cfg.get("report", {}).get("trend_dimensions") or [first_dim]
    rp = cfg.get("report", {}) or {}
    keep_m = {m["id"] for m in metrics if m.get("alert", "none") != "none" and not m.get("hidden")}
    keep_m |= {x for x in (cfg["alerts"].get("volume_metric"), cfg.get("incidents", {}).get("exposure_metric")) if x}
    # weeks as text: numpy dates and pandas Timestamps are not equal dict keys on older numpy/pandas
    weeks = sorted({pd.Timestamp(w).strftime("%Y-%m-%d") for w in long["WEEK"].dropna().unique()})
    week_ix = {w: i for i, w in enumerate(weeks)}

    # Size: the results file holds what a person reads, so it is bounded by the config, not by how many
    # shops there are. Small segment levels are kept whole; a big level (more than big_level_segments)
    # keeps red / amber / watch segments and its keep_biggest biggest ones; segments behind incidents are
    # always kept. If the file would still be over max_results_mb, big levels are cut further (green first,
    # then watch, amber, red; smallest first). Everything is in the details file (details_path).
    if details_path:
        write_details(ev, details_path)
    must = set()
    for f in findings:
        must.add((f["dimension"], f["segment"]))
    sizes = ev.groupby("dimension")["segment"].nunique()
    big_n = int(rp.get("big_level_segments", 300))
    budget = float(rp.get("max_results_mb", 20)) * 1024 * 1024
    vol_m = cfg["alerts"].get("volume_metric")
    vol = {}
    if vol_m:
        vv = ev[ev["metric"] == vol_m]
        vol = dict(zip(zip(vv["dimension"], vv["segment"]), vv["value"].fillna(0)))
    rank_st = {"red": 0, "amber": 1, "watch": 2}
    order = {}   # big level -> segment keys, most worth keeping first
    keep_keys = set()
    for dim, g in seg_stat.groupby("dimension", sort=False):
        keys = list(zip(g["dimension"], g["segment"]))
        if rp.get("keep_all_segments") or sizes.get(dim, 0) <= big_n:
            keep_keys.update(keys)
            continue
        st = dict(zip(keys, g["status"]))
        flagged = sorted([k for k in keys if st[k] in rank_st], key=lambda k: (rank_st[st[k]], -vol.get(k, 0)))
        biggest = sorted([k for k in keys if st[k] not in rank_st], key=lambda k: -vol.get(k, 0))
        order[dim] = flagged + biggest
        cut_big = int(rp.get("keep_biggest", 100))
        keep_keys.update(flagged + biggest[:cut_big])
    keep_keys |= must

    def _pick(keys):
        km = pd.Series([k in keys for k in zip(ev["dimension"], ev["segment"])], index=ev.index)
        sm = pd.Series([k in keys for k in zip(seg_stat["dimension"], seg_stat["segment"])], index=seg_stat.index)
        tm = long["dimension"].isin(trend_dims)
        tr = long[tm & pd.Series([k in keys for k in zip(long["dimension"], long["segment"])], index=long.index)]
        return ev[km], seg_stat[sm], tr

    def _series(tr_long, keys_flag):
        out = {}
        sub = long[long["metric"].isin(keep_m)]
        sub = sub[[k in keys_flag for k in zip(sub["dimension"], sub["segment"])]]
        for (dim, seg, met), g in sub.groupby(["dimension", "segment", "metric"], sort=False):
            vals = [None] * len(weeks)
            for w, v in zip(g["WEEK"], g["value"]):
                vals[week_ix[pd.Timestamp(w).strftime("%Y-%m-%d")]] = None if pd.isna(v) else float(f"{float(v):.6g}")
            out.setdefault(f"{dim}\u0001{seg}", {})[met] = vals
        return out

    def _build(keys):
        ev_o, seg_o, tr = _pick(keys)
        flag = {k for k in keys if k in set(zip(seg_stat.loc[seg_stat["status"].isin(["red", "amber"]), "dimension"],
                                                 seg_stat.loc[seg_stat["status"].isin(["red", "amber"]), "segment"]))}
        return ev_o, seg_o, _pack_trends(tr, weeks), _series(None, flag)

    ev_out, seg_out, trends_pk, series = _build(keep_keys)
    est = len(json.dumps(_pack_rows(ev_out, EVAL_FIELDS), default=str)) + len(json.dumps(trends_pk, default=str)) \
        + len(json.dumps(series)) + 400_000
    tries = 0
    while est > budget and order and tries < 12:
        tries += 1
        shrink = est / budget
        keep_keys = set(must)
        for dim, g in seg_stat.groupby("dimension", sort=False):
            if dim not in order:
                keep_keys.update(zip(g["dimension"], g["segment"]))
        kept_now = set(seg_out[["dimension", "segment"]].itertuples(index=False, name=None))
        for dim, keys in order.items():
            n_now = sum(1 for k in keys if k in kept_now)
            n_new = _max(10, int(n_now / (shrink * 1.15)))
            keep_keys.update(keys[:n_new])
        ev_out, seg_out, trends_pk, series = _build(keep_keys)
        est = len(json.dumps(_pack_rows(ev_out, EVAL_FIELDS), default=str)) + len(json.dumps(trends_pk, default=str)) \
            + len(json.dumps(series)) + 400_000
    left_out = []
    seg_st = dict(zip(zip(seg_stat["dimension"], seg_stat["segment"]), seg_stat["status"]))
    allseg = ev[["dimension", "segment"]].drop_duplicates()
    for dim, g in allseg.groupby("dimension", sort=False):
        miss = [k for k in zip(g["dimension"], g["segment"]) if k not in keep_keys]
        if miss:
            cnt = pd.Series([seg_st.get(k, "too small or no data") for k in miss]).value_counts()
            left_out.append({"dimension": dim, "segments": len(miss), "by_status": {k: int(v) for k, v in cnt.items()}})
    if left_out:
        msg = "; ".join(f"{x['dimension']}: {x['segments']} segments ("
                        + ", ".join(f"{v} {k}" for k, v in x["by_status"].items()) + ")" for x in left_out)
        notes.append("Left out of the report to keep the file small, in the details file only: " + msg
                     + ("" if details_path else " (run with details_path to get it)"))
        clock.say("left out of the report: " + msg)

    results = {
        "engine_version": ENGINE_VERSION,
        "segment_series": {"weeks": weeks, "series": series},
        "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M"),
        "title": cfg.get("title", "Weekly fraud report"),
        "review_mode": review or bool(cfg["time"].get("report_week")),
        "report_week": report_week.strftime("%Y-%m-%d"),
        "data_max_date": str(max_date),
        "baseline_weeks": nb,
        "metrics": [{k: m.get(k) for k in ("id", "label", "agg", "column", "numerator", "denominator", "left", "right",
                                           "where", "format", "alert", "maturity_days", "pool_weeks", "coverage_min", "coverage_of", "trend_weeks", "reference_months", "group", "hidden", "auto")}
                    for m in metrics],
        "dimensions": cfg["dimensions"],
        "thresholds": cfg["alerts"],
        "triggers": trig_names,
        "levers": {k: {kk: vv for kk, vv in v.items() if kk != "flag"} for k, v in lever_info.items()},
        "segment_status": _records(seg_out),
        "evaluation": _records(ev_out[[c for c in EVAL_FIELDS if c in ev_out.columns]]),
        "trends": trends_pk,
        "left_out": left_out,
        "psi": _records(psi),
        "psi_matrix": psi_mx,
        "observed_weeks": {k: {"week": None if v["week"] is None else pd.Timestamp(v["week"]).strftime("%Y-%m-%d"),
                               "coverage": v["coverage"]} for k, v in ends.items()},
        "psi_levels": {"moderate": float(cfg.get("strategy", {}).get("psi_moderate", 0.1)), "major": float(cfg.get("strategy", {}).get("psi_major", 0.25))},
        "change_log": _records(clog),
        "incidents": incidents,
        "findings": findings,
        "actions": actions,
        "report": cfg.get("report", {}),
        "config_summary": {"filters": cfg["filters"], "source": cfg.get("source", {}).get("table", ""), "skipped": notes},
    }
    results = json.loads(json.dumps(results, default=str))
    if out_path:
        with open(out_path, "w", encoding="utf-8") as fh:
            # the file is compact (format 2): rows as columns + arrays, numbers rounded; run() returns plain rows
            ev_cols = [c for c in EVAL_FIELDS if c in ev_out.columns]
            packed = dict(results, evaluation={"columns": ev_cols, "rows": [[_sig(r.get(c)) for c in ev_cols] for r in results["evaluation"]]},
                          format=2)
            json.dump(packed, fh, ensure_ascii=False, separators=(",", ":"))
        mb = os.path.getsize(out_path) / 1024 / 1024
        clock.say(f"results file {mb:.1f} MB")
    if history_path and not review:
        with open(history_path, "w", encoding="utf-8") as fh:
            json.dump(new_history, fh, ensure_ascii=False, indent=1)
    data.unpersist()
    clock.done()
    clock.say("done" + (f": {out_path}" if out_path else ""))
    return results


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser(description="Weekly fraud monitoring engine")
    ap.add_argument("config")
    ap.add_argument("results")
    ap.add_argument("history", nargs="?", default=None)
    ap.add_argument("--week", default=None, help="any date in a past week to review that week")
    ap.add_argument("--no-estimate", action="store_true", help="skip the trial run that estimates the time")
    ap.add_argument("--estimate-only", action="store_true", help="only estimate how long a run takes")
    ap.add_argument("--details", default=None, help="CSV with every segment x metric (not for the page)")
    ap.add_argument("--cases", default=None, help="restricted case rows per incident, for the page's CSV export")
    args = ap.parse_args()
    r = run(args.config, out_path=args.results, history_path=args.history, report_week=args.week,
            estimate_first=not args.no_estimate, estimate_only=args.estimate_only,
            details_path=args.details, cases_path=args.cases)
    if args.estimate_only:
        print(f"Estimated run time: {_fmt_secs(r['seconds'])}")
        sys.exit(0)
    print("Done:", args.results)
