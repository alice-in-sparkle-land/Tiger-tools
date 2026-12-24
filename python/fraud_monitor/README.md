# Fraud monitor

Weekly fraud monitoring for consumer finance products, driven entirely by a JSON config. One run takes one application-level table (one row per application) and returns a short weekly report: status per product, top incidents with their likely cause (fraud attack or unannounced underwriting change), investigation capacity, inferred underwriting changes, how past actions are holding up, and a watch list.

The config is built in [`html/fraud-monitor/fraud_monitor.html`](../../html/fraud-monitor/) (Configure tab), and the results are read in the same page (Report tab).

- **Runs in:** the server, with PySpark and pandas. Import the module or `exec` it in a notebook: it works after `from pyspark.sql.functions import *`.
- **Nothing hard-coded:** columns (fixed name → real column), filters, trigger format (one column listing hits, or one 0/1 column per trigger), derived columns (condition flags with all/any, "shared by N or more applications" flags, bands, days between), segment levels, metrics (count, distinct count, sum, average, median, min, max, ratio, difference, each with conditions and its own alert rule), product levers (down payment, limit…), investigation, actions and incident rules.
- **Privacy:** real column names live only in your config file. The results file holds aggregates by segment only. Application ids go only to an optional restricted sample CSV.

## Usage

```python
import fraud_engine as fe

results = fe.run("fraud_config.json", spark,
                 out_path="fraud_results.json",
                 history_path="incident_history.json",               # keeps incident status week to week
                 sample_path="investigation_sample_RESTRICTED.csv")  # optional: ids for investigators
```

- Pass a Spark DataFrame you already have: `fe.run(cfg, spark, df=my_df, ...)`. `cfg` can be a path or a dict.
- **From pandas:** convert with blanks as real empty values, `sdf = spark.createDataFrame(pdf.astype(object).where(pdf.notna(), None))`, then pass `df=sdf`. A plain `spark.createDataFrame(pdf)` turns blank text into "nan" (the run stops) and blank numbers into NaN (counted as not empty, so FPD30 rates go wrong silently).
- **Look back at a past week:** `fe.run("fraud_config.json", spark, out_path="review.json", report_week="2026-10-14")`. Any date in that week. It is judged against the baseline weeks just before it, and the incident history is not changed.
- **How long will it take?** By default the run first times two small trial runs and prints an estimate, then every step prints how long is left:

  ```
  [fraud_monitor] estimated total: about 1m13s (estimating took 49s; assumes 15 flagged segments, ...)
  [fraud_monitor    21s] prepared: 28 columns, data through 2026-12-13; ... · about 1m09s left
  [fraud_monitor    45s] status for week 2026-12-07: ... · about 39s left
  ```

  `estimate_only=True` returns just the estimate without running. `estimate_first=False` skips it (the trials cost under a minute: a warm-up on 3,000 rows, then about 1.25% and 5% of the rows, 10k to 400k, investigating at most 3 segments).
- Shell: `python fraud_engine.py fraud_config.json fraud_results.json [incident_history.json] [--week 2026-10-14] [--estimate-only | --no-estimate]`.

Open the results JSON in the page's Report tab.

## Columns you don't have

Declare only the columns your table has. The config follows from that: anything built on a column you don't declare switches off by itself, down the chain. A derived column, then the metrics built on it, the metrics built on those, segment levels, levers, triggers, and every investigation, action or report choice that names them. Each one prints a note (`[fraud_monitor ...] skipped: Off: metric shared_device_rate (needs DEVICE_ID).`) and is listed in the report's appendix. Declare the column later and it comes back.

The run stops, before Spark reads anything and with one list, only when:

- the date column is not declared;
- a filter uses a column that is not declared (dropping a filter would change which applications every number covers, so you decide);
- a definition is broken: unknown calculation, duplicate id, a ratio naming something that is not a metric, a sum with no column;
- nothing is left: no segment level or no metric switched on.

A fixed name with an empty real column is simply not declared. If a column you use is missing from the data, the message suggests the right name when only upper/lower case differs.

On the page: it starts empty; every column picker offers only declared columns; ★ marks the columns you must declare (the date column, and any column a filter uses); each column shows what switches off without it; switched-off items stay in their section, greyed, with "Off: needs X"; Download JSON writes only what is switched on.

## What each step does

1. **Prepare:** rename columns, apply filters, build weeks, turn triggers into 0/1 columns plus `ANY_TRIGGER` and the metric `trg_any_n`, build derived columns, build lever helper columns.
2. **Monitor:** every metric for every segment and week. The report week is compared with the segment's own baseline (last N weeks). Red / amber need a big enough % move, a z-score that rules out noise for that volume (binomial for rates, Poisson for counts), and a minimum number of cases behind a rate. Metrics with `maturity_days` (FPD30, FPD60) are blank for weeks too young to have matured, and are judged on their **latest matured week** instead of the report week (the report shows "wks …" beside them). Set `pool_weeks` (page: "Judge over last N weeks") to judge a rate over its last N matured weeks pooled (sum of cases / sum of loans), against the N baseline weeks before them pooled the same way, so rare rates like FPD30 can be judged on small segments such as shops. For these, "minimum volume" counts the loans behind the window and "minimum cases" the cases in it. A segment red on such a metric is drilled down over the same weeks. The engine widens `lookback_weeks` by itself when a matured or pooled metric needs more history.

**FPD alarms (outcomes seen late).** For a rate, set `coverage_min` (e.g. 0.9) and `coverage_of` (e.g. `approved`): it is judged on the latest week where its denominator (the observed loans, e.g. your FPD0 observation flag) is at least that share of `coverage_of`, over the whole table, so every segment uses the same week (`results["observed_weeks"]`). Two more checks run on such metrics (and on any with `maturity_days` or `pool_weeks`):
- **Rising:** the weekly rate went up every week for the last `trend_weeks` (default 4; 0 = off). Amber, if the rise from first to last also passes "Ignore moves smaller than", the amber %, the z-score and minimum cases.
- **Above its usual level:** the last `trend_weeks` weeks pooled vs the `reference_months` (default 3; 0 = off) before them pooled, with the normal amber / red rules. Catches a rise that has gone flat, which the short baseline gets used to. With less history than set, the shorter reference is used and the reason says so.
The same works for every FPD (FPD0, FPD30, FPD60, later FPD90): on the page, section 8 → **Add an FPD rate**, pick the outcome column and its observation flag, and it creates `<col>_n` (cases among observed loans), `<col>_obs` (observed loans) and `<col>_rate` with the alarm up, coverage 0.9 of `approved`, rising 4 weeks and usual level 3 months. The example config does this for FPD0, FPD30 and FPD60.
Each evaluation row carries `reasons` (shown as "Why" on incident cards and in the segment panel, and as a short tag in the portfolio), `level` and `trend`. A segment flagged by these is drilled down over the same weeks.

**Case export for investigators.** `run(..., cases_path="…cases_RESTRICTED.json")` writes, for each incident, the applications behind it, each with a reason: its shops and staff (`export.entity_columns`, default `investigation.merge_on`) that explain at least 30% of the increase, shared identifiers (`cluster_columns`) used by `cluster_min_count`+ applications, and triggers that went up by half and by 3+. Rows come from the weeks the incident was judged on, at most `export.max_rows` per incident (default 500, in priority order, then most reasons first), with the columns in `export.columns`. `PRIORITY` says what to look at first: `1` shares a phone or device and is not investigated yet, `2` trigger only and not investigated yet, `3` same shop or employee only, `Done` already sent to investigators or already has a result. The file is separate from the results on purpose (application ids). In the report's Incidents tab, open it next to the results, tick incidents (or "Select all red") and click "Export CSV". The page keeps it in memory only.

**Results file size.** The results file holds what the report shows, so its size depends on the config, not on how many shops or staff there are. A segment level with more than `report.big_level_segments` (default 300) segments keeps its red, amber and watch segments plus its `report.keep_biggest` (default 100) biggest; smaller levels are kept whole; segments behind incidents are always kept. Segments too small to judge are not written. If the file would still exceed `report.max_results_mb` (default 20), big levels are cut further (green first, then watch, amber, red; smallest first). What was left out is listed in `left_out`, in the run's notes and above the appendix search. The file is compact (`"format": 2`: metric results as columns + arrays, trends as weekly series, numbers to 6 significant digits, no indentation); `run()` itself still returns the metric results as plain rows. Run with `details_path="details.csv"` (CLI `--details`) to get every segment × metric, green included, for Excel or Spark. On a 422k-row test with 5,000 shops and 12,000 staff, shop-level trends on: the old engine ran out of memory; the new one wrote 1.5 MB in about 80 s.

**Change log steps** compare up to `strategy.step_before_weeks` (default 8) weeks before a week with every week since (at least `step_window_weeks`), so a blip that reverts doesn't count as a change.
3. **Underwriting changes:** on one or more segment levels (e.g. Product and Product × Model), PSI of the score mix (applicants and approved) and a change log of step changes in chosen metrics and product levers, with the week each happened. A step must be real: for a rate, the jump is weighed by the applications behind each side (z ≥ `strategy.step_z`, default 3); for anything else, it must beat the series' own week-to-week wobble. Segments under the minimum volume, and rows with no value for the level (e.g. no model on cash loans), are left out. The results also carry `psi_matrix`: for each segment (the biggest `strategy.psi_matrix_max_segments` per level, default 40) and population, the weekly share of each baseline score decile over the whole window and each week's PSI against the baseline. The report shows it as **Score mix over time** in the Underwriting tab. Incident cards also show a **History** line: past blocks and sanctions of the shops and staff named in the drill-down (or "none on record").
4. **Investigate flagged segments** (at most `investigation.max_segments`, default 5, broad levels first so a red product is always covered, then the biggest moves): where the increase concentrates by drill-down column, clusters of shared identifiers, triggers that grew, and the history (blocks, sanctions) of the shops and staff involved.
5. **Classify:** likely fraud attack, likely underwriting change, both, or possible underwriting change when only product terms moved. A cause cannot come after its effect: FPD0 / FPD30 are judged on older applications, so a change dated after the last of those weeks is listed as "too late to be the cause" and never counts. If nothing else explains the move, the label is "Unclear: the rise started before any change we found", with a **Timing** line.
   Each incident also counts its **linked applications** (sharing a cluster column with `cluster_min_count`+ others, in the weeks it was judged on): how many, how many were already sent to investigators (`investigation.sent_column`, default `INV_SENT`), how many of those were suspicious or confirmed, and the shop and employee most of them went through.
6. **Incidents:** merge segments that are one attack (nested segments the parent's drill-down points to, or shared `merge_on` entities), rank by the amount at risk above a usual week (`incidents.exposure_metric` this week minus its baseline average), with the share held by the shops and staff behind it, status new / ongoing / contained / closed against the history file.
7. **Actions:** before vs after each block or sanction by type, and volume moving to neighbours after a block. Also split per segment of the first level (`summary_by_segment`), for the page's product picker; the neighbour check covers all products together.

## Large data (millions of rows)

Measured on 2.1 million generated applications, 1,500 shops and 4,500 employees, five segment levels including Product × Employee, on a 2-core local Spark session:

| | Before | Now |
| --- | --- | --- |
| Total run | 431 s | 91 s |
| Status per segment and metric | 300 s | 2.5 s |
| Results file | 67 MB | 3.4 MB |

What makes it scale:

- **Status** is computed with whole-table pandas operations, not one segment at a time.
- **Shared phone / device flags** count with a `groupBy` and a join, not a window, so empty values cannot pile into one task. Dummy values can be listed in the derived column's `ignore_values` and never count as shared.
- **Neighbour check after blocks** counts per area, shop and day first, then matches blocked shops on that small table.
- **Investigation** computes only the metrics each drill-down needs.
- **Only the columns the config uses** are read and cached.
- **Spark → pandas copies use Arrow** when pyarrow is installed; your Spark settings are restored after the run.
- **The results file** keeps a compact weekly series (`segment_series`) for every red and amber segment at any level, for the report's in-place panels (about 20 KB for 14 segments). It keeps every segment of the first level, the watch list of the first two levels, and red / amber segments of any level. Set `"report": {"keep_all_segments": true}` to keep everything.
- **Each step prints its time and how long is left** (see "How long will it take?" above).

Most of the remaining time is Spark work (the metric aggregations and the investigation drill-downs), which grows with the cluster.

## Dummy data and example

- `make_dummy_data.py`: writes `dummy_applications.csv`, 13 invented weeks, three products, with a planted fraud ring (shop S017 from 3 Dec), a cash loan underwriting relax (30 Nov), a revolving limit relax (16 Nov), an approval relax on one phone model only ("iPhone 18 Pro Max Burgundy", 23 Nov), a full block, a random 50% block and a yellow card.
- `example_config.json`: a full config for the dummy data, usable as a template.
- `run_example.py`: runs it locally and writes `example_results.json`.

## Tests

```
python python/fraud_monitor/tests/test_dummy_run.py
python python/fraud_monitor/tests/test_missing_columns.py
```

`tests/test_missing_columns.py` runs a table with only 23 columns (no district, outstanding, device, FPD60 or employee sanctions) with the full example config: it runs as it is, the right parts switch off, and the planted cases are still found; plus chains and broken configs.

`test_dummy_run.py` runs the engine after `from pyspark.sql.functions import *` on the dummy data and checks that the ring is labelled a fraud attack, the cash loan move an underwriting change, the revolving limit step is logged with its week, and a look-back run works.

## Status

Tested on a local Spark session (PySpark 4, pandas 3), not yet on the server. See [`HANDOVER.md`](HANDOVER.md) for what is still missing against the repo rules.
