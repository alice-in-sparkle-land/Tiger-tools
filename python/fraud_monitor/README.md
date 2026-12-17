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
- Shell: `python fraud_engine.py fraud_config.json fraud_results.json [incident_history.json] [--week 2026-10-14]`.

Open the results JSON in the page's Report tab.

## What each step does

1. **Prepare:** rename columns, apply filters, build weeks, turn triggers into 0/1 columns plus `ANY_TRIGGER` and the metric `trg_any_n`, build derived columns, build lever helper columns.
2. **Monitor:** every metric for every segment and week. The report week is compared with the segment's own baseline (last N weeks). Red / amber need a big enough % move, a z-score that rules out noise for that volume (binomial for rates, Poisson for counts), and a minimum number of cases behind a rate. Metrics with `maturity_days` (FPD30, FPD60) are blank for weeks too young to have matured.
3. **Underwriting changes:** PSI of the score mix (applicants and approved) and a change log of step changes in chosen metrics and product levers, with the week each happened.
4. **Investigate flagged segments:** where the increase concentrates by drill-down column, clusters of shared identifiers, triggers that grew, and the history (blocks, sanctions) of the shops and staff involved.
5. **Classify:** likely fraud attack, likely underwriting change, both, or possible underwriting change when only product terms moved.
6. **Incidents:** merge segments that are one attack (nested segments the parent's drill-down points to, or shared `merge_on` entities), rank by expected loss = exposure × likelihood × (1 + volume growth), status new / ongoing / contained / closed against the history file.
7. **Actions:** before vs after each block or sanction by type, and volume moving to neighbours after a block.

## Dummy data and example

- `make_dummy_data.py`: writes `dummy_applications.csv`, 13 invented weeks, three products, with a planted fraud ring (shop S017 from 3 Dec), a cash loan underwriting relax (30 Nov), a revolving limit relax (16 Nov), a full block, a random 50% block and a yellow card.
- `example_config.json`: a full config for the dummy data, usable as a template.
- `run_example.py`: runs it locally and writes `example_results.json`.

## Tests

```
python python/fraud_monitor/tests/test_dummy_run.py
```

Runs the engine after `from pyspark.sql.functions import *` on the dummy data and checks that the ring is labelled a fraud attack, the cash loan move an underwriting change, the revolving limit step is logged with its week, and a look-back run works.

## Status

Tested on a local Spark session (PySpark 4, pandas 3), not yet on the server. See [`HANDOVER.md`](HANDOVER.md) for what is still missing against the repo rules.
