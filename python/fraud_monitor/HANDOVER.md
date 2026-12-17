# Fraud monitor: handover

## Why it exists (in the owner's words, summarised)

As fraud manager across many consumer finance products, each with many sub-segments, I want a weekly report to glance through every product: is it still fine, if not what happened and how big is it, and how do we react. Confirmed fraud labels are few, because investigators only review what their capacity allows, so the system must lean on proxies (FPD0/30/60, triggers, shared phones and devices). Underwriting is a separate team that changes strategy without telling us; a relaxed strategy raises risk and fraud numbers too, so the report must tell an underwriting change apart from a fraud attack. Columns can't be shared because of data policy, so everything goes through a config where I fill in my own column names. Metrics, segments (phone, device, product, location…) and how they are calculated (sum, count, distinct count, ratio…) must be defined, not hard-coded. The report must stay short so it sticks with the manager.

## Code map

| File | What it holds |
| --- | --- |
| `fraud_engine.py` | All calculation logic. `run()` is the entry point. Sections: config, loading and preparing data, levers, metrics, baselines and status, strategy change detection, investigation, classification, actions, incidents, run. |
| `example_config.json` | Full config for the dummy data. |
| `make_dummy_data.py` | Invented application-level table with planted cases. |
| `run_example.py` | Local run on the dummy data. |
| `tests/test_dummy_run.py` | End-to-end check after the notebook star import. |
| `../../html/fraud-monitor/` | The page: Configure tab writes the config, Report tab reads the results. Edit `src/template.html`, then run `build.py`. |

The requirements doc (purpose, each step's inputs, what it does and produces, controls) was written in Claude Docs: "Fraud monitoring system requirements".

## Known gaps against the repo rules (owner chose "push as is, fix later")

- The page has no Ghibli theme yet.
- Import / Export is plain JSON open / save, without the app id envelope, Merge or Replace.
- Tests cover the dummy-data run only: no broken-input or edge-case tests yet.
- Not yet run on the server (Python 3.9, PySpark 3.x). Type hints use `from __future__ import annotations`, so 3.9 should parse them.
- The engine is a separate monitor from `python/monitoring/segment_monitor.py`. They overlap in segment alarms; worth deciding later whether to share code.

## Change log

### 2026-12-17: ready for millions of rows

- **Asked:** "I need optimization to adapt with million rows?" Then "Ok" to the plan: fix the slow and risky parts, benchmark before and after on a few million rows, check results stay the same, push.
- **Measured before:** 2.1M generated rows, 1,500 shops, 4,500 employees: 431 s, of which 300 s in the pandas status loop; results file 67 MB.
- **Built:** vectorised `evaluate`, `_z_scores`, `segment_status` and segment labels; shared flags via groupBy + join with `ignore_values` (also in the page's derived column editor); neighbour check on per-day counts; investigation computes only the metrics it needs (`_metric_closure`); only used columns are read (`used_aliases`); Arrow for Spark → pandas when pyarrow exists, settings restored; slimmer results (`report.keep_all_segments` to keep all); a timed print per step (repo rule).
- **Checked:** on the dummy data, evaluation (5,069 rows) and segment status are identical; incidents, causes, drill-downs, change log and actions identical apart from last-digit rounding; PSI differs by at most 0.0005 because its score bands use approximate quantiles, which depend on data order, and no PSI level changed. Test passes. Measured after: 91 s, results 3.4 MB.
- **Not changed (offered earlier, not yet agreed):** empty column mappings still stop the run, and names are still matched with exact case.

### 2026-12-17: one live "Download JSON"

- **Asked:** "I change the source in basic part. But the config doesn't change." Then: "give one download json option".
- **Found:** the change was saved and downloaded correctly, but the JSON preview in section 14 was drawn once and never refreshed, so it kept showing the old source. Problem messages only refreshed on "Check again".
- **Questions and answers:** one "Download JSON" button in section 14 that downloads exactly what the JSON box shows, top-bar save button removed, box and messages update on every change → "ok".
- **Built:** section 14 now shows the current config and its problems live, with a single Download JSON button and a note about browsers renaming repeat downloads to `fraud_config (1).json`. Also fixed sideways scrolling at 360px (columns table, code block, PSI and actions tables, long cause labels), which the repo rules require.
- **Also checked (no change):** a pandas DataFrame works as `df` once converted with `spark.createDataFrame(pdf.astype(object).where(pdf.notna(), None))`. A plain `spark.createDataFrame(pdf)` fails (blank text becomes "nan") or, for numbers, turns blanks into NaN that counts as "not empty".

### 2026-12-17: first version

- **Asked:** a standalone HTML that handles the configuration plus Python functions that do the work, flexible metrics and segments, dummy data for illustration; later, a way to look at a past week (a spike two months ago); then "push to git".
- **Questions and answers:** placement → new `python/fraud_monitor/` with the page in `html/fraud-monitor/`. Repo rules (theme, Import/Export, tests) → push as is, fix later. Earlier in the chat: one application-level table holds everything; triggers come as a concatenated column or as 0/1 flags; suspicious and confirmed both count as the fraud signal; action history (shop block date and type, blacklist, employee cards) is folded onto each application.
- **Built:** the engine and page described above; z-score and minimum-cases gating after the first dummy run flagged about thirty shops on noise; merging only on entity columns; look-back runs with `report_week` that leave the incident history untouched; builtins copies of `sum`, `max`, `min`, `abs` so the engine survives `from pyspark.sql.functions import *`.
