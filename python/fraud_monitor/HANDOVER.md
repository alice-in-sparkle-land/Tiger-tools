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

### 2026-12-17: first version

- **Asked:** a standalone HTML that handles the configuration plus Python functions that do the work, flexible metrics and segments, dummy data for illustration; later, a way to look at a past week (a spike two months ago); then "push to git".
- **Questions and answers:** placement → new `python/fraud_monitor/` with the page in `html/fraud-monitor/`. Repo rules (theme, Import/Export, tests) → push as is, fix later. Earlier in the chat: one application-level table holds everything; triggers come as a concatenated column or as 0/1 flags; suspicious and confirmed both count as the fraud signal; action history (shop block date and type, blacklist, employee cards) is folded onto each application.
- **Built:** the engine and page described above; z-score and minimum-cases gating after the first dummy run flagged about thirty shops on noise; merging only on entity columns; look-back runs with `report_week` that leave the incident history untouched; builtins copies of `sum`, `max`, `min`, `abs` so the engine survives `from pyspark.sql.functions import *`.
