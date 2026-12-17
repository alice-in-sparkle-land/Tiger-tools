# Tiger Tools

Work tools for the BNPL / risk datamart. These are SQL pipelines run by `raya.py` → `run_sql_folder()` on Spark, Impala and Oracle.

| Tool | Kind | Where it runs | What it's for |
|---|---|---|---|
| [`python/sql_pipeline/rerun_table.py`](python/sql_pipeline/) | Python function | Server, next to `sachGiaoKhoa.py` | Re-run one table and everything upstream of it, stopping at the first failure with the exact step and line |
| [`python/monitoring/segment_monitor.py`](python/monitoring/) | Python function | Server, next to `sachGiaoKhoa.py` | Spot abnormal increases in segments for metrics you define, over calendar, rolling and peer timeframes (z-score, Fisher, rank test), as of any date, and say whether each alarm is broad or driven by a few clients / sellers |
| [`python/monitoring/monitor.py`](python/monitoring/) | Python function | Server, next to `sachGiaoKhoa.py` | One `run_monitor(CONFIG)` for both monitors below (`kind: 'count'` or `'ratio'`), same reports |
| [`python/monitoring/change_monitor.py`](python/monitoring/) | Python function | Server, next to `sachGiaoKhoa.py` | Flag recent spikes and drops in category counts and shares (daily, weekly, monthly) as one offline HTML report |
| [`python/monitoring/risk_ratio_monitor.py`](python/monitoring/) | Python function | Server, next to `sachGiaoKhoa.py` | Flag recent changes in a default ratio (e.g. fpd30) by segment, by loans and by clients, with drill-down, top clients and an Explore tab |
| [`python/monitoring/send_report_email.py`](python/monitoring/) | Python function | Server | Email a monitor report: summary table in the body, the report zipped as an attachment |
| [`python/fraud_radar/merchant_fraud_workbench.ipynb`](python/fraud_radar/) | PySpark notebook | Server notebook (`spark`, `df`) | Merchant fraud early warning V3.0 (YARN optimized): rank shops for investigation from cash + liquid-product joint signals, repeat / cross-shop borrowing, associated exposure, unknown coverage, peer fallback, volume and robust diagnostics, with a daily investigation queue (200M exposure rule) |
| [`python/fraud_radar/merchant_fraud_backtest.ipynb`](python/fraud_radar/) | PySpark notebook | Server notebook (`spark`, `df`) → Parquet on HDFS | Merchant fraud early warning V3.0.1 backtest: run the same engine weekly over past as-of dates, writing dated, resumable snapshots for later FPD evaluation |
| [`python/fraud_radar/merchant_fraud_v3_0_2.ipynb`](python/fraud_radar/) | PySpark notebook | Server notebook (`spark`, `df`) → Parquet on HDFS | Merchant fraud early warning V3.0.2: backtest plus weighted robust score, statistical trigger and outcome evaluation (precision, FPD lift). Reference: [`REFERENCE.md`](python/fraud_radar/REFERENCE.md) |
| [`python/fraud_monitor/fraud_engine.py`](python/fraud_monitor/) | Python function | Server (PySpark + pandas) | Weekly fraud report from one application-level table and a JSON config: status per product, top incidents labelled fraud attack or unannounced underwriting change, capacity gap, inferred underwriting changes, past-action follow-up, look-back at any past week |
| [`html/fraud-monitor/`](html/fraud-monitor/) | Standalone HTML → `fraud_config.json`, reads results | Browser, offline | Build the fraud monitor config (columns, segments, metrics, rules) and read its weekly report, with a dummy-data example |
| [`html/sql-run-checker/`](html/sql-run-checker/) | Standalone HTML | Browser (computer or phone), offline | Check a pipeline folder for technical mistakes before running it |
| [`html/sql-doc-builder/`](html/sql-doc-builder/) | Standalone HTML | Browser, offline | Draft documentation, data flow, column lineage and a shareable read-only copy |
| [`html/monitor-config-builder/`](html/monitor-config-builder/) | Standalone HTML → `CONFIG` to paste | Browser (computer or phone), offline | Set up a monitor visually and copy the `CONFIG`: Ratio / Count for `run_monitor`, or Segment (metrics, timeframes, impact, combinations) for `run_segment_monitor` |
| [`html/fisher/`](html/fisher/) | Standalone HTML → generated `.py` | Browser, then the server notebook (`spark`, `df`) | Declare columns, metrics and comparisons; get one `.py` that backtests Fisher-test triggers for sellers receiving suspiciously more BNPL money (rolling, self and peer tests, precision, recall, lead time, default lift) |
| [`html/chart-loop-builder/`](html/chart-loop-builder/) | Standalone HTML → generated `.py` | Browser (computer or phone), then Jupyter (pandas `df`) | Build a chart set (lines, bars, stacked, combo, KPI cards, summary tables, ratios of ratios) once and loop it over every value of one or more columns, or draw it once for all data: the value in red, a grey benchmark, one PNG per value plus one PDF |

## Layout

```
docs/                     shared knowledge (how the pipeline really runs)
python/<topic>/           functions that run on the server, each with README + tests/
python/common/            helpers shared by several Python tools
html/<tool>/              one standalone .html per tool (+ src/ and build.py when it is built)
```

Start with [`docs/pipeline-rules.md`](docs/pipeline-rules.md). Every tool has to agree with it.
