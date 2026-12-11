# monitoring

Python tools that run on the server and produce **one offline HTML report** that flags recent changes. The report can then be emailed.

| File | What it does |
|---|---|
| `segment_monitor.py` | **Abnormal increases in segments**, for metrics you define (count, rate, sum, mean), over calendar periods (z-score), rolling day windows and peers (Fisher, rank test), **as of any date**. Each alarm says whether it is broad or driven by a few entities (clients, sellers, …). |
| `monitor.py` | **One function, `run_monitor(CONFIG)`, for both kinds** below. Write `CONFIG` with the [Monitor Config Builder](../../html/monitor-config-builder/). |
| `change_monitor.py` | Category columns (status, source, product, …): **counts and shares** by day, week and month. |
| `risk_ratio_monitor.py` | A default ratio (e.g. fpd30) by segment, **by loans and by distinct clients**, by week and month. Adds a drill-down, top clients and an Explore tab. |
| `send_report_email.py` | Emails either report: a summary table in the body, and the report zipped as an attachment. |

**On the server**, copy these files next to `sachGiaoKhoa.py`. Each file stands alone: it imports only standard Python, pandas, numpy, PySpark and `sachGiaoKhoa`, so there is nothing else to install or copy. Spark, `replace_sql_var` and `date_fm` come from `sachGiaoKhoa` unless you pass them in.

## segment_monitor.py: abnormal increases, any metric, any timeframe

```python
from segment_monitor import run_segment_monitor
CONFIG = {
    'title':      'Fraud watch',
    'out_path':   '/dbfs/FileStore/segment_monitor.html',
    'data':       'select * from your_schema.your_txn_table',   # SQL or a Spark DataFrame, one row per transaction / loan
    'date_col':   'txn_date',
    'as_of':      None,                       # 'YYYY-MM-DD' = run as if today were that day; None = today
    'segments':   ['channel', 'region', ['seller_group', 'region']],   # a list inside = a combination
    'entities':   ['client_id', 'seller_id'], # checked for concentration
    'amount_col': 'txn_amount',               # optional, for the "or amount above" volume gate
    'impact':     {'col': 'txn_amount', 'where': "status = 'approved'", 'label': 'approved amount'},   # optional
    'metrics': [
        {'name': 'bad_rule', 'type': 'rate', 'flag': 'n_bad_rules > 0'},          # any SQL condition
        {'name': 'repeat',   'type': 'rate', 'flag': 'n_appl_30d >= 3'},
        {'name': 'hot_model', 'type': 'count', 'where': "model = 'iphone17_orange'"},
        {'name': 'susp',   'type': 'rate',  'flag': 'f_suspicious', 'units': ['rows', 'client_id']},
        {'name': 'fpd30',  'type': 'rate',  'flag': 'f_pd30', 'base': 'f_pd30_obs', 'min_mature': 0.8},
        {'name': 'volume', 'type': 'count'},
        {'name': 'amount', 'type': 'sum',   'col': 'txn_amount'},
    ],
    'timeframes': [
        {'type': 'calendar', 'gran': 'weekly'},                       # z-score on the segment's own history
        {'type': 'rolling',  'recent_days': 7, 'base_days': [8, 35]}, # Fisher (rank test for sum / mean)
        {'type': 'peers',    'recent_days': 7},                       # Fisher: the value vs the rest of its column
    ],
    'combos':     {'cols': ['age_band', 'province', 'model', 'shop'], 'max_depth': 3,      # optional
                   'recent_days': 7, 'base_days': [8, 35]},
    'settings': {'z': 2.0, 'q': 0.05},       # optional: only what you change
}
run_segment_monitor(CONFIG, dry_run=True)    # print the windows, plan and SQL, run nothing
r = run_segment_monitor(CONFIG)              # r['alarms'] DataFrame, r['scored'] every test, the HTML report
```

**Only increases are flagged.** Every segment value × metric × unit × timeframe is one test.

**Joining back to your data: `r['alarm_keys']`** (pandas) has one row per alarm (`A0001`, …) and per shown combination (`C0001`, …):
- one column per segment / combination column, with the value, empty when not part of that alarm;
- `date_from` / `date_to`: the scored period, or the recent window;
- the numbers: value, base, z, q, or, impact, impact_excess;
- label, driven_by, entities;
- four SQL columns built from your CONFIG:

| Column | Example | Use |
|---|---|---|
| `join_sql` | `t.channel = a.channel and t.region = a.region and to_date(t.txn_date) between a.date_from and a.date_to` | join this table (`a`) to your data (`t`) |
| `where_sql` | `channel = 'web' and region = 'central' and to_date(txn_date) between '2026-10-19' and '2026-10-25'` | the rows behind the alarm; a `(null)` value becomes `col is null` |
| `flag_sql` | `f_susp = 1` (rate: where + base + flag; count: its where; sum / mean: col is not null) | add it for only the flagged / counted rows |
| `few_sql` | `seller_id in ('S_BAD')` | when "Driven by few": the driver's rows (real ids even with `mask_entities`) |

```python
k = r['alarm_keys'].iloc[0]
spark.sql(f"select * from your_table where {k.where_sql} and {k.flag_sql}")
```

A multi-column segment's value is split back on " | ", so values containing " | " can't be split correctly. Combinations keep their own pairs.

| Metric `type` | Keys | Calendar (z) | Rolling | Peers |
|---|---|---|---|---|
| `count` | `where` (optional SQL filter), `units` | volume and **share of its column** | Fisher on the share of its column, recent vs base | – |
| `rate` | `flag` (0/1 column or SQL condition), `base` (optional: the denominator; none = all rows), `where`, `units`, `min_mature` | flag / base per period | Fisher: flagged / not flagged, recent vs base | Fisher vs the rest of its column (rows only) |
| `sum`, `mean` | `col`, `where` | total / average per period | one-sided rank test on daily totals / averages | – |

- **`units`**: `'rows'` and/or a column name, which counts **distinct** values instead (e.g. `client_id`: a client counts once per period or window).
- **`min_mature`** (rate): a period or window is used only when at least this share of rows is in the base (e.g. observable for fpd30). Calendar keeps the matured periods; a rolling window that isn't mature is skipped with a printed note.
- **Timeframes:** `calendar` scores the last `recent` complete periods (default 3) against up to `history` before them (daily 60, weekly 26, monthly 12). `rolling` days count back from `as_of` (day 1 = `as_of`): `recent_days: 7, base_days: [8, 35]` = the last 7 days against the 28 days before. `peers` uses the same recent window, against the rest of the segment column.
- **`as_of`:** only data up to that day is read. The period containing it counts only if `as_of` is its last day.
- **Alarm:** calendar z > `z` (2) with at least `min_base` (6) usable baseline periods; Fisher q ≤ `q` (0.05, Benjamini–Hochberg per metric × unit × timeframe) **and** odds ratio ≥ `or_min` (1.5) **and** at least `min_flag` (3) flagged; rank test q ≤ `q`. Every test needs the volume gate: `n ≥ min_n` (4) or amount > `min_amt` (off by default). It also needs **at least `min_hits` (5) hits** in the scored period or window: flagged rows for a rate, rows for a count, rows with an amount for sum / mean. This applies to calendar z-scores too, so "2 vs 0" never fires. Tests that would fire with fewer hits are listed, greyed, under **"Too few hits"** in the report, not as alarms.

**Concentration: Broad or Driven by few.** For each alarm and each entity column:
1. Each entity's **excess** = its recent count (flagged, rows or amount) minus what was expected from its own base (scaled to the recent exposure). For peers, expected = the peer rate × its recent base. The segment's **rise** = the sum of all excesses (actual − expected). Entities that went down offset it, so one entity can hold **more than the whole rise**: without it, the segment would be below normal. The report says so rather than showing e.g. 134%.
2. The smallest group of top entities (≤ `conc_max`, 4), each with at least `conc_min_events` (2) recent events, holding ≥ `conc_share` (50%) of the rise is **removed in Spark**, and the same test is run again. This is exact, distinct clients included. The minimum of 2 events stops "a few clients with one flag each" from counting as concentration in small segments.
3. If it no longer fires, the alarm is **Driven by few** (the entity column needing the fewest entities is named). Otherwise **Broad**: either no small group holds half of the excess, or it still fires without them. The report shows both cases, e.g. a seller holding 75% of the excess while the segment still fires without it.

**Impact (`impact`):** a money column and an optional condition, e.g. the approved amount. Every alarm then shows its **impact** (the segment's money in the scored period or recent window) and its **money above normal**:
- for a rate: the money on flagged rows, minus what the base share of flagged money predicts;
- for a count, sum or mean: the money on its rows, minus the base level.

The report gets a live **"Min impact ___ M"** box. It hides alarms and combinations below that amount, is remembered in the browser, and `min_impact` sets its starting value. The alarm list can also be sorted by money above normal.

**Several fraud metrics, compared:** list as many metrics as you need. Each alarm's panel has a table of **every metric for that segment and timeframe** (value, normal, ×, z or q, money above normal, ↑ alarm). The **By segment** view groups the alarms, so a segment rising on several metrics at once is one row with a chip per metric, most metrics first.

**Top combinations (`combos`):** every combination of up to `max_depth` of the listed columns, e.g. age_band = 50+ · province = Tây Ninh · model = iphone17_orange, is tested.
- Each combination is tested on every rate and count metric, recent window vs base, with Fisher and q per metric.
- The ones that fire are ranked by **money above normal**, one card per combination listing every metric it rises on.
- A broader combination is hidden when a more specific one holds ≥ `combo_explained` (80%) of its money above normal; the specific one's panel lists the broader ones it covers.
- Combinations need ≥ `combo_min_rows` (20) recent rows. `top` (50) caps the tab.
- Each combination gets the same entity check (Broad / Driven by few, re-tested exactly without them) and the every-metric table.
- Derived groups such as an age band are made in the data SQL (`case when age >= 50 then '50+' … end as age_band`).

**The report** (offline, plain): what was tested, counts of broad and driven-by-few alarms, filters (timeframe, metric, label, search) and the alarms, strongest first. Click one for:
- the evidence: value vs baseline, z, or the 2×2 table with p, q and odds ratio;
- the verdict;
- the history chart, drawn the storytelling-with-data way:
  - a **takeaway title**, e.g. "susp in web | central jumped to 4.47% in wk 2026-10-19, 2.1× normal (2.10%). Without seller S_BAD it's 1.16%, back to normal.";
  - no grid and no y-axis, with the normal range as a soft grey band up to the alarm level;
  - the history in grey and the scored periods in orange;
  - numbers only at the alarm point (with z), the scored periods and the history's highest and lowest;
  - a blue **"Without top …"** line only where it differs, labelled at its end;
  - month names on the x-axis, opening on the newest periods;
- **tap a week (then a second week for a range)** to see what drove any period in the history: the value vs the other periods, who holds the rise (among the top entities of each period, against their own other periods) and the sub-segments. This is descriptive only: for a test and a verdict on an old period, run again with `as_of` just after it;
- per entity column, who holds the excess;
- the drill-down by the other segment columns.

**Settings** (`DEFAULTS`): `history`, `recent`, `z`, `q`, `or_min`, `min_n`, `min_amt`, `min_flag`, `min_base`, `conc_share`, `conc_max`, `conc_min_events` (2), `conc_list` (entities listed, and kept per period for picking, 10), `drill`, `drill_top` (6), `max_alarms` (300, strongest analysed for concentration and drill-down), `mask_entities` (hash the ids in the report), `min_impact`, `combo_min_rows`, `combo_explained`, `tz`.

**Spark work:** the data is read once and cached (`data read and cached: N rows`), then reused by every pass, and released at the end. Then: one pass per timeframe for every segment and metric together (segments unpivoted), one daily pass for rank tests, then for the alarmed values only: one pass per entity column × timeframe, one "without" pass per timeframe, and one drill-down pass per timeframe. A failure in the first passes stops the run with one `FAILED at step i/n` line; with `stop_on_error=False`, a failed concentration or drill-down step is skipped and listed in the report.

It stands alone like the others (standard Python, pandas, numpy, PySpark, `sachGiaoKhoa`), and still works when pasted into a notebook after `from pyspark.sql.functions import *`.

## monitor.py: one function for both

```python
from monitor import run_monitor
CONFIG = {
    'kind':     'ratio',                    # 'ratio' (default ratio by segment) or 'count' (category counts and shares)
    'title':    'Risk Ratio Monitor',       # optional
    'out_path': '/dbfs/FileStore/risk_ratio_monitor.html',   # optional
    'sources':  [ ... ],                    # the same source dicts as below, for that kind
    'settings': {'z_th': 2.5},              # optional: only what you change
}
run_monitor(CONFIG, dry_run=True)           # print the plan / SQL, run nothing
r = run_monitor(CONFIG)                     # run
```

- **`kind: 'count'`** works exactly like `change_monitor.py`, and **`kind: 'ratio'`** exactly like `risk_ratio_monitor.py`. The reports are byte-for-byte the same; the tests check it.
- **Settings** are the options listed below for that kind (`DEFAULTS['count']`, `DEFAULTS['ratio']`). A setting from the other kind, or an unknown config key, stops with a clear message before anything runs.
- **Runtime arguments** stay outside `CONFIG`: `spark`, `sql_var`, `replace_sql_var`, `date_fm`, `dry_run`, `stop_on_error`, `now`, `log`. They default to `sachGiaoKhoa` as before.
- `monitor.py` stands alone like the others: copy only it next to `sachGiaoKhoa.py`. `change_monitor.py` and `risk_ratio_monitor.py` stay until `monitor.py` has run on the server; then they can be removed.
- `send_report_email.py` works with the result of `run_monitor` too.

## How a value gets flagged (both monitors)

- Each value is scored on the **last 5 complete periods** (`n_recent`). The current day, week or month is never scored, because it isn't finished.
- **Baseline:** all periods before those 5. `z = (value − baseline mean) / baseline std`.
- **Spike:** `z > 2` (`z_th`) on either measure. **Drop:** `z < −2`.
- **Sorted** by spikes first, then the most recent period, then a score of z × a recency weight (lag 1 = 1.0 … lag 5 = 0.3).

## change_monitor.py

```python
from change_monitor import run_change_monitor, EXAMPLE_SOURCES
out = '/dbfs/FileStore/change_monitor.html'

run_change_monitor(EXAMPLE_SOURCES, out, dry_run=True)    # print every query, run nothing
r = run_change_monitor(EXAMPLE_SOURCES, out)              # run
r = run_change_monitor(EXAMPLE_SOURCES, out, grans=['weekly', 'monthly'], z_th=2.5)
```

**A source** is one SQL template with its own table, joins, filters and columns. Every source appears as a chip in the report.

| Key | Meaning |
|---|---|
| `name`, `label` | A short id (no `\|`) and the name shown in the report. |
| `sql` | Must output `date_name, column_name, date_value, column_value, cnt_all`, `group by 1,2,3,4`, and use the placeholders `var_date_name`, `column_name_var`, `date_var`, `column_var`, `timeframe_var`. |
| `ts_col` or `ts_expr` | The UTC timestamp column (converted to `Asia/Ho_Chi_Minh`), or a full expression. |
| `cols` | Category columns. An alias such as `a.channel` is shown as `channel`. |
| `lookback` | Optional, months per granularity, e.g. `{'daily': 12}`. |

Measures: **count** and **share of the column total**. A spike needs `cnt ≥ min_cnt`. A value that only appeared inside the last 5 periods is flagged **NEW**.

## risk_ratio_monitor.py

```python
from risk_ratio_monitor import run_risk_ratio_monitor
SOURCES = [{
    'name': 'pd30', 'label': 'PD30',
    'data': "select * from af_mon.your_loan_table where month_partition >= 'var_month'",  # or a Spark DataFrame
    'date_col': 'disbursement_date', 'def_col': 'f_pd30', 'obs_col': 'f_pd30_obs',
    'client_col': 'client_id', 'amt_col': 'loan_amount', 'seg_cols': ['a', 'b', 'c'],
}]
run_risk_ratio_monitor(SOURCES, out, sql_var=sql_var, dry_run=True)   # print the plan and the SQL
r = run_risk_ratio_monitor(SOURCES, out, sql_var=sql_var)
```

- `ratio = sum(def) / sum(obs)` and `ratio_client = distinct clients with def=1 / distinct clients with obs=1`. Defaults are counted on observed loans only.
- **Matured periods only.** A period is scored when at least 80% of its loans are observable (`min_mature`). Newer periods are left out, because they would look like false drops.
- **Thin periods.** A period counts only when `obs ≥ 4` or `observed amount > 5M` (`min_obs`, `min_amt`). Thin periods show as gaps and are never flagged. Values that never pass are skipped.
- **Spark work:** one pass per granularity for all segment columns together (they are unpivoted), one for the column pairs, one for the top clients, a small one for the clients to exclude (only when a value is concentrated), and one GROUPING SETS cube for Explore.

**Min observed amount (mil)**, at the top of the report, hides rows whose period has less observed amount than you type. It applies to Top changes and All changes, including the spike counts and the source chips. It filters live, with no re-run, and is remembered in your browser. **clear** shows everything again. The drill-down and Explore are not filtered.

**In the report**, click a value to see:

- its weekly and monthly charts, with the baseline and ±2σ lines;
- **the same sample split by every other segment column**: one line per sub-segment, and a table ranking which one drives the change. Small sub-segments are hidden.
- **the top clients**: share of defaults and of observations, the ratio without the top 5, and a warning when the top 5 hold at least 40% of defaults (`conc_th`).
- **Excluding concentrated clients**: when 4 or fewer clients (`excl_max`) hold at least 90% (`excl_share`) of the defaults **or** of the observed loans in the last 5 periods, the panel gets an **All clients / Excluding N concentrated clients** switch. Excluding redraws the charts without those clients over the whole history: ratio, client ratio, baseline, ±2σ, z and the date cards. Each chart says *"Excluding cuid a, b, c (x% of defaults · y% of observed loans)"*. Both ratios are exact, because the removed clients are known. The drill-down, Explore and the flags in Top / All changes still use all clients. `excl_max=0` turns it off.

**The Explore tab** lets you pick any sample, one value or All per column. It shows fpd30 by loans and by clients as lines, and observed amount as grey bars in a panel below on the same time axis. It also has tiles, a data table and a CSV download. Distinct clients are exact for every filter, because the cube is computed with GROUPING SETS and not added up from smaller groups. So it's **one value or All per column**, not several values at once.

**Split by** (Explore) draws one line per value of any Explore column, inside the current filters: the **top 5 by loans** in the shown periods, plus **Others** for the rest, with the whole sample as a dashed line. A **Loan ratio / Client ratio** switch picks the metric. The split column's own filter is set to All while the split is on. Others is the sample minus the top 5, so it also holds `(other)` and dropped small values. It is exact by loans, but distinct clients can't be subtracted, so **Others is not shown by clients**. The data table and CSV get one row per period per line. It runs in the browser, so the file doesn't grow.

**Keeping the file small:** each column keeps its top `explore_max_val` (10) values, and the rest go into `(other)`. Combinations with fewer than `explore_min_loans` (200) loans are dropped in Spark. If the cube is still over `explore_max_rows` (400,000) rows, the minimum doubles until it fits. To keep more detail, filter on fewer columns: `explore_cols=['a', 'b']`.

## Options (both monitors)

| Option | Default | Meaning |
|---|---|---|
| `dry_run` | `False` | Print the queries or plan and run nothing. |
| `stop_on_error` | `True` | Stop at the first failed step and print where. `False` skips it and lists it at the top of the report (in the risk monitor, a failed main aggregation always stops). |
| `spark`, `replace_sql_var`, `date_fm` | from `sachGiaoKhoa` | Pass fakes or a local Spark for testing. |
| `now` | now, in `tz` | "Today" for the incomplete-period cut. |
| `grans`, `n_recent`, `z_th`, `min_base`, `lookback`, `title`, … | see `DEFAULTS` in each file | Any other key of `DEFAULTS`. An unknown key is an error. |

Risk monitor only: `min_obs`, `min_amt`, `min_mature`, `drill`, `drill_top_k`, `drill_min_elig`, `drill_min_recent`, `top_clients`, `conc_th`, `excl_share`, `excl_max`, `mask_client` (shows client ids as a short hash), `explore`, `explore_cols`, `explore_max_val`, `explore_min_loans`, `explore_max_rows`.

Both return a dict: `ok`, `out_path`, `res` (the scored table) and `failed`, plus `failed_step` and `error` when the run stopped.

## Example output

```
change_monitor: 1 source(s), 6 queries, granularities daily, weekly, monthly

[1/3] pull counts
    1/6 bnpl_txn/daily/transaction_source: 752 rows (0.0s)
    ...
[2/3] score
  155 rows scored: 47 spikes, 10 drops

[3/3] write report
  written: /dbfs/FileStore/change_monitor.html (0.2 MB)
```

When a query fails, it stops and prints one line with the query, where it was and the first line of the error, then what did not run:

```
FAILED at query 2/6: bnpl_txn / daily / transaction_status: [UNRESOLVED_COLUMN] A column `transaction_status` cannot be resolved.; line 4 pos 22
  not run: bnpl_txn/weekly/transaction_source, bnpl_txn/weekly/transaction_status, ...
```

## send_report_email.py

```python
from send_report_email import send_report
send_report(r, to=['team@company.com'], cc=['lead@company.com'], smtp_host='smtp.company.com',
            smtp_user='reports@company.com', dry_run=True)    # build it, save a body preview, send nothing
send_report(r, to=['team@company.com'], smtp_host='smtp.company.com', smtp_user='reports@company.com',
            smtp_password=dbutils.secrets.get('scope', 'smtp'))    # or set the SMTP_PASS environment variable
```

- **The body** is a plain table of the top 15 spikes. It has no scripts, so it shows properly in Outlook and Gmail.
- **The report** is attached zipped (`attach_as='zip'`, the default), because mail gateways often remove `.html` attachments. It is read as bytes, so nothing gets garbled. Recipients download it, unzip it and open the file in Chrome or Edge. The email preview can't run the charts.
- **Port 587** uses STARTTLS and **port 465** uses SSL. A failure prints the step (connect, starttls, login or send) and the server. Refused recipients are listed.
- Passwords never go in code.

## Tests

```bash
python python/monitoring/tests/test_segment_monitor.py      # 72 checks; needs pyspark + java (planted cases on a local Spark)
python python/monitoring/tests/test_monitor.py              # 9 checks + both suites below again, through run_monitor
python python/monitoring/tests/test_change_monitor.py       # 35 checks, fake Spark
python python/monitoring/tests/test_risk_ratio_monitor.py   # 61 checks; Part B needs pyspark + java
python python/monitoring/tests/test_send_report_email.py    # 20 checks, fake SMTP
```

They also pass on Python 3.9, pandas 1.5 and PySpark 3.5.

- **segment_monitor.py:** fake transactions with planted cases, as of 31 Oct 2026:
  - a broad rise (south);
  - one seller (S_BAD) behind web | central;
  - one client (C_777) behind product c's weekly share;
  - a drop that must not fire;
  - a 1-row segment that must not fire;
  - an amount spike (rank test);
  - an August spike that fires only as of 26 Aug;
  - fpd30 not yet observable.

  Also: the 2×2 tables, z and "without" z equal plain pandas; Fisher, the rank test and BH equal scipy; config errors; a bad SQL stop; skipped steps; the file pasted after the star import; the report in Chrome at 1280 and 360px.
- **monitor.py:** config checks; the same report as `change_monitor.py` and `risk_ratio_monitor.py`, byte for byte; then both older suites run again with their module swapped for `monitor.py`, every run going through `run_monitor(CONFIG)`.

- **change_monitor** is tested with a fake Spark: planted spikes, drops and NEW values, the incomplete-period cut, a stop at the first failed query, `stop_on_error=False`, bad input and settings.
- **risk_ratio_monitor:**
  - **Part A** runs the scoring, drill-down, top clients and Explore on aggregates rebuilt in plain pandas.
  - **Part B** runs the full pipeline on a local Spark and checks it gives **identical** counts, distinct clients, flags, drill-downs, top clients and Explore cells.
  - It also checks a stop in the data SQL, a skipped step, and the Explore size cap.
- **send_report_email** is tested with a fake SMTP: the zip round-trip, the html attachment, SSL vs STARTTLS, the password from the environment, a dry run, login and STARTTLS failures, and refused recipients.
- With Playwright installed, the reports are also opened in Chromium at 1280px and 360px. There must be no JS errors and no sideways scrolling, the click-through and Explore links and the amount filter must work, and on a phone the charts must open on the newest periods.
