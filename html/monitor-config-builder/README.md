# Monitor Config Builder

Open `monitor_config_builder.html` in Chrome, on a computer or a phone. Set up a monitor, then copy the `CONFIG` it writes into your script and call `run_monitor(CONFIG)` from [`python/monitoring/monitor.py`](../../python/monitoring/).

The page works offline and nothing is uploaded. Your settings (including your real column names) stay in this browser, with Export and Import settings (Merge or Replace).

## Using it

1. **Monitor:** pick **Ratio** (a default ratio such as fpd30 by segment), **Count** (category counts and shares), both for `monitor.py`, or **Segment** for [`segment_monitor.py`](../../python/monitoring/): abnormal increases on any metrics, timeframes and combinations. Optionally give the report a title and where to save it.

   **Segment** replaces the sources with:
   - **Data:** SQL, date, as of, amount and the **impact** money column and condition.
   - **Segments and entities:** `shop + region` makes a combination.
   - **Metrics:** each with a type (rate, count, sum, mean) and its flag or condition, e.g. `n_bad_rules > 0`.
   - **Timeframes:** calendar, rolling, peers.
   - **Top-impact combinations:** columns to combine, how many at once, and the windows.

   The output ends with `run_segment_monitor(CONFIG)`.
2. **Sources:** one card per source; each becomes a chip in the report.
   - **Ratio:** the loan-level data SQL, the period date, default and observable flags, client id, loan amount (blank = obs rule only) and the segment columns.
   - **Count:** a timestamp column or expression, the category columns, and the SQL template (**Insert template** fills one in). The page lists any missing placeholder.
3. **Settings:** grouped, each with what it does. Blank = the default, shown in grey. Changed ones are marked, and **default** puts one back. Only what you change goes into `CONFIG`.
4. **Your CONFIG:** updates as you type. Choose the last line (`r = run_monitor(CONFIG)`, a dry run, or none) and whether to add `from monitor import run_monitor`. **Copy** is refused while there are problems; they are listed above the code.

Example output:

```python
CONFIG = {
    'kind': 'ratio',
    'title': 'Fraud watch',
    'sources': [
        {
            'name': 'pd30',
            'label': 'PD30',
            'data': 'select * from your_schema.your_loan_table',
            'date_col': 'disbursement_date',
            'def_col': 'f_pd30',
            'obs_col': 'f_pd30_obs',
            'client_col': 'client_id',
            'amt_col': 'loan_amount',
            'seg_cols': ['channel', 'product', 'region'],
        },
    ],
    'settings': {
        'z_th': 2.5,
        'excl_share': 0.7,
    },
}

r = run_monitor(CONFIG)
```

**Checks before you copy (Segment):** empty data or date, an as-of date not in YYYY-MM-DD, a metric name used twice, a rate without a flag, a sum without its column, base days not after the recent days, a segment listed twice, combinations without columns, an impact condition without its column.

**Checks before you copy (Ratio / Count):** empty required fields, `|` in an id, an id used twice, two segment columns with the same name (`x.a`, `y.a`), missing placeholders in a count template, numbers that aren't numbers, no granularity ticked, and Explore columns that no source has.

Not on the page: `trunc` (Spark's period names, fixed) and a count source's per-source `lookback`. Add those to `CONFIG` by hand if you ever need them.

## Building

Edit `src/` (`shell.html`, `ui.css`, `ui.js`, `theme.js`), then run `python build.py`. Never hand-edit the built HTML.

The page's defaults are read from `DEFAULTS` in `python/monitoring/monitor.py` and `segment_monitor.py` when it is built, so after changing a default there, rebuild the page. The Segment mode lives in `src/segment.js`.

## Tests

```bash
python html/monitor-config-builder/build.py && python html/monitor-config-builder/tests/test_page.py   # 32 checks
```

Headless Chrome at 1280px and 360px: no errors and no sideways scrolling; the built file is current and its defaults are exactly `monitor.py`'s; only changed settings are written; quotes and multi-line SQL survive; the checks; Copy refused with problems; Export, Reset, Import (Replace, Merge, wrong file); settings survive a reload. The `CONFIG` the page writes is then **run through `run_monitor`**: count with the fake Spark from the monitoring tests, ratio on a local Spark when PySpark is installed.
