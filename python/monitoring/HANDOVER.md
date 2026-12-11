# Monitoring: handover

How we work on the monitors, why they exist (in the user's words), where things are in the code, and what changed. Read this first, then `README.md`, then only the code the request touches. If this file and the code disagree, the code wins: fix this file.

Covers `segment_monitor.py`, `monitor.py`, the older `change_monitor.py` / `risk_ratio_monitor.py`, `send_report_email.py`, and the page `html/monitor-config-builder/`.

## How we work

1. **Restate first.** Quote the user's request word for word, say what you understand and what already exists, ask what is unclear (numbered options, recommendation first), then **wait for OK** (skill `restate-intent-first`).
2. **Plan, then wait for OK** before changing code.
3. **Build, then:** run the tests, update the README(s), add a change-log entry below (the user's words, your questions and their answers, then what was built), commit and push to `main`.

The user's rules, in their words:

> - Keep risk_ratio_monitor.py self-contained: only standard Python, pandas, numpy, PySpark and sachGiaoKhoa. No new libraries or helper modules.
> - It must run on the server as-is: Python 3.9, PySpark 3.x.
> - Only change what I ask for. Don't add extra features or files.
> - Tell me your plan first and wait for my OK before changing code.
> - When done: run the tests, update the tool README if needed, then commit and push to main.

These apply to `monitor.py` the same way. An earlier shared module (`sql_errors`) broke the user's workspace, which is why each file stands alone.

**Privacy:** real table and column names are typed into the builder page on the user's device. Never put them in the repo, tests or chat.

## Why it exists, in the user's words

> Okay, so I was in anti-fraud and I have portfolio to watch over, and I want to have a tool where I can inject my data later for data privacy purpose, and also a quick way to spot out abnormal increase or decrease, and also even if there any sudden increase, I can know what drive that increase, and is this alarm enough for me to dive in deeper.

Judge every change against this:
1. take the user's own data later (their SQL, their server), so it stays private;
2. a quick way to spot an abnormal increase or decrease;
3. for a sudden increase, show what drives it;
4. help decide whether the alarm is enough to dive in deeper.

## Code map: `segment_monitor.py`

| Part | What's there |
|---|---|
| `DEFAULTS`, `CONFIG_KEYS`, `EXAMPLE_CONFIG`, `check_config` | Settings and the CONFIG checks (every problem before any work). |
| Dates | `complete_periods` (the `as_of` rule), `period_start`, `_windows` (rolling / peers, day 1 = `as_of`). |
| Statistics | `fisher_greater`, `odds_ratio`, `bh_qvalues`, `mannwhitney_greater`, `z_of_p`: copied from `html/fisher/src/engine.py`, tested against scipy. |
| Spark | `_wide` (one row per input row: day, components per metric `_f/_b/_w/_x/_a`, segment values `_s{k}`, entities `_e_*`), `_long` (unpivot segments), `spark_main`, `spark_daily`, `spark_entities`, `spark_without` (left-anti join on the excluded entity values), `spark_drill`. |
| Scoring | `calendar_periods` (maturity), `score_calendar` (z, value and share), `score_window` (Fisher), `score_rank`, `_finish_window` (q, fires, strength), `_column_totals`, `window_table` and `_z_at` (the re-tests without entities). |
| Concentration | `entity_excess`, `pick_few`; labels are set in `run_segment_monitor`. |
| Report | `_HTML` (plain, offline), `render_html`; data at `__DATA__`. |

## Code map: `monitor.py`

| Part | What's there |
|---|---|
| `DEFAULTS['count']`, `DEFAULTS['ratio']`, `_settings(kind, …)` | Settings per kind. The builder page reads `DEFAULTS` at build time. |
| Shared helpers | `_now`, `current_period_start`, `lookback_start`, `fmt_period`, `_nz`, `_ts`, and `_rank` (direction, recency-weighted score, sort order, key) used by both kinds. |
| kind `count` | `COUNT_EXAMPLE_SOURCES`, `PLACEHOLDERS`, `_count_check_sources`, `_deps`, `build_queries`, `count_score_block`, `count_score`, `count_render_html`, `_run_count`, template `_COUNT_HTML`. |
| kind `ratio` | `RATIO_EXAMPLE_SOURCES`, `_ratio_check_sources`, the Spark steps (`spark_segments`, `spark_pairs`, `spark_clients`, `spark_excl`, `spark_top_values`, `spark_cube`), `ratio_score_block`, `ratio_score`, `build_drill`, `pack_clients`, `find_excl` / `excl_targets` / `score_excl`, `pack_explore`, `ratio_render_html`, `_run_ratio`, template `_RATIO_HTML`. |
| Entry point | `run_monitor(config, …)`: checks `kind`, the config keys and the settings for that kind, then calls `_run_count` or `_run_ratio`. |

`change_monitor.py` and `risk_ratio_monitor.py` are kept, unchanged, until `monitor.py` has run on the server. **Until they are removed, a change to one engine must be made in both places** (the byte-for-byte tests in `tests/test_monitor.py` will fail otherwise). When they are removed, move their two test files to import `monitor` directly (today `test_monitor.py` runs them through a shim).

The handover doc for the ratio monitor's details (settings, Spark steps, what the report shows) is the Tiger Tools project doc `claude/risk-ratio-monitor.md`.

## Change log

### 11 Dec 2026: speed (cache) and a minimum number of hits

**The user's words:** "Hi, it ran too long for 5M data. And can we also have condition when cnt too small? When I filter the amount, I see the hit is 2 compare with 0."

**Questions and answers:** proposed caching the data once (and asked for the step times and config size to target the slowest step), one minimum number of hits for every test (5), and listing the cases with too few hits greyed in the report. Answer: "Ok". The step times weren't sent yet.

**What was built:**
- `_wide(...).cache()` plus a count to materialise it ("data read and cached"); `unpersist()` at the end and on a stop.
- `min_hits` (5) on every test (calendar, Fisher, rank, combinations, and the re-tests without entities); `hits` column; `few_hits` lists in the report under alarms and combinations.
- `min_hits` in the Config Builder.
- 72 + 32 checks.

**Not measured on 5M rows here.** If it's still slow, the printed step times show which pass dominates. Likely next levers: lower `max_alarms`, fewer combination columns or a lower `max_depth`, no distinct `units`, or a shorter `history`.

### 10 Dec 2026: alarm_keys, to join back to the data

**The user's words:** "And I want to output a df having the detail of this. Like I may want to join back to my original data for another dashboard". Then: "Well, I want to have a column that have the explicit code on joining. For example, the result table will return me the region. The column will have the join like region equal to region, because I will declare we have the columns declared in the config, right? And the next column will be basically the where condition, where column equal to and the date between day from and day to, if you get what I mean." "Does that make sense?"

**Questions and answers:** asked whether to use aliases `t` (your data) and `a` (the alarm table), whether to add separate `flag_sql` and `few_sql` columns, and whether to return it as `r['alarm_keys']`, a pandas DataFrame: "Yep, okay. Pandas data frame is fine."

**What was built:**
- `alarm_keys()` gives `r['alarm_keys']`: one row per alarm and per shown combination, with one column per segment / combination column, `date_from` / `date_to`, the numbers, and `join_sql`, `where_sql`, `flag_sql`, `few_sql`.
- The real ids of the "few" groups are kept apart from the (possibly hashed) report.
- Tests run each SQL on Spark: `where_sql` gives the alarm's exact rows and flags, `join_sql` the same rows, `few_sql` the driver's rows. 70 checks.

### 10 Dec 2026: the panel chart, storytelling with data

**The user's words:** "Okay. This is related to how the chart show. Can you apply story telling with data principles to the chart?"

**Questions and answers:**
1. Which charts: the segment_monitor panel chart (recommended), or also the older reports?
2. Show the normal range as a band up to the alarm level?
3. Use a takeaway sentence as the title?

Answer: "1 recommend ok. 2. Ok. 3ok. Remove the grid, remove the y axis label. Place the raw number in the chart." Then asked whether "raw number" means the value at every point, the counts (e.g. 9/180), or values at key points only: "3".

**What was built:** in `segment_monitor.py`'s report (`chart`, `takeaway`):
- a takeaway title;
- no grid and no y-axis;
- the normal band (mean ± 2σ, from 0);
- grey history and orange scored periods;
- values at the alarm (with z), the scored periods and the history's highest and lowest; a dip's label sits below its dot;
- the "without" line only where it differs, labelled in the right margin with collision spacing;
- the scale follows the data;
- month names on the x-axis;
- bigger text.

65 checks.

### 10 Dec 2026: fraud metrics compared, impact filter, top-impact combinations, Segment mode in the Config Builder

**The user's words:** "Okay. So think about my needs for improvement: for count, currently we are using only one metric, right? If i want to check if any fraud happened, count all appl doesn't bring much value but if i can have other metrics, a,b,c like hit bad rules, making multiple appls before or simply picking the hottest product for encashment as the moment. So i need to be able to compare all those. And need to have a filter of impact (for example currently total approve amount of that shop in that week greater than 100M). And a separate tab of top impact entity/ segment combination that we can focus (columna || columb .., for example age from 50+ living in Tay Ninh, buying iphone 17 orange)"

Then, about the Config Builder: "Oh, wait. Where is you put the current hmtl configure file? Mine doesn't look like what you describe?" (The page only covered `monitor.py`; `segment_monitor` configs were hand-written.)

**Questions and answers:**
1. Compare metrics with an every-metric table in each panel and a "By segment" view?
2. Impact as a config money column + condition, with a live "Min impact" box in the report?
3. Combinations tab: up to 3 listed columns, kept when significant, ranked by money above normal?
4. Add a Segment mode to the Config Builder (recommended), or later?

Answer: "Ok to all".

**What was built:**
- `segment_monitor.py`: `impact`, impact and money above normal on every test, `all_metrics` per alarm, the `combos` search, and `min_impact`, `combo_min_rows`, `combo_explained`.
  - The combinations search is one Spark GROUPING SETS pass over all subsets up to `max_depth` plus a grand total. It runs Fisher per metric with q per metric, and collapses broader combinations when a more specific one holds ≥ 80% of the money above normal. There is one card per combination.
  - Concentration for combinations uses one Spark pass per entity column for the shown ones; the re-test without the entities is exact by subtraction.
- Report: the "Min impact" box, a sort by money above normal, the By segment view, the every-metric table, and the Top combinations tab.
- Config Builder: a **Segment** mode (`src/segment.js`), with defaults read from `segment_monitor.py` at build time.
- Tests: 65 checks in `test_segment_monitor.py`, with a planted 50+ × Tay Ninh × iphone17_orange hotspot; 32 in `test_page.py`, including running the page's segment CONFIG on Spark.

**Findings while building:**
- The same hotspot rose on volume, hot_model and bad_rule, so a per-metric list repeated it; one card per combination fixed that.
- A 3-column search can't express a 4-attribute hotspot; it shows up as several 3-column pieces. Raise `max_depth` (up to 4) if needed.
- Sorting with tied scores is now stable, so two runs give the same order.

### 9 Dec 2026: segment_monitor report, checked on the phone

**The user's words:** "Okay, I'm checking the example, and first with this example, when I click between the tab or without top seller, it's show the same line, and why the share is greater than 100%." Then: "No, it's not. The scrolling problem is the same." and "I see the blue dot line is the one without the top seller."

**Questions and answers:** asked whether to (1) open the chart on the newest periods with the values before / without at the alarm week, (2) show the share of the gross rise (never above 100%) and (3) count an entity toward "few" only with at least 2 recent events. Answer: "Okay with the recommendation, but for example, with the previous example, the screenshot, if I'm seeing the week from the end of July until mid of August has a peak right there, and I want to see what are the main driven of that period. It is possible." Asked how to pick (tap a week, a second tap for a range), what to show (who holds the rise and the sub-segments for those weeks, descriptive, no verdict) and the size (top 10 entities per week): "Yeah, on a recommendation, please." While testing, the gross rise turned out wrong for clients (C_777 held 59% of product c's net rise but only 28% of the gross, because one-off clients all count as "rise"). Asked to go back to the net rise and explain > 100% in words: "Okay, go with 1."

**What was built:**
- The chart opens on the newest periods. The "without" line is drawn only over the scored periods, with a caption "wk …: x → y without …" and a note when the earlier history is unchanged.
- The share is of the **net** rise; above 100% reads "more than the whole rise: without them the segment would be below normal" (table: "> 100%").
- New `conc_min_events` (2).
- Picking a week or a range on the chart: per-period series totals, the top entities of each period (sparse) and the sub-segments per period are now in the report.
- 53 checks.

### 9 Dec 2026: segment_monitor.py, built from the needs

**The user's words:** "Well, think of this, both risk and count monitor using basically same datasource. Any option to have a tool that can use same principle for multiple slightly different purposes?" Then: "I mean, don't start with what we already have, the 2 py file. But start with the needs, and how we can have a py and a config to meet that. My needs is to spot abnormal increasing in segment, in some timeframe, and could be use metrics predefined, and base on statistical tools, like z score, fisher"

**Questions and answers:**
1. Timeframes: calendar periods (z-score), rolling day windows (Fisher), or both? Direction: increases only, or drops too? Scope: live only, or backtest too? Answer: "Both. Increase only. 3: can I pick the time, like maybe I want to see what happen 2 months ago. And, one more things, what if things happening concentrated in one or few entities?"
2. Concentration entities: "Well not just client but a chosen or all entities to check concentration". Asked whether "all" means every entity column declared in the config (recommended) or every column in the data; one as-of date per run or a date range; and whether to keep alarms driven by few entities, labelled with the without-them result (recommended), or hide them. Answer: "Picking one per run first. Recommened ok"
3. Plan: new self-contained `segment_monitor.py` / `run_segment_monitor`; "driven by few" = ≤ 4 entities holding ≥ 50% of the excess and the test no longer firing without them (recommended), or 90%? Answer: "Recommendations ok"

**What was built:** `python/monitoring/segment_monitor.py` and `tests/test_segment_monitor.py` (42 checks). Config Builder support is not done yet (planned after the engine works on real data).

**Findings while testing:**
- A segment can hold a seller with most of its excess and still be **Broad**: web contains south's broad rise, so it still fires without S_BAD. The report shows both facts.
- Count metrics alarm on **share** as well as volume, so a drop in one value (central halving) lifts the shares of the others. These alarms are real but are knock-on effects. Combinations also repeat the effect of a planted segment.


### 9 Dec 2026: one `run_monitor(CONFIG)` and the Monitor Config Builder

**The user's words:** "Given the similarity of the monitoring py files. I think i would be better if we just announce the python function once. and flexible with the configs. I want you to build a modern, interactive, single-file HTML Config Builder that allows me to visually configure monitoring requirements and generate a Python configuration that I can copy and paste into my existing Python script."

**Questions and answers:**
1. Merge both monitors into one self-contained file with `run_monitor(CONFIG)` and `kind: 'count' | 'ratio'` (recommended), or keep two files with the same config shape?
2. Should the page output just `CONFIG` plus the `run_monitor` line (recommended), or a whole `.py` like the fisher builder?
3. "Modern" vs the house style: follow the Ghibli theme with Import / Export (recommended), or a different look for this page?

Answer: "Recommended ok". To the plan (one CONFIG = one kind = one report; old files kept until it runs on the server): "Ok. And push".

**What was built:**
- `python/monitoring/monitor.py`: both engines in one file, shared helpers and `_rank` written once, `run_monitor(CONFIG)`. Reports are byte-for-byte the same as the old files.
- `html/monitor-config-builder/`: the page (`src/` + `build.py`), defaults taken from `monitor.py` at build time.
- Tests: `tests/test_monitor.py` (9 checks, plus the 35 + 61 older checks run again through `run_monitor`); `html/monitor-config-builder/tests/test_page.py` (26 checks, including running the page's `CONFIG` for both kinds).

### Earlier (risk ratio monitor), in the user's words

- **19 Nov 2026, Explore Split by:** "In explore task, having option to put any segment column to split the lines, showing top 5 & the rest to Others". Asked whether Others by clients should be an estimate marked "≈" (a) or hidden in Client ratio mode (b): "B".
- **19 Nov 2026, failure printout:** "Exclude failure_block then push". Asked whether to remove it from both monitors, and whether a one-line error is OK: "All.  Ok."
- **23 Nov 2026, exclude concentrated clients:** "If 90+% risk observation concentrate in less than 5 customers, have an option to see what the risk look like if excluding them, and note excluding cuid a,b,c,d.." Asked what "risk observation" means: "Observed loan and defauts. Like what you currently have with the top clients section." Asked whether to exclude them over the whole chart history: "agree".
- **23 Nov 2026, amount filter:** asked for a filter on total loan amount so weak alarms drop out; the existing **Min observed amount** box already does it: "Yeah, okay. It's already there for my requirement."
