# Monitoring: handover

How we work on the monitors, why they exist (in the user's words), where things are in the code, and what changed. Read this first, then `README.md`, then only the code the request touches. If this file and the code disagree, the code wins: fix this file.

Covers `monitor.py`, the older `change_monitor.py` / `risk_ratio_monitor.py`, `send_report_email.py`, and the page `html/monitor-config-builder/`.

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
