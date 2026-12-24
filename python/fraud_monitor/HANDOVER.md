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

### 2026-12-24: read as a product's fraud analyst (cause timing, clearer cards, export priority, product picker)

- **Asked:** "I want you to be an fraud analyst that in charge of one product. Tell me do you find it useful and why". The answer listed five weak points on the dummy report. Then: "Okay, so what you would like to change in the exact output, and the answer that you can answer based on that." A before / after of each card line was shown.
- **Questions / answers:** "Build all of it? (recommended yes: cause timing, CD card, export priority, product picker)" and "Can I remove 'Expected loss' and show 'above usual' instead? (recommended yes)" → "Recommend yes".
- **Found:**
  - RL was labelled "Likely underwriting change" for a step on 16 Nov, but its FPD0 is judged on applications up to 8 Nov and rose from 12 Oct. `classify` only checked that a change was recent, not that it came first.
  - Expected loss multiplied loans already flagged as at risk by the product's average FPD0 rate (from weeks before the attack), so it was far too low, and it set the ranking.
- **Built:**
  - Engine 1.1. `classify`: a step (or PSI shift) dated after the last judged week of every driver goes to `evidence.too_late`; cause "Unclear: the rise / drop started before any change we found"; `incident.timing`.
  - Engine: `_linked()` (linked applications, sent, suspicious or confirmed, main shop / employee); clusters are now counted in the weeks the incident was judged on, not always the report week; `exposure`, `exposure_base`, `exposure_extra` and the same per drill-down value; ranking by `exposure_extra`. Removed: `expected_loss`, `likelihood`, config `incidents.likelihood_metric` (ignored in older configs). New config `investigation.sent_column` (default INV_SENT).
  - Engine: `write_cases` adds `PRIORITY` (1, 2, 3, Done), orders by it, and gives counts in `case_rows.priority`; `evaluate_actions` adds `summary_by_segment`.
  - Page: card lines At risk, Timing, Where (shop › employee, district, region), Proof, Next; product picker (`productView` filters a copy of the results, `FULL` keeps the whole file); older results files still open.
  - Tests: timing, amounts, linked counts checked against the raw dummy file, priorities, split by product; new `html/fraud-monitor/tests/test_page.py`.
- **Not changed:** a change dated inside the judged weeks still counts as a possible cause (it can explain part of the move). No loss forecast: that needs a loss rate from past confirmed fraud cases.

### 2026-12-23: results file bounded by the config (500+ MB files)

- **Asked:** "the result json could take 500+ MB and unable to import to the html. I think we need to have a systematic view on this". Measured: metric results (one row per segment × metric) and weekly trends (one row per segment × metric × week) were 82% of the file and grow with shops / staff; the rest is capped by the config. Proposed: big levels keep red/amber/watch + 100 biggest, a details CSV for everything, trends as series, compact format, a size guard (20 MB), page reads the new format; green shop/staff segments only in the details file → "Agree".
- **Built:**
  - Engine write step: selection per level (`report.big_level_segments` 300, `report.keep_biggest` 100, `report.max_results_mb` 20; finding segments always kept; `keep_all_segments` still honoured but the guard applies), shrink loop when over budget, `left_out` with counts by status (incl. "too small or no data"), note in `config_summary.skipped`. Trends and the per-segment weekly series only for kept segments.
  - Format 2: `_pack_rows` (evaluation as columns + rows), `_pack_trends` (weeks once, one series per segment × metric), `_sig` rounding to 6 digits, no indent, prints the file size. `run()` still returns evaluation as rows; `results["trends"]` is now the series form.
  - `write_details()` + `run(details_path=…)`, CLI `--details` and `--cases`. run_example writes `example_details.csv` (ignored by git).
  - Page: `unpackResults()` turns format 2 back into rows (old files unchanged); refuses files over 300 MB with a clear message; "Not in this file…" line above the appendix search; section 13 "Results file size" settings.
  - Test: compact format, Product x Shop trimmed with big_level_segments 5 / keep_biggest 2, red S006 kept, details CSV has kept + left-out segments.
  - Stress check (not in the repo): 422k rows, 5,004 shops, 11,912 staff, shop trends on: old engine killed for memory; new engine 1.5 MB in ~80 s; with max_results_mb 0.5 it trimmed to 0.5 MB keeping all red/amber.

### 2026-12-22: same FPD mechanism for FPD30, FPD60 and future FPDs

- **Asked:** "Can we have the same mechanism for FPD 30, FPD 60, and as well as the other FPD in the future?" I explained it is already per metric and proposed an "Add an FPD rate" button plus switching the example → "Yeah. Ok. Please".
- **Built:**
  - Page, section 8: "Add an FPD rate" (outcome column, observation flag, observed-out-of metric, default `approved`) creates `<col>_n` (sum of the outcome where the flag is 1), `<col>_obs` and `<col>_rate` (alarm up, coverage_min 0.9, trend_weeks 4, reference_months 3); refuses if the ids exist. FPD0_OBS / FPD30_OBS / FPD60_OBS added to the standard column names.
  - Example config: FPD30 moved from maturity_days 45 to the 90%-observed rule; FPD60 cases / observed / rate added the same way (column FPD60_OBS).
  - Dummy data: `fpd60_obs` flag.
  - Test: observed weeks FPD30 2026-10-19, FPD60 2026-09-21.

### 2026-12-22: FPD0 on the latest well-observed week, rising / usual-level alarms, case export

- **Asked:** "in the portfolio tab… FPD0 with information of this month, December. And that's not possible… FPD0 is empty… take the nearest week that have almost fully FPD0 observation… within 1 month, if the line is still increasing without decreasing, it should raise a concern too." Then: "if it goes flat, but it's still higher than the average of several months ago, you should notice too… default value of 3 months, or maybe 6 months." Then: "for the critical incident or fraud… select to export… a CSV of all those rows and send them to investigator." → "Okay for all."
- **Questions / answers:** proposed 90% coverage (flag out of approved, whole table), rising = strictly up 4 weeks (amber), usual level = last 4 weeks pooled vs 3 months before them; 3 months default because 6 does not fit in ~6 months of data once the observation lag is counted. Export: incidents tick boxes + "Select all red", rows with a reason, cap 500, already-investigated kept with a column. All OK'd.
- **Cause of the December value:** the dummy data had FPD0 from day one; on real data the report week has almost no observations, so FPD0 was empty.
- **Built:**
  - Engine: `observed_weeks()` (coverage_min / coverage_of), `_windowed()` now also returns the weekly run and the usual-level comparison; `_judge()` applies the same rules (min_abs, %, binomial z, min cases, min volume); evaluate merges the worst status and writes `reasons`, `level`, `trend`, `drill_win`; investigate drills over `drill_win`. `is_windowed`, `_trend_cfg`. Lookback widened for them.
  - Engine: `write_cases()` + `run(cases_path=…)`, `export` config section, `_export_col` (dates as text, numbers stay numbers), `incident["case_rows"]`.
  - Engine: change-log steps judged on up to 8 weeks before vs all weeks since (`strategy.step_before_weeks`); with 26 weeks of dummy data the old 2-vs-2 windows logged a 2-week blip on one phone model.
  - Dummy data: 26 weeks from 15 Jun; FPD0 known after 35 days; planted CL Online FPD0 creep from 5 Oct then flat, RL FPD0 rising weekly from 12 Oct; the phone-model plant made clearer (approval cap 0.95 for that model).
  - Example config: lookback 26; fpd0_rate coverage 0.9 of approved, trend 4, reference 3 months; fpd30_rate trend 4, reference 3; export columns.
  - Page: metric fields (observed at least / out of / rising weeks / usual-level months); "Why" line on incident cards; reasons in the segment panel and watch list; short tags in the portfolio; Incidents tab case bar (open case file, select all red, clear, Export CSV with BOM for Excel), per-card tick box with row counts; case file kept in memory only; section 13 "Case export" settings; switch-off of undeclared export columns and an off coverage metric; example embeds dummy cases.
  - Tests: observed week 2026-11-02, RL rising and red, CL Online above usual level and not rising; case export rows (S017, no region/channel reasons, counts match).

### 2026-12-22: FPD30 alarms (matured week, pooled weeks)

- **Asked:** "how to also have the alarm of fpd? I think I may set the threshold incorrect… Assuming fpd30pct is 0.5% suggest me to have it for all the fpd%". I suggested thresholds (Ignore moves ≈ 0.25 × usual rate; amber 0.2, red 0.5) and offered judging a rate over the last 4 weeks pooled so shops can alert → "Yeah".
- **Found while building:** FPD30 could never alert. `apply_maturity` blanks the young weeks, and evaluation only looked at the report week, so `fpd30_rate` was always "no_data" (17 of 17 segments in the example).
- **Built:**
  - `_windowed()` in evaluate: a metric with `maturity_days` is judged on its latest matured week; with `pool_weeks` N > 1, on its last N matured weeks pooled (Σ numerator / Σ denominator), against the `baseline_weeks` before them pooled the same way. z uses the loans behind the window; volume and min_events use the window's loans and cases. `as_of` column ("YYYY-MM-DD to YYYY-MM-DD") on every evaluation row (empty for report-week metrics) and on incident moves.
  - Investigation: report-week drivers are drilled first; when only matured/pooled drivers are red, the drill runs over the same window (per-week averages), and `drill_weeks` is kept on the finding and incident.
  - Load: `lookback_weeks` is widened to maturity weeks + pool + baseline when needed.
  - Page: "Judge over last N weeks" field per alerting metric; "wks MM-DD to MM-DD" beside matured/pooled values (portfolio, segment panel, watch list, incident Moved and Where lines).
  - Tests: FPD30 at Product level is never "no_data"; with pool_weeks 4, shop S006 is red and the Central drill-down points to S006 over the same weeks.
- **Not changed:** the example config keeps `pool_weeks` unset (1), so the example report stays as before apart from FPD30 now being judged.

### 2026-12-22: score mix heatmap, block history on incident cards

- **Asked:** "Can i see the matrix of psi bin share over time for each segment?" then "go ahead with psi bin". Also: "previously i saw the report has the block information, like shop A has block type ... on ... but i didn't saw that here."
- **Questions / answers:** restated the heatmap (Underwriting tab, segment picker, Applicants/Approved, weeks × baseline deciles, weekly PSI) → "go ahead". Offered a History line on the short incident card → taken as yes ("And go ahead…").
- **Built:**
  - Engine: `psi_table(..., matrix=list)` now groups by week once and returns, per segment and population, weekly decile shares over the whole window, the baseline share, weekly PSI against the baseline, n, the decile edges and baseline dates. `results["psi_matrix"]` (capped at `strategy.psi_matrix_max_segments`, default 40, per level, same segments as the PSI table) and `results["psi_levels"]`. Uses `_round` (star-import rule; the test caught a bare `round`).
  - Page: "Score mix over time" under the Underwriting tables: segment picker grouped by level, Applicants/Approved, rows = weeks, columns = decile bands (hover shows the score range), cell = % share, red/blue by ratio to baseline (full at ×2 or ½), PSI column coloured by the moderate/major lines, baseline weeks marked, report week bold; opens on the highest-PSI segment; choice remembered. Fits 360px (n column hidden on phones).
  - Page: incident cards get a "History:" line with the blocks/sanctions of the shops and staff in the drill-down, or "no block or sanction on record".
  - Test: the matrix exists, shares add to 100%, CL approved PSI ≥ 0.1 in the report week, CD applicants stable, no "nan" segments.
- **Note:** the PSI baseline is the N weeks before the report week, so a change inside it (CL from 30 Nov) makes the older weeks look shifted too; the heatmap makes that visible.

### 2026-12-21: fix "Timestamp 2026-10-05 00:00:00" error

- **Reported:** "Timestamp 2026-10-05 00:00:00 error" (on the owner's run).
- **Cause (most likely):** writing `segment_series` built a week → position dict from `long["WEEK"].unique()` and looked it up with the week values of each row. On older numpy/pandas (Python 3.9 servers) `unique()` gives numpy dates, which are not equal dict keys to pandas Timestamps, so the lookup raises `KeyError: Timestamp('…')`. pandas 2.2 / 3 return Timestamps, so it never showed here (could not install pandas 1.x on this machine's Python 3.13 to reproduce exactly).
- **Fixed:** the weeks are keyed as "YYYY-MM-DD" text on both sides. Both tests pass.

### 2026-12-21: report tabs, short incident cards, lighter investigation

- **Asked:** "make [the investigation] as short as possible cuz I don't find it useful much" → both shorter in the report and faster to run ("1 for both"). "Can I have horizontal tabs rather than scrolling down?" → the Report tab.
- **Built:** report tab bar (one section at a time, remembered, all sections when printing; "smaller incidents are in the Appendix" links to that tab). Incident card down to six lines: cause, size, two moves, where, next step, "Details" for the rest. "Where" names the most specific drill column whose top value holds at least 30% of the increase, with the broadest one beside it; one-value columns (the only channel of a product) are skipped. Default `max_segments` 15 → 5 and `top_n` 5 → 3 (engine, page, example).
- **Found while testing:** with 5 slots, cash loans (red) dropped out of the incidents: segments were ordered by % move, so small shops with big swings took every slot. Now broad levels go first, then the biggest moves.
- **Checked:** example card reads "Where: mostly EMPLOYEE_ID E0170 (44% of the increase), in REGION North (80%)" (E0170 is the planted ring's employee at S017); tabs work at 360px with no sideways scroll; both tests pass. On 2.1M rows investigation went from about 30 s to 20 s (whole run 78 s to 71 s): the segments it now always covers are whole products, which are larger.

### 2026-12-21: trend charts start at 0

- **Asked:** "Y axis starts at 0."
- **Built:** `drawTrend` (in-place segment panels and the trend explorer) runs the y axis from 0 (lower only if a value is negative), with 10% headroom above the highest point.

### 2026-12-21: underwriting check on several levels (e.g. per phone model)

- **Asked:** a second product column (phone model) — answered: add it in Columns and a "Product × Model" segment level, no code change. Then: "How to see underwriting change on that new column too?" → make the underwriting check take several levels → "Yeah."
- **Built:** `strategy.dimensions` (list; the old single `strategy.dimension` still works and is migrated by the page). PSI and the change log run on each level and carry a `dimension` field; the report shows a "Segment level" column. Segments under the minimum volume are skipped, and PSI skips rows with no value for the level (no "nan" model on cash loans).
- **Found while testing:** at model level the change log logged chance jumps (down payment share ±20–30% on Galaxy, Laptop, TV...), one of which made a "possible underwriting change" incident. A wobble rule (median weekly move) could not separate the planted step from noise with 13 weeks (z 2.0: 2 false; z 2.5: missed the real one). Now a rate's step is weighed by the applications behind each side (binomial z of the pooled windows, `strategy.step_z` default 3); other metrics keep the wobble rule.
- **Checked:** dummy data gained `goods_model` with "iPhone 18 Pro Max Burgundy" approved more easily from 23 Nov. The change log now holds exactly the planted steps: CL approval 30 Nov, RL limit 16 Nov, Burgundy approval 23 Nov; no model-level noise. Added to `test_dummy_run.py`. Both tests pass; page checks pass at 360px.

### 2026-12-21: fold the green, open a segment in place

- **Asked:** "Can we collapse the green? And make the segment clickable? Like showing appendix when we saw that segment, not scrolling down for the trend?" Restated: greens fold into one line (and watch-only rows on the watch list); clicking a segment anywhere opens a panel in place with its trend, its metrics vs baseline and its history; the engine keeps weekly series for red/amber segments at any level so shops have a trend. → "Ok".
- **Built:** engine writes `segment_series` (`weeks` once, then per "dimension\u0001segment" the alerting metrics plus volume and exposure, in week order, 6 significant digits). Page: `drawTrend` taken out of the trend explorer and reused; charts scale to their box; `segLink` opens `segPanel` under its table row or inside its incident card; `foldRow` folds green products, watch-only rows and the panel's count/amount metrics. Appendix search ignores panel and fold rows.
- **Checked:** on the dummy example: portfolio shows CD and CL with "1 green: RL ▸"; CD's panel shows its trend and 8 alerting metrics; S017 from the flagged list shows its FPD0 trend; watch list shows 6 amber rows and a fold; no sideways scroll at 360px with three panels open; both engine tests pass.

### 2026-12-21: search in the report appendix

- **Asked:** "A search by typing in appendix too." Restated: a search box in the appendix that filters as you type across flagged segments, other incidents, metric definitions, skipped parts, and the trend explorer's pickers. → "Yes please".
- **Built:** search box at the top of the appendix (hidden when printing). Every typed word must appear in a row; each section shows "(n of total)", opens when it has matches and hides when it has none; "No match." when nothing fits. The trend explorer's segment and metric pickers narrow to matches and switch to the first match. Page only; the engine is unchanged.
- **Checked:** on the dummy-data example: `S017` → 1 row, `fpd0` → 8 rows in two sections, `shop red` → 3, `zzz` → no match, clearing restores everything; no sideways scroll at 360px. The trend explorer only holds the report's trend levels (Product by default), so a shop like S017 shows in the flagged list but has no trend line.

### 2026-12-21: how long a run will take

- **Asked:** "When it runs, I want you try to run something to estimate how long it takes for all, got me?" Agreed plan: a trial before the real work prints an estimate, each step prints how long is left, and an estimate-only option. → "Yup".
- **Built:** `estimate()` (also `run(..., estimate_only=True)`, `--estimate-only`): a warm-up on 3,000 rows, then the whole pipeline on two samples (about 1.25% and 5%, 10k to 400k rows, at most 3 investigated segments). Each Spark step = fixed cost + rows x cost per row, from the difference between the two trials; status and writing keep the larger trial's time (they grow with segments, which a sample already shows); investigation = time per segment x expected flagged segments (trial count x sqrt(rows ratio), capped at max_segments). `_Clock` times every step, counts its Spark jobs, and prints "about X left", correcting each remaining step only by finished steps of the same kind; once status is known, investigation is re-estimated from the real flagged count. `estimate_first=False` / `--no-estimate` skips the trials.
- **Tried and dropped:** one 5% trial with a per-job overhead from `spark.range(1).count()` said 5 min for a 76 s run (real Spark jobs cost ~0.3 s each, so the fixed cost was scaled up 20x). Correcting all remaining steps by the overall over/under ratio doubled the countdown after a slow load.
- **Measured (2.1M rows, 2 local cores):** estimate 1m13s vs actual 1m18s; after loading "1m09s left" vs 57 s; after status "39s left" vs 33 s. Estimating took 49 s here; it is roughly fixed, so a smaller share on bigger data.

### 2026-12-21: Copy for sharing

- **Asked:** "I want to output the current declare column, not the raw column name, so I can send to you for further step." On values (filter values, ignore lists, trigger names): "Make it simple, no raw info."
- **Built:** a "Copy for sharing" button in section 14 (clipboard, with a visible text box as fallback). It copies `{must_fix, switched_off_or_skipped, not_declared, config}` from the cleaned config with every real column name as `"declared"`, the table and title emptied, trigger flag names as `trigger 1…`, and every data value (condition values, ignore values, bucket cut points and labels, lever edge values) as `value 1…`, the same placeholder for the same value. Fixed names, metric ids, labels and rules are kept. Download JSON is unchanged and stays the file the engine reads.
- **Checked:** with real names and values planted (table name, title, filter values, a dummy phone, trigger flag columns), none appear in the copy in either trigger format; no sideways scroll at 360px. Also fixed a pre-existing overflow at 360px in the flags-format trigger table.

### 2026-12-20 (later): the config follows the declared columns

- **Asked:** "So you mean I have to enter device ID?" / "if I didn't declare shared device, do I have to manually delete them on the configure page?" / "I was expecting that the config file have to be coherent with what I declare, and manually delete it doesn't make sense." / "I would like to have a sign to know which column is mandatory. For example, a star." / "for the filters, I hope that it will use only columns declared." / "I have to declare all of the thing from 1 to 12 ... why they will have chance to mismatch" → "Yes, please."
- **Explained:** the mismatch came from the page opening pre-filled with the dummy-data example, whose metrics and rules use columns the owner doesn't have. Filters stay mandatory because dropping one silently would change the population behind every number (e.g. REGION = North reported as the whole country).
- **Built:** `check_config` (engine) and `resolveConfig` (page) switch off everything built on an undeclared column, following chains (derived → metrics → metrics on metrics → segment levels, levers, triggers, investigation, actions, incidents, report). The run stops only for the date column, filters on undeclared columns, broken definitions, or nothing left. Page: starts empty; pickers list only declared columns; ★ on the date column and filter columns; "without it: N off" / "declaring it switches on N" per column; greyed items with "Off: needs X"; Download JSON writes the cleaned config (the engine finds nothing more to switch off in it); "Load example" can keep your declared columns.
- **Checked:** the owner's 23 columns with the full example config run with no manual deletes (14 parts switched off or skipped), S017 ring and cash loan change still found; the page's download equals the engine's cleanup; both tests pass; no sideways scroll at 360px.

### 2026-12-20: columns you don't have no longer break the run

- **Asked:** "I do not declare the district, the employee sanction information, because I didn't join that information to my dataset ... the loop has mandatory of those information ... fix that and also take a look of the rest to make sure that the whole file is coherent." Then: test with exactly these columns: app id, app date, product, channel, region, shop id, employee id, score, decision, loan amount, down payment %, credit limit, FPD0, FPD30, triggers, investigation sent / suspicious / confirmed, phone, shop block date, shop block type, FPD0 observation, FPD30 observation.
- **Found:** removing a column row left references to it in investigation, actions and other sections; neither page nor engine checked them, so the run died in Spark (`DISTRICT` cannot be resolved). The engine checked only metrics and segments; the page called empty mappings a note while the engine refused to run on them.
- **Agreed plan:** optional parts skip with a note, core parts stop up front with one list, unused empty mappings ignored, page checks every section the same way, tests.
- **Built:** `check_config` in the engine (used by `run`, `validate_config` kept as a wrapper); only columns in use must exist in the data, with a case hint; skipped notes in `results.config_summary.skipped` and the report appendix; the page's `checkConfig` mirrors the engine, section 14 shows "Must fix" and "Will be skipped", removing a column row warns what it affects. Dummy data and example config gained `fpd0_obs` / `fpd30_obs` (FPD0 rate now divides by FPD0 observed). New `tests/test_missing_columns.py`.
- **Result for that column list with the example config:** 3 must-fix (`exposure` and `exposure_at_risk` use OUTSTANDING, `SHARED_DEVICE` uses DEVICE_ID) and 6 skipped (DISTRICT drill-down and neighbour check, DEVICE_ID cluster, employee sanction history and action, sample ranking). After pointing exposure at LOAN_AMOUNT and dropping the device flag, the run finds the S017 ring (fraud) and the cash loan change (underwriting).

### 2026-12-17: ready for millions of rows

- **Asked:** "I need optimization to adapt with million rows?" Then "Ok" to the plan: fix the slow and risky parts, benchmark before and after on a few million rows, check results stay the same, push.
- **Measured before:** 2.1M generated rows, 1,500 shops, 4,500 employees: 431 s, of which 300 s in the pandas status loop; results file 67 MB.
- **Built:** vectorised `evaluate`, `_z_scores`, `segment_status` and segment labels; shared flags via groupBy + join with `ignore_values` (also in the page's derived column editor); neighbour check on per-day counts; investigation computes only the metrics it needs (`_metric_closure`); only used columns are read (`used_aliases`); Arrow for Spark → pandas when pyarrow exists, settings restored; slimmer results (`report.keep_all_segments` to keep all); a timed print per step (repo rule).
- **Checked:** on the dummy data, evaluation (5,069 rows) and segment status are identical; incidents, causes, drill-downs, change log and actions identical apart from last-digit rounding; PSI differs by at most 0.0005 because its score bands use approximate quantiles, which depend on data order, and no PSI level changed. Test passes. Measured after: 91 s, results 3.4 MB.
- Empty mappings and case hints: done on 2026-12-20.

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
