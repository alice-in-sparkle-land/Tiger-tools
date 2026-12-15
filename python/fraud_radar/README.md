# Merchant fraud early warning (V3.0, YARN optimized edition)

**Decision and output reference (V3.0.2):** [REFERENCE.md](REFERENCE.md), covering what each trigger means, the decision register D001–D200, the output dictionary, how to read a result, and backtesting.

`merchant_fraud_workbench.ipynb` ranks shops for investigation from joint signals (cash loan + liquid product such as iPhone 17/18), rolling repeat and cross-shop borrowing, associated exposure, unknown cash coverage, peer fallback, volume and robust diagnostics. It builds a daily investigation queue. It prioritises investigations. It is not a fraud classifier, it blocks nothing automatically, and it does not confirm fraud.

- **Runs in:** the server notebook, on an existing Spark DataFrame `df` (one row per loan). Spark only: no pandas, external services or UDFs.
- **Set up:** the first code cell sets `AS_OF`, `COLS` (your column names), `PEER_LEVELS`, `MODELS` or `LIQUID_COL`, window lengths and thresholds. Only the 200M exposure rule (`EXPOSURE_LIMIT`) is agreed; the other thresholds are illustrative.
- **Run order:** configuration → functions (sections 1–4) → synthetic checks (section 5, set `RUN_TESTS=True`) → internal run (section 6, set `RUN_INTERNAL=True`).
- **Sized for:** YARN, 8 cores, 128 GB executor memory, about 50k merchants and 90 days of data.
- **History window:** `HISTORY=60`, `RECENT=30`. `SOURCE_DAYS` (default 90) is the source coverage you declare, and the run stops with "Insufficient declared source history" if it's too short. The original 90-day baseline would need 120 days. Shortening history from 90 to 60 days changes volume ratios.
- **Before running:** call `tune_spark(spark)`. It sets 64 shuffle partitions and adaptive execution. Give it a partition-pruned 90-day input, because input validation still scans the whole source.
- **Outputs of `run_engine(df, AS_OF)`:** a dict with `merchant`, `investigation` (ranked by `priority`), `top` (first `TOP_K`), `watch`, `quality` (unknown-coverage review), `portfolio`, `loans` and `cache`.
- **Cache:** intermediate tables are persisted, and each step prints its row count and time. Call `result["cache"].close()` after your last action on the outputs to free them.
- **Works after `from pyspark.sql.functions import *`:** `max` / `min` go through `builtins` copies (`_max`, `_min`).
- **Status:** not yet run on Spark, and not benchmarked. Before deploying, compare with the previous version (`HISTORY=60`) on the same input.

## How this edition avoids the expensive joins

- **Rolling breadth and episode links** use windows over one row per customer-day and +1 / −1 shop-visit events, instead of range joins.
- **Peer leave-one-out** uses group totals and the top two merchants per group, instead of joining every merchant pair.
- **`robust()`** computes all four fields' counts and percentiles in one aggregation, then the MADs in a second one. Both come back with `.first()` and are added with `F.lit`, so the plan doesn't grow per field.

## Backtest notebook (V3.0.1)

`merchant_fraud_backtest.ipynb` is a separate notebook, kept next to the daily workbench. It has the same engine and the same detection formulas, plus:

- **`as_of_date`** on every output table.
- **Section 7, historical snapshot runner:** `run_backtest(source_provider, first, last, coverage_start, coverage_end, output_root, source_version, step=7, save_loans=False)` runs one as-of date at a time (weekly by default) and writes Parquet to `<output_root>/<MODEL_VERSION>/<config hash>/<source hash>/merchant_only|with_loans/as_of_date=YYYY-MM-DD/`. It writes `merchant` (with `priority`) and `portfolio`, plus `loans` only with `save_loans=True` (sensitive IDs, so approved restricted storage only). A `complete` marker is written last, and dates that already have it are skipped, so a stopped run can be resumed. Use a new root when the source or config changes.
- **Set up:** in the last code cell of section 7, set `COVERAGE_START` / `COVERAGE_END` (verified source coverage), the HDFS output root and a source version, then `RUN_BACKTEST=True`. The default provider `lambda start, end: df` is only valid when loan attributes never change after the fact. Otherwise, pass a point-in-time source.
- **Section 8, outcome evaluation (FPD1/7/30):** a description only. It isn't built, because no FPD schema was supplied.
- **Status:** not run on Spark.

## V3.0.2 notebook

`merchant_fraud_v3_0_2.ipynb` is a third notebook, kept next to the other two (which are unchanged). It's the V3.0.1 backtest notebook plus:

- **Weighted robust score:** `SCORE_WEIGHTS` (raw_rate 0.40, enhanced_rate 0.30, historical_change 0.20, volume_reliable 0.10; provisional). `robust_score` is the weighted average of the available components, and `evidence_coverage` is the share of weight available. `peer_excess` and `repeat_rate_1` scores are diagnostic only.
- **`statistical_trigger`:** `robust_score >= statistical_threshold`, from `SCORE_THRESHOLD` (default 80) or a `SEASONAL_THRESHOLDS` window. It's added to the `INVESTIGATE` rule. `evidence_coverage` is a late tie-breaker in `priority`.
- **Section 8, evaluation functions:** `evaluate_merchants` (precision on resolved cases, bounds, known exposure capture), `evaluate_fpd` (FPD1/7/30 for direct-flagged loans vs unflagged), and `split_periods` (calibration / validation / test). They need label and outcome tables you supply.
- **`MODEL_VERSION = '3.0.2-yarn'`**, and the config hash now includes the score settings.
- **Status:** not run on Spark.

## History

**14 Dec 2026: V2 replaced by V3.0.** The user uploaded `merchant_fraud_workbench_v3_spark_only.ipynb`.

- **User's words:** "Hi. You put it into the Haiku tool for me." then "Push to tiger tools". ("Haiku tool" was read as Tiger tools.)
- **Questions:**
  1. "Where should it go? A (recommended): `python/merchant_fraud/` … B: `python/monitoring/`".
  2. "What format? A (recommended): convert it into a real `.ipynb`, with one cell per block … B: push it unchanged, renamed to `.md`".
  3. "Should I fix the star-import problem? A (recommended): fix it with `builtins` copies of `max` and `min` … B: push it as it is".
- **Answer:** "Rec" (1A, 2A, 3A).
- **Question:** the repo already had V2 at this path. "1. Keep both (recommended) … 2. Replace V2 … 3. New folder".
- **Answer:** "Replace".
- **User's words, during testing:** "Don't test. Just upload it".

**What was done:** the uploaded file was Markdown with code blocks, not notebook JSON. It was converted to a real notebook with 14 cells, keeping every text and code block as written. The only code change is `_max, _min = builtins.max, builtins.min` at the top of the configuration cell and `_max(LOOKBACKS)` / `_min(LOOKBACKS)` in place of the bare calls. V2 is still in git history (commit `9fd2580`).

**14 Dec 2026: `robust()` memory fix.**

- **Question:** "Want me to fix the `robust()` memory problem in the notebook and push it?"
- **Answer:** "Ok".
- **What was done:** only `robust()` changed (see "Robust score" above). The scores and the output columns (`<field>_cnt`, `_median`, `_scale`, `_score`, `score_components`, `robust_score`) are the same as before.

**14 Dec 2026: replaced by the YARN optimized edition.** The user uploaded `merchant_fraud_workbench_v3_yarn_optimized.ipynb`.

- **User's words:** "Replace".
- **Question:** "1. Replace it and fix the bare `max`/`min` calls (recommended) … 2. Replace it exactly as uploaded".
- **Answer:** "Ok" (1).
- **What was done:** the uploaded notebook replaced the previous one. The only code change is the `builtins` copies (`_max`, `_min`) at the top of the configuration cell, used in the config assert, `snapshot()`, `robust()` and `_run_engine`. The upload has its own `robust()` fix, which replaces the one above. Not run on Spark (the user asked not to test). Only a syntax check and the star-import scan were done.

**14 Dec 2026: backtest notebook added separately.** The user uploaded `merchant_fraud_workbench_v3_yarn_backtest.ipynb`.

- **User's words:** "Push this, separately".
- **Question:** "1. Separate file next to the current one, as `python/fraud_radar/merchant_fraud_backtest.ipynb` (recommended) … 2. Replace the current notebook, in its own commit". Also: fix the bare `max`/`min` calls, no testing.
- **Answer:** "Ok" (1, with the fix).
- **What was done:** added as `merchant_fraud_backtest.ipynb`. The only code change is the `builtins` copies (`_max`, `_min`), used in the config assert, `snapshot()`, `robust()`, `_run_engine` and `required_days()`. The daily workbench is unchanged. Not run on Spark. Only a syntax check and the star-import scan were done.

**15 Dec 2026: V3.0.2 and the reference added.** The user uploaded `merchant_fraud_workbench_v3_0_2.ipynb` and `merchant_fraud_reference.md`.

- **User's words:** "Push to git".
- **Questions:** "1. Where should V3.0.2 go? A (recommended): replace `merchant_fraud_backtest.ipynb` … B: replace both … C: add it as a third file" / "2. Where should the reference go? A (recommended): `python/fraud_radar/REFERENCE.md` … B: `docs/…`" / "3. Fix the bare `max`, `min`, `sum` and `any` calls …?"
- **Answer:** "No, but the reference the same place with the merchant fraud file."
- **Questions:** "1. What should happen to the V3.0.2 notebook? A: don't replace anything; add it as its own file, `merchant_fraud_v3_0_2.ipynb` … B: push only the reference …" / "2. … A: fix them as before. B: push exactly as uploaded."
- **Answer:** "A" (taken as A for both).
- **What was done:** the notebook was added as `merchant_fraud_v3_0_2.ipynb`, and the reference as `REFERENCE.md`, unchanged. The only code change is the `builtins` copies `_max`, `_min`, `_sum` and `_any`. They're used in the config assert, `snapshot()`, `robust()` (including `_any(w<=0 …)` and `_sum(SCORE_WEIGHTS.values())`), `_run_engine` and `required_days()`. Not run on Spark. Only a syntax check and the star-import scan were done.
