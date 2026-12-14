# Merchant fraud early warning (V3.0)

`merchant_fraud_workbench.ipynb` ranks shops for investigation from joint signals (cash loan + liquid product such as iPhone 17/18), rolling repeat and cross-shop borrowing, associated exposure, unknown cash coverage, peer fallback, volume and robust diagnostics. It builds a daily investigation queue. It prioritises investigations. It is not a fraud classifier, it blocks nothing automatically, and it does not confirm fraud.

- **Runs in:** the server notebook, on an existing Spark DataFrame `df` (one row per loan). Spark only: no pandas, external services or UDFs.
- **Set up:** the first code cell sets `AS_OF`, `COLS` (your column names), `PEER_LEVELS`, `MODELS` or `LIQUID_COL`, window lengths and thresholds. Only the 200M exposure rule (`EXPOSURE_LIMIT`) is agreed; the other thresholds are illustrative.
- **Run order:** configuration → functions (sections 1–4) → synthetic checks (section 5, set `RUN_TESTS=True`) → internal run (section 6, set `RUN_INTERNAL=True`).
- **Outputs of `run_engine(df, AS_OF)`:** a dict with `merchant`, `investigation` (ranked by `priority`), `top` (first `TOP_K`), `watch`, `quality` (unknown-coverage review), `portfolio` and `loans`.
- **Works after `from pyspark.sql.functions import *`:** `max` / `min` go through `builtins` copies (`_max`, `_min`).
- **Status:** not yet run on Spark. Test on an approved internal sample first.

## Robust score: how the statistics are computed

`robust()` collects each field's count, median and scale (MAD × 1.4826, or IQR / 1.349 when MAD is 0) as small Python values with `.first()`, and adds them to `q` with `F.lit`. `q` is persisted first, because it's read once per field. The earlier version cross-joined `q` with statistics built from `q` itself. That made the query plan grow about 4× per field, and a local Spark run on 14 Dec 2026 failed with `java.lang.OutOfMemoryError: Java heap space` while planning, before it read any data. The fix was made on 14 Dec 2026 and **has not been run on Spark** (the user asked not to test). Only a syntax check and the star-import scan were done.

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
