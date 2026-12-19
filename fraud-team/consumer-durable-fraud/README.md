# Consumer durable loan fraud workbench

This PySpark package turns the supplied V3.2 notebook into importable code. The [team charter](AGENTS.md) assigns review work. The [investigation guide](docs/investigation.md) covers sales verification and adjudication. Both original files are in docs. Detection retains the notebook's 3.0.2-yarn model identifier. V3.2 adds private evaluation.

## Run locally

Use Python 3.12 and Java 17 or 21 with loopback networking available. From the project root run

```sh
python -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[reports]'
python -m unittest discover -s tests
python -m tests.snapshot_check
python -m fraud smoke
python -m fraud evaluate-demo
```

The smoke test runs the detection engine twice on invented loans. The evaluation demo uses separate invented snapshots and known outcomes. Keep Python assertions enabled. Omit the reports extra if you do not need IPython displays.

## Score a verified Parquet extract

Supply one row per disbursed loan with shop_id, customer_id, unique loan_id, disbursement_date (ISO date), product_name, cash_flag (0, 1 or null) and principal (nonnegative original VND). Validate coverage upstream. Coverage and reporting intervals exclude their end dates. The defaults need 90 continuous days. Example with placeholder paths and a sample report date

```sh
python -m fraud score --input /approved/loans --output /approved/reviews \
  --source-version ledger-v1 --as-of 2026-12-10 \
  --coverage-start 2026-09-11 --coverage-end 2026-12-10
```

Use a new source version for each corrected extract. The command writes merchant and portfolio Parquet under versioned directories and skips completed snapshots. It overwrites incomplete partitions on retry. Use a dedicated output location and one writer. Filter merchant rows by INVESTIGATE and sort by ascending priority. Review quality_review independently. The command omits loan-level exports.

## Work in an approved Spark session

```python
from datetime import date
from fraud.engine import run_engine
from fraud.evaluation import private_evaluate
from fraud.reports import report_workbench, private_report

day = date(2026, 12, 10)
result = run_engine(loans_df, day)
try:
    report_workbench(result)
    ev = private_evaluate(result["merchant"], result["loans"], day,
                          date(2027, 2, 1), outcomes=outcomes_df,
                          labels=labels_df, capacity=50)
    private_report(ev)
finally:
    result["cache"].close()
```

Supply Spark DataFrames from the same frozen cohort. Optional outcomes use as_of_date, loan, fpd30 and fpd30_available_date. Optional labels use as_of_date, shop, status, decision_available_date and confirmed_principal. Use Spark dates and unique keys per date. Only use evidence available before the evaluation cutoff. For historical runs use engine.run_backtest with an explicit classic Spark session and a provider accepting start and exclusive end dates.

## Policy boundaries

Review constants in fraud/engine.py before use. The default proxy matches iPhone 17 and 18 prefixes, including Apple variants. Other durable goods need a validated product mapping or binary LIQUID_COL. Peer comparisons default to the portfolio when eligible. Test changes on later held-out dates at equal review capacity. Compare confirmed outcomes, unresolved cases and exposure against the exposure-only queue.

The rules and robust statistics prioritize merchant investigations. Scores do not estimate fraud probability. Principal measures exposure. Never use this output alone to block a shop or deny a loan.

## V3.3 guided validation

Open [the standalone guided notebook](docs/merchant_fraud_guided_v3_3.ipynb) in your approved Spark environment. Run the readiness questionnaire before section 6. Alternatively run `python -m fraud.guidance` for an independent checklist. Use `from fraud.guidance import interpret` and `interpret(ev)` after private evaluation. Answers are self-declared. The guide makes no network calls. Keep notebooks and Spark logs internal. Run guide tests with `python -m unittest tests.test_guidance`.

## Team responsibilities and records

**Andrew (Project Manager)**  
[Roadmap](docs/ROADMAP.md) · [Backlog](docs/BACKLOG.md) · [Decision log](docs/DECISION_LOG.md) · [Changelog](docs/CHANGELOG.md) · [Validation tracker](docs/VALIDATION_TRACKER.md)

**Systems Thinker**  
[System map](docs/SYSTEM_MAP.md) · [Assumption register](docs/ASSUMPTION_REGISTER.md) · [Dependency map](docs/DEPENDENCY_MAP.md) · [Unintended consequences](docs/UNINTENDED_CONSEQUENCES.md)

For a proposed change, the Project Manager records the owner and acceptance criteria. The Systems Thinker tests how the change could affect other controls. The manager includes unresolved objections in the recommendation for the project owner. Keep internal validation records in a private copy.

Start with the [trigger portfolio assessment plan](docs/TRIGGER_PLAN.md) and [worked overlap example](docs/TRIGGER_EXAMPLE.md).

## Application-level trigger assessment

Run [the standalone application notebook](docs/application_review.ipynb) in Jupyter with IPython. Open the [synthetic dashboard](docs/application_dashboard.html) offline. Expand trigger scorecards to compare all hits and exclusive cases. The notebook accepts two private Spark views prepared as described in step 1. For decision-specific results, change DECISION and rerun. No configuration or data is sent back.

The unit here is an application. The original merchant workbench is separate. This assessment measures detection coverage under fixed hits. To estimate queue displacement you also need assignment priority, eligibility and dated capacity. An application amount is optional. The example assumes requested principal in VND. The displayed classifications are illustrative only.

Regenerate the synthetic artifacts from the project root with `python scripts/build_application_demo.py`. Run `python -m unittest tests.test_app_analysis` and `python -m tests.app_spark_check` to compare local and Spark aggregation.
