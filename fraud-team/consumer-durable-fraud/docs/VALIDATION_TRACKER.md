# Validation tracker

The project manager tracks synthetic checks here. Keep a separate copy inside the approved environment for private checks. A readiness declaration does not establish performance.

| Scope | Evidence | Status |
| --- | --- | --- |
| V3.2 package | Prior synthetic routing, detection, snapshot rerun and evaluation checks | Passed on baseline |
| V3.3 questionnaire | Run `python -m unittest tests.test_guidance` from project root | Four tests passed |
| V3.3 full notebook | End-to-end synthetic Spark run and comparison with baseline | Open, see B01 and B02 in the [backlog](BACKLOG.md) |

## Private checklist

All statuses below are unknown here. Keep answers, results, logs and screenshots internal. For each check, record the local owner, run date, snapshot date, source and configuration versions, status, limitations and follow-up.

| Check | Owner | Local verification |
| --- | --- | --- |
| DQ01 | Fraud analyst | Reconcile loan IDs, dates and disbursed principal with the ledger. Correct discrepancies before replay. |
| BT01 | AI engineer | Verify continuous coverage and point-in-time attributes. Exclude dates with gaps or future information. |
| BT02 | Data scientist | Compare V3 and exposure-only queues at equal capacity on held-out dates. |
| EV01 | Data scientist | Verify dated case decisions and unresolved cases. Assess selection bias before generalizing. |
| EV02 | Fraud analyst | Verify mature repayment observations by horizon. Keep delinquency separate from confirmed fraud. |

Mark missing prerequisites as unavailable. Document uncertainty and avoid summing overlapping snapshots. Human review remains necessary for adverse decisions.
