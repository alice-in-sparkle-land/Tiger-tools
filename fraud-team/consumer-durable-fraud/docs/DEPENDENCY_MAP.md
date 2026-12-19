# Private validation dependencies

Use the [guided notebook](merchant_fraud_guided_v3_3.ipynb) inside the approved environment. READY records declared prerequisites. Each check still requires local verification.

| Check | Inputs needed | Consequence of a gap |
| --- | --- | --- |
| DQ01 | Loan keys, shop and customer IDs, disbursement date, product, cash flag and principal reconciled to the ledger | Correct source discrepancies before replay. |
| BT01 | DQ01 plus continuous coverage for each lookback and frozen inputs | Historical performance remains unknown. |
| BT02 | BT01 plus review capacity per report and matching snapshot versions | Defer equal-capacity comparisons until both queues can use the same cohort and budget. |
| EV01 | BT02 plus dated shop decisions, status and confirmed principal | Report exposure only for shops lacking decisions. Keep unresolved cases visible. |
| EV02 | BT02 plus dated loan outcomes for each selected FPD horizon of 1, 7 or 30 days | Exclude immature observations and report coverage by horizon. |

EV01 and EV02 are independent. First payment default cannot establish fraud. If rules or mappings change, rebuild affected snapshots under a new configuration and repeat downstream comparisons. Keep the original baseline for comparison.
