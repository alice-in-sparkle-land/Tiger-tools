# Merchant fraud concentration & early warning

`merchant_fraud_workbench.ipynb` ranks shops for investigation by how concentrated the *cash loan + liquid product (e.g. iPhone) + repeat borrower* pattern is, compared with the shop's own history and the rest of the portfolio. It prioritises investigations; it is not a fraud classifier or a lending decision.

- **Runs in:** the server notebook, on an existing Spark DataFrame `df` (one row per loan). Spark only: no pandas, NumPy, `toPandas` or UDFs. Nothing leaves the cluster.
- **Set up:** the Configuration cell sets `AS_OF`, the window lengths, `MODELS` and `COLS` (your column names). Input is validated and the notebook stops on missing or invalid values.
- **Outputs:** `concentration_queue` (smoothed excess over the leave-one-out portfolio rate), `impact_queue` (flagged principal), `robust_queue` (median/MAD robust score, 0–100).
- **Status:** not yet run on Spark; test on an approved internal sample first.
