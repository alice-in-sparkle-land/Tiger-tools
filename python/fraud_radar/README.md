# Shop resale-fraud radar

`shop_fraud_radar.ipynb` scores every shop for the *buy on credit → resell iPhone for cash → don't repay* pattern and ranks shops by money at risk.

- **Runs in:** the server notebook, on an existing Spark DataFrame `df` (one row per loan). Nothing leaves the cluster.
- **Set up:** section 1 (`COLS`) maps your column names; optional columns can be `None` and their signal switches off.
- **Outputs:** `shop_scores` (main), `rings` (customer rings across shops), `region_conc` (where flagged exposure concentrates).
- **Explore offline:** export `shop_scores` to CSV and open it in `shop_fraud_radar.html` (Shop-level mode).
