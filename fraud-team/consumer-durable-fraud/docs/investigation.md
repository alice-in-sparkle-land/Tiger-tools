# Consumer durable loan investigation guide

Use each alert to decide what to verify. Only an authorized reviewer can determine a case outcome. Never automatically decline a loan, block a merchant or accuse a customer based on a flag, rank or score.

## Triage the shop

1. The manager assigns the full `investigation` queue in ascending `priority`. Link repeat alerts to existing cases and preserve each snapshot. The `top` view shows a shortlist. Record the owner and next review date for any backlog.
2. The analyst checks `watch` for changes at the next run. Keep routine monitoring for `MONITOR`. Send every `quality` row to the data owner, including shops already under investigation. Document missing cash flags or product mappings and recheck affected findings after correction.
3. Freeze the shop ID, exclusive cutoff, source version, configuration and all fired triggers. Reconcile the default 30-day window to the loan ledger. Check distinct direct customers (`k`) against all shop customers (`n`), 7-day and 30-day direct principal, peer comparability and score coverage. Missing comparisons give no evidence of safety.

## Verify the underlying sales

| Evidence | Checks for the analyst and fraud consultant |
| --- | --- |
| Direct loan | Verify the cash application indicator and qualifying product on the same loan against source records. Match invoice, model, price, down payment, delivery and serial number or IMEI where available. A cash application alone cannot establish cash diversion. |
| Rapid exposure | Start with recent high-value direct loans. Reconcile settlement, cancellations, returns and replacement devices. Check whether one serial number supports multiple financed sales. |
| Repeat or cross-shop activity | Reconstruct the dated sequence by customer. Check split orders, returns and rebooking before inferring coordination. Keep `associated_only` loans separate from direct principal. |
| Rate or score spike | Compare with the previous period and similar shops. Check launch promotions, inventory changes, dealer campaigns and feed changes. Include ordinary sales from the same period as a comparison. |

For example, five direct loans of VND 40 million each in seven days meet the default exposure and rapid exposure thresholds even with only five customers. Record VND 200 million once as original direct principal. The seven-day amount is already included in the 30-day amount. Actual losses require separate reconciliation.

Use approved internal systems for identifiable records. Keep restricted evidence links in the case file and exclude customer details from shared reports. If outreach is authorized, use verified contact channels and neutral questions about the goods received, delivery date and amount paid.

## Decide and measure

The consultant documents evidence for and against the concern, gaps and recommended follow-up. The manager sends corroborated concerns through the institution's escalation process. Record one merchant outcome per shop and report date with the decision availability date, reviewer and rationale.

- Use `PENDING` for open work and `INCONCLUSIVE` for unresolved evidence after review.
- Use `CLEARED` or `CONFIRMED` only after authorized adjudication. Attribute confirmed principal only to verified loans in the evaluated cohort.
- The AI engineer keeps outcomes separate from detection inputs. Evaluate only decisions available before the evaluation cutoff. Report unresolved counts and review coverage alongside precision among resolved cases. Delinquency is a separate performance measure. Avoid summing overlapping snapshots.

The data scientist reviews the analyst’s reconciled cohorts and the engineer’s backtest results. Compare the proposed queue with exposure alone at the same review capacity on later dates. Flag gaps in review coverage and explain how unresolved cases could change the conclusion before recommending any threshold change to the manager.
