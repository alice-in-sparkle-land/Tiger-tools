# First priority — trigger diagnostics (B06 and B07)

Assess which triggers add distinct coverage and which could be simplified. Use existing snapshots and completed reviews only. Run offline without changing production rules, queue assignments, thresholds or investigator workload. No additional case reviews.

**Project Manager:** Andrew

## Delivery sequence

| Phase | Owner and dependency | Acceptance criteria |
| --- | --- | --- |
| Prepare | Fraud analyst and data scientist, with B02–B03 required for outcome comparisons | Reconcile one row per shop and report date. Freeze dates, source and configuration versions, holdout period, actual capacity per date and tie-breaking order. Reproduce the existing queue before comparing changes. |
| B06 contribution | AI engineer and analyst after preparation | For each date, count distinct shops per trigger, every pairwise overlap, exclusive hits and the full union. Disable each trigger separately and rerank at unchanged capacity. Reconcile retained, exiting and entering shops, vacant slots and direct principal. |
| B07 alternatives | Data scientist and systems thinker after B06 | Replay each candidate merge, removal or priority change separately and together against the same baseline. Separate lost eligibility from displacement below capacity. Identify emerging patterns or merchant segments lost even when aggregate exposure is stable. |
| Decision | Consultant and manager after B07 | Review counterexamples, uncertainty and objections. Project manager records owners, limitations and the next human decision. No policy change follows automatically. |

## Three provisional trigger groups

Leave triggers unclassified when evidence is insufficient or contradictory.

- **Core** when a trigger protects distinctive cases or material exposure that alternatives miss.
- **Emerging watch** for new or growing patterns with limited historical evidence. Recheck on later existing snapshots. This label has no effect on merchant routing.
- **Redundancy candidates** only when held-out and combined replays satisfy predeclared local tolerances for coverage, exposure and queue changes. High overlap alone is insufficient. Any later approved trial should monitor these measures and restore the prior configuration if a tolerance is breached or an emerging pattern disappears.

## Private checks

Use the dated merchant snapshot with exposure, breadth, rate and statistical flags, priority, direct principal and existing segment fields. Count each shop once per date for union totals. Do not add overlapping windows. Join existing investigation decisions by shop and report date using availability dates. Show reviewed share and suspected share among reviewed cases separately. Suspicion is distinct from confirmation. Never infer outcomes for unreviewed entrants.

Join loan outcomes by report date and loan ID. Verify local first and second payment default definitions, due dates, observation horizons and availability before the exclusive cutoff. Report FPD and SPD separately with eligible denominators and maturity coverage. Neither proves fraud. Mark unsupported comparisons unavailable. Keep all inputs and results inside the approved environment.

## Synthetic acceptance checks

Test an exclusive hit, a multi-trigger shop, tied ranks, an underfilled queue, a missing review and an immature second payment. A multi-trigger shop should survive either single removal when another trigger remains. Joint removal can eliminate eligibility. A priority-only change must preserve eligibility even if queue membership changes. Missing and immature observations must never count as negative outcomes.

## First deliverable

Produce a directional overlap matrix and one scorecard per trigger showing reach, exclusive coverage, review coverage, suspicion yield, mature repayment outcomes, exposure and queue changes. Include the provisional group, rationale and next review condition. Leave unsupported classifications open. Start with the [worked example](TRIGGER_EXAMPLE.md).
