# Synthetic acceptance test for B06 and B07

Use one invented snapshot, three triggers and a capacity of two. The priority order is fixed for this example. Exposure is original principal in millions of VND, counted once per merchant.

| Merchant in priority order | Trigger hits | Exposure |
| --- | --- | --- |
| M1 | A, B | 100 |
| M2 | C | 70 |
| M3 | A | 40 |
| M4 | A, B | 30 |

**Reconciliation.** Six hits represent four merchants with 240 million VND exposure. A reaches three, B reaches two and C reaches one. Two of three A merchants also hit B. Both B merchants hit A. Only M3 is unique to A, none to B and M2 is unique to C.

| Replay | Merchants lost from detection | Exposure lost from detection | Assigned at capacity two |
| --- | --- | --- | --- |
| Baseline | None | 0 | M1, M2 |
| Without A | M3 | 40 | M1, M2 |
| Without B | None | 0 | M1, M2 |
| Without C | M2 | 70 | M1, M3 |
| Without A and B | M1, M3, M4 | 170 | M2 only |

Removing A and B together loses more than the sum of the individual losses. B is a candidate for further review only. Check whether it affects real ranking or captures unique patterns on other dates. C has the fewest hits yet changes the queue. No repayment or investigation outcomes were supplied, so effectiveness remains unassessed.

The package exposes four merchant trigger flags by default. For a broader internal inventory, map each distinct trigger and version locally. A family-level flag cannot establish overlap among individual rules inside that family.
