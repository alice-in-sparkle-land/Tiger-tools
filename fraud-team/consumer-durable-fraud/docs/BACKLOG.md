# Delivery backlog

The [trigger assessment](TRIGGER_PLAN.md) is the first diagnostic priority. Start with B06 inventory and overlap. Apply B02–B03 before relying on outcome comparisons. B01–B05 remain release checks.

| ID | Priority | Owner | Dependency | Completion evidence |
| --- | --- | --- | --- | --- |
| B01 | High | AI engineer | Synthetic Spark fixtures | Run the guided notebook with complete and missing prerequisites. Verify blocked runs and compare eligible outputs to V3.2 on identical inputs. |
| B02 | High | Fraud analyst | B01 | Reconcile synthetic counts, original principal and trigger overlap across reports. |
| B03 | High | Data scientist | B02 | Specify held-out dates, maturity rules, equal review capacity and precision bounds for the private comparison. |
| B04 | High | Systems thinker and fraud control consultant | B03 | Challenge review workload, changing label coverage and displacement risk. Document mitigations and unresolved concerns. |
| B05 | Medium | Project manager | B01–B04 | Assemble release notes, test coverage, unresolved issues and rollback steps for manager review. Retain V3.2 for comparison. |
| B06 | First | Fraud analyst and data scientist | B02–B03 for outcome comparisons | For each snapshot count unique merchants per trigger, pairwise overlaps and merchants caught by that trigger alone. Remove each trigger in turn and rerank at fixed capacity. Compare queue changes, exposure, investigator suspicion among reviewed cases and mature FPD/SPD separately. Report missing review coverage and avoid double counting. |
| B07 | Next | Data scientist and systems thinker | B06 | Before proposing a merge, removal or lower priority, replay each change and the combined changes on identical snapshots at fixed capacity. Measure lost merchant coverage, exposure and emerging patterns. Separate cases no longer detected from those still detected but displaced from the queue. Compare mature FPD and SPD separately. Recommend retain, watch or simplify, with monitoring and rollback criteria. |

For internal runs, keep evidence and approvals in the lender's environment. No report back is needed.
