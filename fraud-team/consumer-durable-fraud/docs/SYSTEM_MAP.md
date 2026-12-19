# Merchant fraud control system

The systems thinker independently challenges proposed changes, including those supported by the manager. The goal is to identify more confirmed cases within review capacity while limiting unnecessary disruption.

| Stage | Decision | Downstream effect |
| --- | --- | --- |
| Ledger and product mapping | Analyst reconciles disbursements and flags unknown inputs. | Missing products can suppress direct exposure and move shops down the queue. |
| Detection | Engineer freezes dated inputs and applies versioned rules. | Several triggers can identify one shop. Count distinct shops before planning capacity. |
| Triage | Manager allocates limited review slots. | A newly ranked shop can displace another. Compare both groups. |
| Investigation | Consultant applies the [investigation guide](investigation.md). | Only authorized adjudication establishes outcomes. Pending cases delay measurement. |
| Evaluation | Data scientist compares equal-sized queues on later dates. | Previously selected shops may have better outcome coverage, favoring the existing strategy. |

## Independent challenge

Before a release, trace one proposed change through all five stages. Identify a competing explanation and a private check that could overturn the recommendation. Give the manager the strongest objection and any unresolved uncertainty for inclusion in the decision brief, even when the team agrees. Keep evidence inside the approved environment.

Review the [assumptions](ASSUMPTION_REGISTER.md), [dependencies](DEPENDENCY_MAP.md) and [possible side effects](UNINTENDED_CONSEQUENCES.md).
