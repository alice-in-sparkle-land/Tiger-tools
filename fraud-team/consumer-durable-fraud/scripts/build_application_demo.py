"""Generate a standalone, synthetic-only reference notebook and offline dashboard."""

from pathlib import Path
import json

cells = []


def add(kind, s):
    cell = dict(
        cell_type=kind,
        metadata={},
        id=f"app-{len(cells)}",
        source=s.strip().splitlines(True),
    )
    if kind == "code":
        cell.update(outputs=[], execution_count=None)
    cells.append(cell)


def md(s):
    add("markdown", s)


def code(s):
    add("code", s)


md("""# Application trigger assessment
**B06 · Overlap and incremental value / B07 · Coverage loss**

Run all cells to see an invented portfolio. No file or network access is required for the demo. All functions are embedded. For private use, work only inside the approved Spark environment, clear saved outputs first and restart the kernel. Keep outputs, small cells and notebook history internal. Do not submit results here.

## 1 · Define the observation
Use one application per reporting cohort, including applications without hits. Freeze the application decision and all pre-decision hits at a common point. Use a consistent policy version. Filter each source to the intended dates upstream. Separate application decisions from investigation decisions. A borrower with two applications counts twice.

| Internal view | Required fields and checks |
|---|---|
| Application ledger | application_id and decision as nonblank strings. Optional principal is requested VND on all applications. Omit if unavailable. |
| Trigger history | application_id and trigger as strings, one row per hit. Use stable names or versioned codes. Duplicate pairs collapse. Provide the full catalogue to reveal inactive triggers. |
| Investigation | suspicious = 1 or 0 only for completed assessments. Leave missing or unreviewed null. |
| Security | confirmed = 1 for confirmed, 0 for explicitly unconfirmed, null for unknown or pending. If only positives are recorded, interpret counts only. |
| Servicing | fpd = 1 or 0 for a disbursed loan with a mature, observed outcome, otherwise null. Use one definition per run. |

Join each outcome to the application ledger once, before the hit join. Select the latest decision **available before the evaluation cutoff**, using a deterministic tie break. Exclude later revisions. For FPD, check disbursement, first due date plus the selected observation horizon, data completeness and outcome availability before the cutoff. A declined application cannot have an observed repayment outcome. If only an any-FPD flag exists, label it as such and verify a common horizon. Never infer no event from a missing record. Supply numeric nulls for unavailable flags. Reconcile the ledger count before continuing.""")
code("""from IPython.display import HTML, display
from html import escape
from pathlib import Path
DEMO = True
DECISION = None  # or one exact decision such as 'Approved'
EXPORT = None  # optional new approved local HTML path, never overwrite
""")
md(
    "## 2 · Load the embedded helpers\nThese cells define the synthetic fixture, Spark aggregation and display functions. No raw IDs are collected by the Spark helper. The driver receives up to 20,000 exact trigger-set and decision combinations. Use a narrower cohort if the limit is exceeded."
)
for name in ("app_fixture", "app_spark", "app_analysis"):
    code(Path("fraud/" + name + ".py").read_text())
md("""## 3 · Map and validate inputs
In private mode, replace the placeholders with prepared Spark DataFrames. Select only the contract columns. The preflight checks IDs, orphan hits, flag values and amounts. Maturity, decision meaning, source completeness and point-in-time correctness must be verified locally. Do not reuse demo definitions or classifications.""")
code("""if DEMO:
    groups = local_aggregate(*synthetic_inputs())
    catalogue = []
    label = 'Synthetic example · 900 applications · illustrative assignments only'
    horizon = 'FPD30'
    remove = ['Shared device', 'Device cluster']
else:
    applications = None  # prepared Spark DataFrame
    trigger_hits = None  # prepared Spark DataFrame
    label = ''  # snapshot, outcome cutoff, source version and configuration version
    horizon = ''  # verified FPD definition
    catalogue = []  # complete list of rule names if available
    remove = []  # names to disable together in the simulation
    verified = False  # set True only after completing the input checks
    if not verified or not label.strip() or not horizon.strip() or applications is None or trigger_hits is None:
        raise ValueError('Complete the local input mapping and cutoff checks first')
    groups = spark_aggregate(applications, trigger_hits)
print('Aggregate combinations', len(groups))""")
md("""## 4 · Reconcile reach and overlap
Check total applications against the ledger, then inspect matrix rows. A→B = distinct applications hitting both divided by applications hitting A. B→A can differ. Exclusive means no other trigger fired. Overlap involving several triggers is counted once in the union. Check decision cohorts separately by changing DECISION and rerunning.""")
code("""report = diagnose(groups, DECISION, catalogue, remove)
assert report['population']['n'] == report['hit']['n'] + report['unhit']['n']
for name, card in report['cards'].items():
    assert card['overlap'][name] == card['all']['n']
    print(name, 'hits', card['all']['n'], 'exclusive', card['unique']['n'])
if DEMO and DECISION is None:
    assert report['population']['n'] == 900
    assert report['cards']['Device cluster']['unique']['n'] == 0""")
md("""## 5 · Replay coverage loss
Each scorecard simulates removing one rule. For a joint replay edit remove in step 3. An application drops out only if every trigger it hit is removed. Joint loss can exceed summed individual losses. Check lost applications, original amount and available outcomes separately. Replay assumes other triggers and application decisions stay fixed. Assignment replay needs additional ranking, eligibility and capacity data.""")
code("""print('Joint removal', report['removed'])
print('Leaving coverage', report['loss'])
print('Remaining covered', report['hit']['n'] - report['loss']['n'])""")
md("""## 6 · Review the three groups
Use the following classification guide before entering a group and reason. Compare stable periods and later held-out dates using the same definitions. Define meaningful coverage, amount and outcome tolerances internally before reviewing results.

- **Core** protects material unique risk consistently across dates.
- **Emerging watch** protects a credible new or growing pattern. State when to recheck.
- **Redundancy candidate** requires low incremental value both individually and jointly, no important lost segments and a check for effects on ranking.
- Leave the group **Unclassified** if outcomes, time coverage or review coverage cannot support a conclusion.

The synthetic group labels below illustrate the display only. They are not recommendations based on one snapshot. No changes are applied automatically.""")
code("""classes = {}  # local entries use 'trigger name': ('Core', 'reason and next review')
if DEMO and DECISION is None:
    classes = {
        'Address mismatch': ('Core','Example only. Examine exclusive confirmations on later dates.'),
        'Device cluster': ('Redundancy candidate','Example only. Fully overlaps Shared device. Check joint loss and priority effects.'),
        'Duplicate invoice': ('Emerging watch','Example only. Sparse evidence. Check recurrence in the next mature cohort.')}
title = label + ' · ' + ('All decisions' if DECISION is None else DECISION)
panel = dashboard(report, title, horizon, classes)
display(HTML(panel))""")
md("""## 7 · Save only inside the approved environment
The optional offline HTML contains aggregates and trigger names. Leave EXPORT empty to skip writing. Expand each scorecard in a browser. Compare suspicious yield alongside reviewed share. Confirmation counts depend on selection and delay. Missing repayment observations never count as paid. No additional reviews are requested.""")
code("""page = '<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Application trigger portfolio</title><body>' + panel + '</body></html>'
if EXPORT:
    with Path(EXPORT).open('x', encoding='utf-8') as stream:
        stream.write(page)""")
ns = {}
for i, c in enumerate(cells):
    if c["cell_type"] == "code":
        exec(compile("".join(c["source"]), str(i), "exec"), ns)
        c["execution_count"] = sum(x["cell_type"] == "code" for x in cells[: i + 1])
nb = dict(
    cells=cells,
    metadata=dict(
        kernelspec=dict(name="python3", display_name="Python 3", language="python")
    ),
    nbformat=4,
    nbformat_minor=5,
)
Path("docs/application_review.ipynb").write_text(
    json.dumps(nb, ensure_ascii=False, indent=1)
)
Path("docs/application_dashboard.html").write_text(ns["page"])
