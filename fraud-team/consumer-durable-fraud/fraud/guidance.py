"""Local readiness checks. No data connections or file writes."""

QUESTIONS = {
    "ledger": "Have you reconciled unique loan IDs, stable shop/customer IDs, dates, product, cash flag and original principal to the ledger?",
    "history": "Is continuous coverage verified for every report including the full lookback (90 days by default)?",
    "frozen": "Can you reconstruct each input as known before each report date, with consistent identifiers?",
    "capacity": "Is the actual number of merchant reviews per report known?",
    "labels": "Do dated merchant case decisions include both cleared and confirmed status options?",
    "representative": "Does review coverage extend beyond previously flagged merchants through representative sampling or complete review?",
    "fpd1": "Are FPD1 flags and their availability dates recorded?",
    "fpd7": "Are FPD7 flags and their availability dates recorded?",
    "fpd30": "Are FPD30 flags and their availability dates recorded?",
}


def questionnaire(ask=input):
    answers = {}
    for key, question in QUESTIONS.items():
        answer = ask(question + " [y/N/?] ").strip().lower()
        answers[key] = answer in ("y", "yes")
    return answers


def plan(answers):
    yes = lambda key: answers.get(key) is True
    ready = all(yes(k) for k in ("ledger", "history", "frozen"))
    compare = ready and yes("capacity")
    horizons = tuple(h for h in (1, 7, 30) if yes(f"fpd{h}"))
    checks = [
        ("DQ01", yes("ledger"), "Reconcile the loan extract and correct duplicate keys or invalid amounts."),
        ("BT01", ready, "Verify ledger, coverage and point-in-time values before replaying dated snapshots."),
        ("BT02", compare, "Complete BT01 and set equal review capacity for the exposure and V3 queues."),
        ("EV01", compare and yes("labels"), "Complete BT02 and map case status and decision availability by shop and report date."),
        ("EV02", compare and bool(horizons), "Complete BT02 and map loan-level FPD1, 7 or 30 with availability dates."),
    ]
    for code, eligible, instruction in checks:
        print(code, "READY" if eligible else "NOT EVALUABLE", instruction)
    if yes("labels") and not yes("representative"):
        print("WARNING Selected reviews can bias precision. Do not infer portfolio recall.")
    print("READY means prerequisites declared. No performance test has run.")
    return {"backtest": ready, "compare": compare,
            "labels": compare and yes("labels"), "horizons": horizons if compare else ()}


def interpret(ev):
    """Explain evidence coverage in a private_evaluate result."""
    for row in ev["rows"]:
        if row["family"] not in ("portfolio", "capacity"):
            continue
        print(row["cohort"])
        if not row["merchants"]:
            print("INSUFFICIENT No merchants selected. Check eligibility and the reporting window.")
            continue
        if ev["has_labels"]:
            if not row["resolved"]:
                print("INCONCLUSIVE No resolved decisions. Check case linkage and cutoff.")
            elif row["unresolved"]:
                print("WARNING Compare precision bounds and resolution coverage before ranking strategies.")
        for h in ev["horizons"]:
            mature = row[f"fpd{h}_mature"]
            if not mature:
                print(f"FPD{h} INSUFFICIENT Check outcome joins and wait for mature observations.")
            elif mature < row["loans"]:
                print(f"FPD{h} WARNING Compare only mature loans and inspect differences in coverage.")
    print("Delinquency is separate from confirmed fraud. Keep thresholds unchanged pending review.")


if __name__ == "__main__":
    plan(questionnaire())
