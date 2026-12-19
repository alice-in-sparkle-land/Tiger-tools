"""Artificial consumer durable applications for the dashboard demo."""


def synthetic_inputs():
    """Return deterministic application records and one row per trigger hit."""
    from random import Random

    rng = Random(732)
    apps, hits = [], []
    for i in range(900):
        key = f"DEMO-{i + 1:04d}"
        principal = float(
            rng.choice([6, 9, 12, 15, 18, 22, 25, 30, 36, 45]) * 1_000_000
        )
        shared = rng.random() < 0.18
        velocity = rng.random() < (0.45 if shared else 0.13)
        mismatch = rng.random() < 0.11
        premium = principal >= 25_000_000 and rng.random() < 0.48
        # Every device cluster is also a shared device.
        cluster = shared and rng.random() < 0.34
        duplicate = i in (38, 79, 252, 443, 586, 689, 778, 831)
        for name, active in (
            ("Shared device", shared),
            ("Rapid applications", velocity),
            ("Address mismatch", mismatch),
            ("High-value phone", premium),
            ("Device cluster", cluster),
            ("Duplicate invoice", duplicate),
        ):
            if active:
                hits.append(dict(application_id=key, trigger=name))
        risk = min(
            0.95,
            0.035
            + 0.08 * shared
            + 0.14 * velocity
            + 0.21 * mismatch
            + 0.06 * premium
            + 0.3 * cluster
            + 0.55 * duplicate,
        )
        draw = rng.random()
        decision = (
            "Pending"
            if draw < 0.08
            else "Declined"
            if draw < 0.18 + 0.68 * risk
            else "Approved"
        )
        suspicious = None if rng.random() < 0.14 else int(rng.random() < risk)
        confirmed = None
        if suspicious is not None and rng.random() < 0.77:
            confirmed = int(suspicious and rng.random() < 0.25 + 0.55 * risk)
        fpd = None
        if decision == "Approved" and rng.random() < 0.76:
            fpd = int(rng.random() < 0.045 + 0.24 * risk)
        apps.append(
            dict(
                application_id=key,
                decision=decision,
                suspicious=suspicious,
                confirmed=confirmed,
                fpd=fpd,
                principal=principal,
            )
        )
    return apps, hits
