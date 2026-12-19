"""Offline application diagnostics. Only prequalified outcomes enter rates."""

from collections import defaultdict
from math import isfinite
from html import escape


def local_aggregate(apps, hits):
    """Reference implementation for small fixtures."""
    index = {}

    def check(value):
        if not isinstance(value, str) or not value.strip():
            raise ValueError("Expected a nonblank text field")
        return value

    for a in apps:
        k = check(a["application_id"])
        if k in index:
            raise ValueError("Duplicate application")
        index[k] = set()
    for h in hits:
        k = check(h["application_id"])
        if k not in index:
            raise ValueError("Orphan hit")
        index[k].add(check(h["trigger"]))
    groups = {}
    amount = any("principal" in a for a in apps)
    for a in apps:
        names = tuple(sorted(index[a["application_id"]]))
        d = check(a["decision"])
        r = groups.setdefault(
            (names, d),
            dict(
                triggers=names,
                decision=d,
                n=0,
                suspicious=0,
                reviewed=0,
                confirmed=0,
                known=0,
                fpd=0,
                mature=0,
                principal=0.0 if amount else None,
            ),
        )
        r["n"] += 1
        for name, base in [
            ("suspicious", "reviewed"),
            ("confirmed", "known"),
            ("fpd", "mature"),
        ]:
            v = a[name]
            if v is None:
                continue
            if v not in (0, 1):
                raise ValueError("Expected a binary outcome or None")
            r[name] += int(v)
            r[base] += 1
        if amount:
            v = a.get("principal")
            if v is None or not isfinite(v) or v < 0:
                raise ValueError("Invalid principal")
            r["principal"] += v
    return [groups[k] for k in sorted(groups)]


def diagnose(groups, decision=None, catalogue=(), remove=()):
    """One application, one vote. Coverage replay holds all other hits fixed."""
    if not groups:
        raise ValueError("No applications in snapshot")
    pool = [r for r in groups if decision is None or r["decision"] == decision]
    if not pool:
        raise ValueError("Empty decision cohort")
    names = sorted(set(catalogue).union(*(r["triggers"] for r in groups)))
    if isinstance(remove, str) or not set(remove) <= set(names):
        raise ValueError("Pass a list of known trigger names")

    def total(rows):
        out = {
            k: sum(r[k] for r in rows)
            for k in (
                "n",
                "suspicious",
                "reviewed",
                "confirmed",
                "known",
                "fpd",
                "mature",
            )
        }
        out["principal"] = (
            None
            if groups[0]["principal"] is None
            else sum(r["principal"] for r in rows)
        )
        return out

    hit = [r for r in pool if r["triggers"]]

    def loss(changes):
        return total([r for r in hit if changes.issuperset(r["triggers"])])

    cards = {}
    for t in names:
        rows = [r for r in hit if t in r["triggers"]]
        overlap = defaultdict(int)
        for r in rows:
            for other in r["triggers"]:
                overlap[other] += r["n"]
        cards[t] = dict(
            all=total(rows), unique=loss({t}), overlap={k: overlap[k] for k in names}
        )
    return dict(
        population=total(pool),
        hit=total(hit),
        unhit=total([r for r in pool if not r["triggers"]]),
        decisions={
            d: total([r for r in pool if r["decision"] == d])
            for d in sorted({r["decision"] for r in pool})
        },
        cards=cards,
        removed=sorted(set(remove)),
        loss=loss(set(remove)),
    )


def dashboard(report, label, horizon="FPD", classifications=None):
    """Self-contained, script-free HTML with expandable trigger scorecards."""

    def pct(n, d):
        return f"{100 * n / d:.1f}%" if d else "—"

    def count(n):
        return f"{n:,}"

    def amt(r):
        return "—" if r["principal"] is None else f"{r['principal'] / 1e6:,.1f}"

    def rate(r, k, d):
        return pct(r[k], r[d]) + f" <small>{r[k]:,} / {r[d]:,}</small>"

    def row(values, tag="td"):
        return "<tr>" + "".join(f"<{tag}>{x}</{tag}>" for x in values) + "</tr>"

    def table(head, rows):
        return (
            '<div class="scroll"><table><thead>'
            + row(head, "th")
            + "</thead><tbody>"
            + "".join(rows)
            + "</tbody></table></div>"
        )

    def section(i, title, note):
        return f"<h2><b>{i}</b> {title}</h2><p>{note}</p>"

    css = """ .tp{--ink:#102e3e;--mint:#007669;font:15px/1.5 system-ui,sans-serif;background:#f3f6f5;color:var(--ink);padding:clamp(12px,3vw,38px);max-width:1240px;margin:auto}
.tp *{box-sizing:border-box}.tp header{background:#102e3e;color:white;padding:24px;border-radius:14px}.tp header span{color:#8ce4ce;font-weight:700;letter-spacing:2px;font-size:11px}.tp h1{color:white;font-size:clamp(23px,3vw,34px);margin:6px 0}.tp h2{color:var(--ink);font-size:20px;margin:26px 0 4px}.tp b{color:var(--mint);margin-right:8px}.tp p{margin:4px 0 14px;color:#415d69}.tp .grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(145px,1fr));gap:10px;margin:12px 0}.tp article,.tp details,.tp .scroll{background:white;border:1px solid #dbe5e6;border-radius:10px;overflow:auto}.tp article{padding:14px;font-size:13px}.tp strong{display:block;font-size:25px;color:var(--mint)}.tp table{border-collapse:collapse;width:100%;font-size:13px;color:var(--ink);margin:0}.tp th,.tp td{padding:10px;text-align:right;border:1px solid #edf2f2;white-space:nowrap}.tp th{background:#e3ecec;color:var(--ink)}.tp tr>:first-child{text-align:left;position:sticky;left:0;background:#f8fbfb;font-weight:bold}.tp small{display:block;opacity:.83;font-size:12px}.tp details{margin:8px 0;padding:12px}.tp summary{cursor:pointer;font-weight:650}.tp .note{background:#fff4df;border-left:4px solid #c77e21;padding:12px;margin:12px 0}.tp summary span{color:#007669;margin-left:12px}.tp .bar{height:5px;background:#0c9782;border-radius:4px;margin-top:5px}"""
    c = report["cards"]
    h = report["hit"]
    pop = report["population"]
    f = escape(horizon)
    classes = classifications or {}
    if set(classes) - set(c):
        raise ValueError("Check trigger names in classifications")
    s = f'<style>{css}</style><div class="tp"><header><span>CONSUMER DURABLE LOANS &nbsp; / &nbsp; APPLICATION REVIEW</span><h1>Trigger portfolio</h1>{escape(label)} · {f}</header>'
    tiles = [
        ("Applications", count(pop["n"])),
        ("Hit at least once", count(h["n"])),
        ("Reach", pct(h["n"], pop["n"])),
        (
            "Multiple triggers",
            count(h["n"] - sum(a["unique"]["n"] for a in c.values())),
        ),
        ("Trigger names", str(len(c))),
    ]
    s += (
        '<div class="grid">'
        + "".join(f"<article>{k}<strong>{v}</strong></article>" for k, v in tiles)
        + "</div>"
    )

    def metrics(r):
        return [
            count(r["n"]),
            rate(r, "reviewed", "n"),
            rate(r, "suspicious", "reviewed"),
            rate(r, "confirmed", "known"),
            rate(r, "fpd", "mature"),
            amt(r),
        ]

    head = [
        "Applications",
        "Reviewed",
        "Suspicious / reviewed",
        "Confirmed / recorded",
        f + " / mature",
        "Amount · VND m",
    ]
    s += section(
        "01",
        "Application outcomes",
        "Each rate shows its numerator and denominator. A dash means no eligible observations or unavailable amount. Decision rows include applications without hits.",
    )
    s += table(
        ["Population"] + head,
        [
            row([k] + metrics(v))
            for k, v in [("Any hit", h), ("No hit", report["unhit"])]
            + [(escape(d), r) for d, r in report["decisions"].items()]
        ],
    )
    s += section(
        "02",
        "Directional overlap",
        "Read across each row. The percentage is the share of that row also captured by the column. Counts appear below. Darker cells mean greater overlap.",
    )

    def cell(n, d, diag):
        color = (
            "#193d52" if diag else f"rgba(0,136,116,{0.06 + 0.85 * n / max(1, d):.3f})"
        )
        ink = "white" if diag or n > 0.68 * d else "#102e3e"
        return f'<td style="background:{color};color:{ink}">{pct(n, d)}<small>{count(n)}</small></td>'

    s += table(
        ["Row → column"] + list(map(escape, c)),
        [
            "<tr><td>"
            + escape(t)
            + "</td>"
            + "".join(cell(n, a["all"]["n"], k == t) for k, n in a["overlap"].items())
            + "</tr>"
            for t, a in c.items()
        ],
    )
    s += section(
        "03",
        "Coverage lost if one trigger is removed",
        "Exclusive applications would lose all hits. The bar shows the exclusive share of each trigger. Outcomes below refer only to these applications.",
    )
    rows = []
    for t, a in c.items():
        u = a["unique"]
        n = a["all"]["n"]
        rows.append(
            row(
                [
                    escape(t),
                    count(n),
                    count(u["n"]),
                    pct(u["n"], n)
                    + f"""<div class="bar" style="width:{100 * u["n"] / max(1, n)}%"></div>""",
                    amt(u),
                    rate(u, "confirmed", "known"),
                    rate(u, "fpd", "mature"),
                ]
            )
        )
    s += table(
        [
            "Trigger",
            "Hits",
            "Exclusive",
            "Exclusive share",
            "VND m lost",
            "Confirmed / recorded",
            f + " / mature",
        ],
        rows,
    )
    if report["removed"]:
        u = report["loss"]
        s += (
            '<div class="note">Without '
            + escape(" + ".join(report["removed"]))
            + f""", {u["n"]:,} applications lose coverage and {h["n"] - u["n"]:,} retain a hit. Amount leaving coverage in VND millions · {amt(u)}. Confirmed cases leaving coverage · {u["confirmed"]} of {u["known"]} recorded.</div>"""
        )
    s += section(
        "04",
        "Trigger scorecards",
        "Expand a trigger to compare its full population with its exclusive cases. Group recommendations require human review.",
    )
    for t, a in c.items():
        group, why = classes.get(
            t,
            (
                "Unclassified",
                "Check stability, exclusive risk and joint removal on held-out periods.",
            ),
        )
        if (
            group
            not in ("Core", "Emerging watch", "Redundancy candidate", "Unclassified")
            or not why.strip()
        ):
            raise ValueError("Specify a valid group and reason")
        s += (
            f"""<details><summary>{escape(t)} · {count(a["all"]["n"])} applications <span>{escape(group)}</span></summary><p>{escape(why)}</p>"""
            + table(
                ["Scope"] + head,
                [
                    row([k] + metrics(a[v]))
                    for k, v in [("All hits", "all"), ("Exclusive", "unique")]
                ],
            )
            + "</details>"
        )
    return (
        s
        + '<div class="note">Review selection can bias suspicion rates. Unconfirmed does not mean cleared. FPD measures delinquency. Amount is original application principal, not realized loss. Coverage simulation holds other hits fixed and does not simulate assignments.</div></div>'
    )
