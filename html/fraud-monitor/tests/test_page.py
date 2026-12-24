"""Browser tests for the fraud monitor page, on its built-in dummy example.

Run:  python html/fraud-monitor/tests/test_page.py      (needs Playwright; CHROMIUM=/path uses another browser)

Incident cards (size, where, timing, proof, next), the product picker on every tab, the case export,
and results files from the engine before 1.1.
"""
import csv, io, json, os, re, subprocess, sys, tempfile
from playwright.sync_api import sync_playwright

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PAGE = os.path.join(ROOT, "fraud_monitor.html")
before = open(PAGE, encoding="utf-8").read()
subprocess.run([sys.executable, os.path.join(ROOT, "build.py")], check=True, capture_output=True)
assert open(PAGE, encoding="utf-8").read() == before, "run build.py: the built page is behind src/"
assert not re.search(r'(src|href)=["\']https?:', before) and "fetch(" not in before, "the page must work offline"
TABS = ["Portfolio", "Incidents", "Capacity", "Underwriting", "Actions", "Watch list", "Appendix"]
ALL = ["PRODUCT=CD", "PRODUCT=CL", "PRODUCT=RL"]


def open_page(b, width):
    p = b.new_page(viewport={"width": width, "height": 900})
    p.on("pageerror", lambda e: errors.append(str(e)))
    p.goto("file://" + PAGE)
    p.click("#tabRep")
    return p


def tab(p, name):
    p.locator(".rtabs button", has_text=name).click()
    return p.locator(".report > section[id]:not(.rtab-off)").inner_text()


errors = []
with sync_playwright() as pw:
    b = pw.chromium.launch(executable_path=os.environ.get("CHROMIUM") or None)
    p = open_page(b, 1200)
    tab(p, "Incidents")
    cd, cl, rl = p.locator(".inc").all_inner_texts()
    for x in ("At risk 1.72B, 760.7M above usual", "shop S017 holds 1.16B (usual 184.8M)",
              "Shop S017 (96% of the increase) › employee E0170 (96%), district D04, region North",
              "68 applications share a phone or device, all through employee E0170. 34 investigated, 29 suspicious or confirmed (85%).",
              "investigate the other 34 linked applications; review employee E0170 before a full block of shop S017", "34 to check first"):
        assert x in cd, (x, cd)
    assert "Expected loss" not in cd + cl + rl
    assert "ask underwriting" in cl and "Timing" not in cl
    for x in ("Unclear: the rise started before any change we found", "FPD0 rate rising since 12 Oct", "(week of 16 Nov)",
              "look for a cause around 12 Oct", "No shared phone or device found"):
        assert x in rl, (x, rl)
    assert "ask underwriting" not in rl and "playbook" not in rl
    assert "1 unclear" in p.locator(".lede").inner_text()
    print("incident cards: OK")

    # the picker: every tab shows only the picked product, nothing overflows a phone
    for width in (1200, 360):
        q = open_page(b, width)
        for prod in [""] + ALL:
            q.click(f'[data-prod="{prod}"]')
            for t in TABS:
                txt = tab(q, t)
                assert q.evaluate("document.documentElement.scrollWidth <= innerWidth"), (width, prod, t, "sideways scroll")
                if prod:
                    assert not [o for o in ALL if o != prod and o in txt], (prod, t)
        q.click('[data-prod="PRODUCT=RL"]')
        assert "RL is red. 1 incident found" in q.locator(".lede").inner_text()
        assert "No actions in the data window" in tab(q, "Actions")
        assert q.locator("#r-portfolio tbody tr").count() == 1
        q.reload(); q.click("#tabRep")
        assert q.locator('[data-prod="PRODUCT=RL"]').get_attribute("aria-pressed") == "true", "remembered"
    print("product picker: OK")

    # export only takes what the picker shows; the priority column is there and in order
    p.click('[data-prod="PRODUCT=CD"]'); tab(p, "Incidents")
    p.get_by_text("Select all red").click()
    with p.expect_download() as d:
        p.locator(".casebar .primary").click()
    rows = list(csv.DictReader(io.StringIO(open(d.value.path(), encoding="utf-8-sig").read())))
    n = {k: sum(r["PRIORITY"] == k for r in rows) for k in ("1", "2", "3", "Done")}
    assert n == {"1": 34, "2": 7, "3": 51, "Done": 39} and [r["PRIORITY"] for r in rows] == sorted(r["PRIORITY"] for r in rows), n
    p.click('[data-prod="PRODUCT=RL"]'); tab(p, "Incidents")
    assert p.locator(".casebar .primary").is_disabled(), "changing product clears the selection"
    print("case export: OK")

    # a results file from before engine 1.1 still opens
    old = json.load(open(os.path.join(ROOT, "src", "example_results.json"), encoding="utf-8"))
    for i in old["incidents"]:
        for k in ("linked", "timing", "entity_columns", "exposure_base", "exposure_extra"):
            i.pop(k, None)
        i.update(expected_loss=1.0, likelihood=0.1)
        i["evidence"].pop("too_late", None)
        for d_ in i["drill"]:
            for t in d_["top"]:
                t.pop("exposure", None); t.pop("exposure_base", None)
    for a in old["actions"]:
        a.pop("summary_by_segment", None)
    f = os.path.join(tempfile.mkdtemp(), "old.json"); json.dump(old, open(f, "w"))
    p.click('[data-prod=""]')
    with p.expect_file_chooser() as fc:
        p.get_by_text("Open results file").click()
    fc.value.set_files(f)
    p.wait_for_function("document.querySelector('#status').textContent.includes('old.json')")
    tab(p, "Incidents")
    c = p.locator(".inc").first.inner_text()
    assert "At risk 1.72B · volume" in c and "Shop S017 (96% of the increase)" in c and "Proof" not in c, c
    p.click('[data-prod="PRODUCT=CD"]')
    assert "no split by product" in tab(p, "Actions")
    print("older results file: OK")

    # the page's config clean-up mirrors the engine: sent column defaulted, old likelihood metric dropped
    got = p.evaluate("""() => { const c = JSON.parse(document.querySelector('#exampleConfig').textContent);
      c.incidents.likelihood_metric = 'fpd0_rate'; const a = resolveConfig(c).clean; delete c.columns.INV_SENT;
      return [a.investigation.sent_column, 'likelihood_metric' in a.incidents, resolveConfig(c).clean.investigation.sent_column]; }""")
    assert got == ["INV_SENT", False, ""], got
    print("config clean-up: OK")
    b.close()
assert not errors, errors
print("no page errors: OK")
