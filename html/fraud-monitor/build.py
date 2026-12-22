"""Builds fraud_monitor.html from src/template.html, embedding the dummy-data example.

Example config: python/fraud_monitor/example_config.json
Example results: src/example_results.json (regenerate with python/fraud_monitor/run_example.py, then copy here)
"""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
t = (HERE / "src" / "template.html").read_text(encoding="utf-8")
cfg = json.dumps(json.loads((ROOT / "python" / "fraud_monitor" / "example_config.json").read_text(encoding="utf-8")), ensure_ascii=False)
res = json.dumps(json.loads((HERE / "src" / "example_results.json").read_text(encoding="utf-8")), ensure_ascii=False, separators=(",", ":"))
cases_p = HERE / "src" / "example_cases.json"   # dummy data only: copy of incident_cases_RESTRICTED.json from run_example.py
cases = json.dumps(json.loads(cases_p.read_text(encoding="utf-8")), ensure_ascii=False, separators=(",", ":")) if cases_p.exists() else "null"
esc = lambda s: s.replace("</", "<\\/")
(HERE / "fraud_monitor.html").write_text(t.replace("__EXAMPLE_CONFIG__", esc(cfg)).replace("__EXAMPLE_RESULTS__", esc(res)).replace("__EXAMPLE_CASES__", esc(cases)), encoding="utf-8")
print("built", HERE / "fraud_monitor.html")
