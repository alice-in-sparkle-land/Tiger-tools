# Fraud monitor page

`fraud_monitor.html` is one standalone page that works offline. It goes with [`python/fraud_monitor/fraud_engine.py`](../../python/fraud_monitor/).

- **Configure tab:** starts empty. Map your real columns to fixed names (★ = must be declared), then define filters, triggers, derived columns, segment levels, metrics, alert rules, underwriting change detection, investigation, actions and incident rules. Every column picker offers only declared columns, and anything built on a column you clear switches off (greyed, "Off: needs X") instead of breaking. "Load example" can keep your declared columns. **Copy for sharing** (section 14) copies a version to paste into a chat or send to a colleague: fixed names, rules, and what is switched off, with no real column names, no table, and every data value (filter values, ignore lists, cut points, trigger names) replaced by `value 1`, `trigger 1`… Section 14 shows the config as JSON, updated on every change, with one **Download JSON** button for `fraud_config.json`. Settings are kept in the browser's local storage.
- **Report tab:** open the results JSON written by `fraud_engine.run()`. It shows the portfolio at a glance, the top incidents with their likely cause, investigation capacity, inferred underwriting changes, how past actions are holding up, a watch list, and an appendix with a trend explorer. A search box at the top of the appendix filters it as you type: every word must appear in a row (e.g. `S017`, `fpd0`, `shop red`); sections with matches open, the rest hide, and the trend explorer's pickers narrow to matching segments and metrics. Print or save as PDF to share. A dummy-data example is built in.
- **How it works tab:** the steps, in plain words.

Build: edit `src/template.html`, then run `python build.py`. Never hand-edit `fraud_monitor.html`.

Known gaps (see the engine's `HANDOVER.md`): no Ghibli theme yet, and Import / Export without the app id envelope.
