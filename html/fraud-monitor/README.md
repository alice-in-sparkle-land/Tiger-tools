# Fraud monitor page

`fraud_monitor.html` is one standalone page that works offline. It goes with [`python/fraud_monitor/fraud_engine.py`](../../python/fraud_monitor/).

- **Configure tab:** map your real columns to fixed names, then define filters, triggers, derived columns, segment levels, metrics, alert rules, underwriting change detection, investigation, actions and incident rules. Section 14 shows the current config as JSON, updated on every change, with one **Download JSON** button for `fraud_config.json`. Settings are kept in the browser's local storage.
- **Report tab:** open the results JSON written by `fraud_engine.run()`. It shows the portfolio at a glance, the top incidents with their likely cause, investigation capacity, inferred underwriting changes, how past actions are holding up, a watch list, and an appendix with a trend explorer. Print or save as PDF to share. A dummy-data example is built in.
- **How it works tab:** the steps, in plain words.

Build: edit `src/template.html`, then run `python build.py`. Never hand-edit `fraud_monitor.html`.

Known gaps (see the engine's `HANDOVER.md`): no Ghibli theme yet, and Import / Export without the app id envelope.
