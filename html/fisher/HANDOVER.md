# Fisher Backtest Builder: handover

Read this first in every new chat, then `README.md`, then only the code the request touches. Don't rely on old conversations: the code is the truth, and this file points into it. If this file and the code disagree, the code wins; fix this file.

## How we work

1. **Catch up from the repo, not from chats.** Read `HANDOVER.md` → `README.md` → the parts of `src/` the request touches. `METHOD.md` only when the method itself changes.
2. **Restate first.** Quote the request word for word, say what is understood and what already exists, ask what is unclear, and wait for OK before changing anything.
3. **One source of truth.** Calculation logic lives only in `src/engine.py`. The page (`src/ui.js`) only collects inputs and writes `CONFIG`. Never edit `fisher_backtest_builder.html` by hand: run `python html/fisher/build.py`.
4. **Privacy.** Real column names and metadata are typed into the page on the owner's device and stay in the browser. They never go into the repo, the tests or a chat. Defaults and tests use made-up names (`utilization`, `seller_group`, `h3_9`…).
5. **Every change:** engine → page fields if needed → tests → README (and METHOD.md if the method changed) → rebuild → add a line to the log below with the owner's words.

## Why it exists, in the owner's words

> "we are developing an HTML file where it will output the Python code for me to do some calculation for my work"

> "I want to use the HTML so that I will input the column or like the metadata later, because I want to like make my data privacy."

> "I want my code base to be the only and the current reference for what we are going so far, and only change and adjust will have to circulate around that."

## Code map

| File | What's in it |
|---|---|
| `src/engine.py` | All calculations. Embedded unchanged in every generated `.py`. |
| `src/ui.js` | The form: default settings (`DEF`), metric kinds (`KINDS`), checks (`validate`), `config()` → `CONFIG`, `generate()` writes the `.py`, export/import settings |
| `src/shell.html`, `src/ui.css`, `src/theme.js` | Page layout and look |
| `build.py` | `src/` → `fisher_backtest_builder.html` |
| `extras/fisher_q_bands_cell.py` | Notebook cell run after the backtest: outcomes by q band |
| `tests/` | `test_engine.py` (vs scipy and a brute-force rebuild), `test_page.py` (Playwright, then runs the downloaded `.py`), `test_q_bands.py` |

`src/engine.py` sections:

| Lines (approx.) | Section | Main functions |
|---|---|---|
| 1–35 | Setup, `DEFAULTS` (every config option and its default) | |
| 40–170 | Statistics | `fisher_greater`, `odds_ratio`, `bh_qvalues`, `mannwhitney_greater` |
| 171–284 | Spark counting and tests | `_windows`, `_spark_counts`, `_spark_tests` |
| 285–587 | pandas steps | `_alerts`, `_summary`, `_intervals` (outcomes), `_money_tests`, `_ratio_z` |
| 588–end | Main | `run_fisher_backtest(df, config, spark)` |

Line numbers drift; search for the function name.

## Change log

Before this file existed (from git history):

| Date | Change |
|---|---|
| 2026-11-23 | Page that generates a rolling backtest `.py` |
| 2026-11-23 | Fix notebook star-import error; forward lift, BH scope, peer fallback, rule_type |
| 2026-11-23 | `outcomes` table: what each rule caught |
| 2026-11-24 | q-band outcomes cell (extras) |
| 2026-11-25 | Separate peer groups; amount range, relative amount, money surge; dates in `detail` |
| 2026-11-26 | Row totals in `detail` |
| 2026-11-27 | `METHOD.md`; Ratio Z metric and `z_bands`; worked example |

From here on, one entry per request: the owner's words, the questions asked with the owner's answers, then what was built.

### 2026-11-29: structure and this file

Owner: "I wonder if it's a good place or we should like put in another form, like coding, because I want my code base to be the only and the current reference for what we are going so far, and only change and adjust will have to circulate around that."

Asked: keep this structure (engine in `src/engine.py`, page only for inputs), and add a `HANDOVER.md`? Owner: "Yeah, okay." … "I need you to remember this kind of way of work. Like, okay, I will read the code base first, and the handover and the readme to really catch up with what is going on, not reread the old conversation and get lost."

Built: this file. No code change: the existing layout already keeps the logic in one place and the metadata on the owner's device.

## Open

- Nothing pending.
