# Chart Loop Builder

Open `chart_loop_builder.html` in Chrome, on a computer or a phone. Build a **chart set** once, pick one or more **loop columns**, and it writes Python that draws the whole chart set again for **every value** of those columns. The loop is optional: with no loop column you get one section with all rows. In each section that value is drawn in red, and a grey dashed benchmark (the total, or the average per value) is drawn for comparison.

The page works offline and nothing is uploaded. Your projects are saved in the browser, with Export and Import backup (Merge or Replace).

## Using the code

1. Load your pandas DataFrame in Jupyter (`df` by default; you can change the name in step 1).
2. On the **Python** tab, use **Copy code**, **Download .py** or **Share**.
3. Paste it into the next cell and run it.

It saves **one PNG per value** and **one PDF with every section** (with a contents page first) in the output folder, shows the first 3 sections in the notebook, and returns `results`, a list of `{column, value, rows, png}`.

It needs pandas and matplotlib. The chart engine runs in its own clean namespace, so it still works after `from pyspark.sql.functions import *` replaces `sum`, `max`, `min` and `round`.

## Steps on the Build tab

| Step | What you set |
|---|---|
| 1. Data | DataFrame variable name; your columns (paste `df.columns`, a CSV header or one per line) for suggestions and checks; **filters for everything** (applied before the loop, to every section and benchmark) |
| 2. Loop over | Optional. None: one section with all rows, no benchmark, no contents page, file `All_data.png` with the default name. Or one or more columns (up to 6). Optional "only these values". With several columns: **each column separately** or **combinations**. Order (most rows first, or by name), top N, minimum rows, max sections (safety, default 50), skip blank values |
| 3. Chart set | Charts drawn in every section: line, area, column, stacked columns (split), horizontal bar (ranked), combo (bars + line on the right axis), **KPI cards**, **summary table**. Measures: sum, count, distinct count, average, min, max, or a ratio A ÷ B, each with its own filters. A and B can be ratios themselves (a ratio of ratios) |
| 4. Layout & titles | Charts per row (1–4), and optionally a count for each row (e.g. row 1 = 1, row 2 = 2, row 3 = 1; rows after the listed ones use the default); section title (or the title used with no loop column, default "All data") and chart titles and subtitles with wildcards; benchmark labels; contents page |
| 5. Output | Folder, PDF name, PNG name per value, dpi (110 / 150 / 200 / 300), what to show in the notebook, highlight colour (Home Credit red `#E53C41` by default) |

## Benchmark

- **Auto** (default): the **average per value** for sums, counts and distinct counts; the **total of all data** for averages, min, max and ratios.
- You can also pick average per value, total, or no benchmark for each chart.
- Stacked charts (and charts split by a column) have no benchmark.
- With no loop column there is no benchmark: the section is all the data.
- **Benchmark label** is its own setting, separate from Data labels: *at the end* (name + last value, the default), *every point* (small grey values under the dashed line), or *none*. It works on lines, areas, columns and combo charts; on horizontal bars the value is written over every grey tick. Turning the data labels off no longer hides the benchmark label.

## Combo charts: right axis from 0

"Right axis from 0" is on by default: the line's axis starts at 0 on the same baseline as the bars, and its numbers (e.g. 0%, 15%, 30%) are shown in grey on the right, with the end labels placed past them. Turn it off to zoom the line in (the line floats above the bars and the right axis has no numbers). If the line has values below 0, the axis starts below 0.

## Shades (dark red → grey)

- **Columns and horizontal bars:** Highlight bars → *Shades by value*. Bars are ranked: the top quarter dark red, then red, light red, and the lowest quarter grey (fewer steps when there are fewer than 4 bars). Default subtitle: `{value}: darker red = higher · grey dashed: {bench}`.
- **Lines:** split a line chart by a column (one line per value) and list the shade order, darkest first, e.g. `90+, 60+, 30+, current`. Four values give dark red, red, light red, grey; more values get steps in between. Values not listed stay light grey. A split line uses the first measure and has no benchmark. Default subtitle: `Dark red → grey: 90+, 60+, 30+, current`.
- The shades come from the highlight colour, so they follow it if you change it.

## Summary table

Rows grouped by one column (e.g. `day_decision`), one column per measure (any measure, including ratios of ratios). Order and top N work like the charts; with ascending order, top N keeps the last rows (e.g. the latest 10 days), and the table says "Showing 10 of 14 rows". It's drawn in the picture and the PDF only (no Excel). Tables have no benchmark and no default subtitle.

Each column picks its colour:

- **No colour.**
- **Font gradient:** the highest values dark red and bold, then red, light red, and the lowest grey (4 steps; fewer when there are fewer rows).
- **Highlight rules:** e.g. `≥ 0.72` → light red fill with red bold text, `< 0.68` → muted grey. Styles: light red fill + red bold, red bold text, bold, muted grey. The first rule that matches wins. Percent values are fractions (0.8 = 80%).

## KPI cards

A KPI chart is a set of cards (1–6 per row) that takes one slot in the chart set, like any other chart. For a full-width row of 4 KPIs: one KPI chart with 4 cards and 4 per row, in a layout row of 1. Each card has a label, a measure, a format (number, compact, percent), decimals, a prefix and suffix, and an optional note. The section's value is in red, with the benchmark in grey under it, e.g. `All: 63.3%` or `Avg per product: 1,458`. With no loop column, the value is dark and there is no benchmark.

**Change against a second metric (B):** tick "Show the change against a second metric" on a card and define B with its own filters (e.g. the same %AR for the previous 7 days). Under the value you get e.g. `▼ -2.9% · -2.1 pp vs 7 days before`:

- **Show:** relative (value ÷ B − 1, as %), absolute (value − B; in **pp** when the card's format is percent), or both.
- **Red when:** up (higher is worse), down (lower is worse), or never. Otherwise the line is grey.
- **Text after the change:** e.g. `vs last week` (wildcards allowed).
- B uses the same section rows as the value. A card can show the change, the benchmark and a note, one line each.

**Ratio of ratios:** set Calculation to *Ratio*, then set A and B to *Ratio* too, each with its own a, b and filters. Example: %AR BNPL ÷ %AR Cash = (approved BNPL ÷ BNPL) ÷ (approved Cash ÷ Cash). This works in any measure, not only KPI cards. A ratio with a zero or empty denominator shows `–`.

## Wildcards

`{column}`, `{value}`, `{rows}`, `{share}`, `{i}`, `{n}`, `{total_rows}`, `{today}`, `{chart}`, `{x}`, `{measure}`, `{bench}`, and the name of each loop column. A part between ` · ` separators is dropped when all its wildcards are empty. Unknown wildcards are highlighted in the page and printed as typed.

## Checks

The Python tab lists problems before you copy the code: no loop column, no chart, a missing x column or measure column, a stacked chart without a split column, a column not in your list, an x axis that is also a loop column, and unknown wildcards. A chart with a problem draws a message in its place instead of stopping the run.
