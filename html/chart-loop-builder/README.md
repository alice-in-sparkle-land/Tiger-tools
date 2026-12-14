# Chart Loop Builder

Open `chart_loop_builder.html` in Chrome, on a computer or a phone. Build a **chart set** once, pick one or more **loop columns**, and it writes Python that draws the whole chart set again for **every value** of those columns. In each section that value is drawn in red, and a grey dashed benchmark (the total, or the average per value) is drawn for comparison.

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
| 2. Loop over | One or more columns (up to 6). Optional "only these values". With several columns: **each column separately** or **combinations**. Order (most rows first, or by name), top N, minimum rows, max sections (safety, default 50), skip blank values |
| 3. Chart set | Charts drawn in every section: line, area, column, stacked columns (split), horizontal bar (ranked), combo (bars + line on the right axis). Measures: sum, count, distinct count, average, min, max, or a ratio A ÷ B, each with its own filters |
| 4. Layout & titles | Charts per row (1–4); section and chart titles and subtitles with wildcards; benchmark labels; contents page |
| 5. Output | Folder, PDF name, PNG name per value, dpi (110 / 150 / 200 / 300), what to show in the notebook, highlight colour (Home Credit red `#E53C41` by default) |

## Benchmark

- **Auto** (default): the **average per value** for sums, counts and distinct counts; the **total of all data** for averages, min, max and ratios.
- You can also pick average per value, total, or no benchmark for each chart.
- Stacked charts (and charts split by a column) have no benchmark.

## Wildcards

`{column}`, `{value}`, `{rows}`, `{share}`, `{i}`, `{n}`, `{total_rows}`, `{today}`, `{chart}`, `{x}`, `{measure}`, `{bench}`, and the name of each loop column. A part between ` · ` separators is dropped when all its wildcards are empty. Unknown wildcards are highlighted in the page and printed as typed.

## Checks

The Python tab lists problems before you copy the code: no loop column, no chart, a missing x column or measure column, a stacked chart without a split column, a column not in your list, an x axis that is also a loop column, and unknown wildcards. A chart with a problem draws a message in its place instead of stopping the run.
