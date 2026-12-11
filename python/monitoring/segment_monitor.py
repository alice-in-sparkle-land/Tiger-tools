"""
segment_monitor: spot abnormal INCREASES in segments, for metrics you define, over the timeframes you
choose, with z-scores and Fisher tests, as of any date. Checks whether each alarm is driven by a few
entities (clients, sellers, devices, ...). One function, one CONFIG, one offline HTML report.

    from segment_monitor import run_segment_monitor
    run_segment_monitor(CONFIG, dry_run=True)       # print the plan and the data SQL, run nothing
    r = run_segment_monitor(CONFIG)                 # run; r['alarms'] is a DataFrame, the report is written

CONFIG (see EXAMPLE_CONFIG):
  data         SQL string or Spark DataFrame, one row per loan / transaction / application
  date_col     the row's date (local time)
  as_of        'YYYY-MM-DD' = run as if today were that day (only data up to it is used); None = today
  segments     columns to scan; a list inside means a combination, e.g. ['channel', ['seller_group', 'region']]
  entities     columns checked for concentration (client, seller, device, ...)
  amount_col   optional: amount per row, for the "or amount above" volume gate
  metrics      what to measure (type count, rate, sum or mean; see below)
  timeframes   calendar (z-score on the segment's own history), rolling (recent days vs base days: Fisher,
               or a rank test for sum / mean), peers (the segment vs the rest of its column: Fisher)
  settings     thresholds; only what you change (see DEFAULTS)

Only increases are flagged. Each alarm is labelled 'Broad' or 'Driven by few': for every entity column,
the smallest group of top entities (<= conc_max, each with >= conc_min_events recent events) holding
>= conc_share of the segment's rise (actual - expected) is removed in Spark
and the same test is run again. If it no longer fires, the alarm is driven by those entities.

Imports only standard Python, pandas, numpy, PySpark and sachGiaoKhoa. Safe after
`from pyspark.sql.functions import *` (it keeps its own copies of sum / max / min / round / abs).
"""
import os, re, json, math, time, hashlib, uuid
from itertools import combinations
import builtins as _bi
import numpy as np
import pandas as pd

_sum, _max, _min, _round, _abs = _bi.sum, _bi.max, _bi.min, _bi.round, _bi.abs

DEFAULTS = {
    'history':      {'daily': 60, 'weekly': 26, 'monthly': 12},   # baseline periods read per calendar granularity
    'recent':       3,           # calendar: the last N complete periods are scored (lag 1..N)
    'z':            2.0,         # calendar alarm: z > this
    'q':            0.05,        # rolling / peers alarm: Benjamini-Hochberg q <= this ...
    'or_min':       1.5,         # ... and odds ratio >= this (Fisher)
    'min_n':        4,           # volume gate: recent denominator (rows or units) >= this ...
    'min_amt':      None,        # ... or recent amount above this (needs amount_col); None = count rule only
    'min_flag':     3,           # Fisher: recent flagged count >= this
    'min_hits':     5,           # every test: at least this many hits in the scored period / window (flagged rows for a
                                 # rate, rows for a count, rows with an amount for sum / mean); fewer -> 'too few hits'
    'min_base':     6,           # calendar: usable baseline periods needed
    'conc_share':   0.5,         # 'driven by few': <= conc_max entities hold >= this share of the excess ...
    'conc_max':     4,           # ... and the test no longer fires without them
    'conc_min_events': 2,        # an entity counts toward 'few' only with at least this many recent events
    'conc_list':    10,          # top entities listed per entity column
    'drill':        True,        # split each alarm by the other segment columns
    'drill_top':    6,           # sub-segments shown per split
    'max_alarms':   300,         # most alarms analysed for concentration and drill-down (strongest first)
    'mask_entities': False,      # True: entity ids shown as a short hash in the report
    'min_impact':   None,        # report: the "Min impact" box starts at this (in the impact column's units); None = 0
    'combo_min_rows': 20,        # combinations: rows needed in the recent window
    'combo_explained': 0.8,      # combinations: a broader one is hidden when a more specific one holds >= this of its
                                 # money above normal
    'tz':           'Asia/Ho_Chi_Minh',
}

CONFIG_KEYS = ('title', 'out_path', 'data', 'date_col', 'as_of', 'segments', 'entities', 'amount_col',
               'impact', 'metrics', 'timeframes', 'combos', 'settings')
METRIC_TYPES = ('count', 'rate', 'sum', 'mean')
GRANS = ('daily', 'weekly', 'monthly')
_TRUNC = {'daily': 'day', 'weekly': 'week', 'monthly': 'month'}
_IDENT = re.compile(r'^[A-Za-z_][A-Za-z0-9_.]*$')

EXAMPLE_CONFIG = {
    'title':      'Segment monitor',
    'out_path':   '/dbfs/FileStore/segment_monitor.html',
    'data':       'select * from your_schema.your_loan_table',
    'date_col':   'disbursement_date',
    'as_of':      None,
    'segments':   ['channel', 'product', ['seller_group', 'region']],
    'entities':   ['client_id', 'seller_id'],
    'amount_col': 'loan_amount',
    'impact':     {'col': 'loan_amount', 'where': "status = 'approved'", 'label': 'approved amount'},
    'metrics': [
        {'name': 'fpd30',  'type': 'rate', 'flag': 'f_pd30', 'base': 'f_pd30_obs', 'units': ['rows', 'client_id'],
         'min_mature': 0.8},
        {'name': 'volume', 'type': 'count'},
        {'name': 'amount', 'type': 'sum', 'col': 'loan_amount'},
    ],
    'timeframes': [
        {'type': 'calendar', 'gran': 'weekly'},
        {'type': 'rolling', 'recent_days': 7, 'base_days': [8, 35]},
        {'type': 'peers', 'recent_days': 7},
    ],
    'combos':     {'cols': ['channel', 'product', 'region'], 'max_depth': 3, 'recent_days': 7, 'base_days': [8, 35]},
    'settings': {},
}


# ============================================================================
# config
# ============================================================================
def _seg_specs(segments):
    out = []
    for s in segments:
        cols = [s] if isinstance(s, str) else list(s)
        if not cols or not all(isinstance(c, str) and c for c in cols):
            raise ValueError(f"segments: {s!r} is not a column name or a list of column names.")
        out.append({'name': '+'.join(c.split('.')[-1] for c in cols), 'cols': cols})
    names = [o['name'] for o in out]
    dup = sorted({n for n in names if names.count(n) > 1})
    if dup:
        raise ValueError(f"segments: {', '.join(dup)} appear twice.")
    return out


def _tf_name(t):
    if t['type'] == 'calendar':
        return t['gran']
    if t['type'] == 'rolling':
        return f"{t['recent_days']}d vs {t['base_days'][0]}-{t['base_days'][1]}d"
    return f"peers {t['recent_days']}d"


def check_config(config):
    """Validate CONFIG; returns (cfg, metrics, timeframes, segs). Every problem is reported before any work."""
    if not isinstance(config, dict):
        raise ValueError('CONFIG must be a dict.')
    unknown = set(config) - set(CONFIG_KEYS)
    if unknown:
        raise ValueError(f"Unknown CONFIG key(s): {', '.join(sorted(unknown))}. Known: {', '.join(CONFIG_KEYS)}")
    for k in ('data', 'date_col', 'segments', 'metrics', 'timeframes'):
        if config.get(k) is None or (isinstance(config.get(k), (str, list)) and not config.get(k)):
            raise ValueError(f"CONFIG has no '{k}'.")
    settings = dict(config.get('settings') or {})
    bad = set(settings) - set(DEFAULTS)
    if bad:
        raise ValueError(f"Unknown setting(s): {', '.join(sorted(bad))}. Known: {', '.join(DEFAULTS)}")
    cfg = {k: (v.copy() if isinstance(v, (dict, list)) else v) for k, v in DEFAULTS.items()}
    for k, v in settings.items():
        cfg[k] = dict(cfg[k], **v) if isinstance(cfg[k], dict) else v
    if cfg['min_amt'] is not None and not config.get('amount_col'):
        raise ValueError("settings min_amt needs CONFIG['amount_col'].")
    segs = _seg_specs(config['segments'])
    ents = config.get('entities') or []
    if isinstance(ents, str) or not all(isinstance(e, str) and e for e in ents):
        raise ValueError("entities must be a list of column names.")
    metrics, names = [], set()
    for i, m in enumerate(config['metrics']):
        m = dict(m)
        nm, ty = m.get('name'), m.get('type')
        if not nm or not isinstance(nm, str) or '|' in nm:
            raise ValueError(f"metrics[{i}] needs a 'name' (no '|').")
        if nm in names:
            raise ValueError(f"metric name '{nm}' is used twice.")
        names.add(nm)
        if ty not in METRIC_TYPES:
            raise ValueError(f"metric '{nm}': type must be one of {', '.join(METRIC_TYPES)}, not {ty!r}.")
        allowed = {'name', 'type', 'where', 'units', 'flag', 'base', 'min_mature', 'col'}
        extra = set(m) - allowed
        if extra:
            raise ValueError(f"metric '{nm}': unknown key(s) {', '.join(sorted(extra))}.")
        if ty == 'rate' and not m.get('flag'):
            raise ValueError(f"metric '{nm}' (rate) needs 'flag' (a 0/1 column or a SQL condition).")
        if ty in ('sum', 'mean') and not m.get('col'):
            raise ValueError(f"metric '{nm}' ({ty}) needs 'col' (the amount column).")
        units = m.get('units') or ['rows']
        if ty in ('sum', 'mean') and units != ['rows']:
            raise ValueError(f"metric '{nm}' ({ty}): units must be ['rows'].")
        if any(not isinstance(u, str) or not u for u in units) or len(set(units)) != len(units):
            raise ValueError(f"metric '{nm}': units must be 'rows' and/or column names, each once.")
        if m.get('min_mature') is not None and ty != 'rate':
            raise ValueError(f"metric '{nm}': min_mature is for rate metrics.")
        m['units'] = units
        m['i'] = i
        metrics.append(m)
    imp = config.get('impact')
    if imp is not None:
        if not isinstance(imp, dict) or not isinstance(imp.get('col'), str) or not imp['col']:
            raise ValueError("impact must be a dict with 'col' (a money column), e.g. {'col': 'approved_amount'}.")
        extra = set(imp) - {'col', 'where', 'label'}
        if extra:
            raise ValueError(f"impact: unknown key(s) {', '.join(sorted(extra))}. Known: col, where, label.")
    cb = config.get('combos')
    if cb is not None:
        if not isinstance(cb, dict) or not cb.get('cols') or isinstance(cb.get('cols'), str):
            raise ValueError("combos needs 'cols': a list of column names to combine.")
        extra = set(cb) - {'cols', 'max_depth', 'recent_days', 'base_days', 'metrics', 'top'}
        if extra:
            raise ValueError(f"combos: unknown key(s) {', '.join(sorted(extra))}.")
        if len(set(cb['cols'])) != len(cb['cols']) or len(cb['cols']) > 12:
            raise ValueError("combos: cols must be distinct, at most 12.")
        md = cb.get('max_depth', 3)
        if not isinstance(md, int) or not 1 <= md <= 4:
            raise ValueError("combos: max_depth must be 1 to 4.")
        rd, bd = cb.get('recent_days', 7), cb.get('base_days', [8, 35])
        if not (isinstance(rd, int) and rd >= 1 and isinstance(bd, (list, tuple)) and len(bd) == 2 and rd < bd[0] <= bd[1]):
            raise ValueError("combos: recent_days < base_days[0] <= base_days[1] (day 1 = as_of), e.g. 7 and [8, 35].")
        unknown = set(cb.get('metrics') or []) - names
        if unknown:
            raise ValueError(f"combos: metrics not defined: {', '.join(sorted(unknown))}.")
    tfs, tnames = [], set()
    for j, t in enumerate(config['timeframes']):
        t = dict(t)
        ty = t.get('type')
        if ty == 'calendar':
            if t.get('gran') not in GRANS:
                raise ValueError(f"timeframes[{j}] (calendar): gran must be one of {', '.join(GRANS)}.")
            t.setdefault('recent', cfg['recent'])
            t.setdefault('history', cfg['history'][t['gran']])
            ok_keys = {'type', 'gran', 'recent', 'history'}
        elif ty in ('rolling', 'peers'):
            rd = t.get('recent_days')
            if not isinstance(rd, int) or rd < 1:
                raise ValueError(f"timeframes[{j}] ({ty}): recent_days must be a whole number >= 1.")
            ok_keys = {'type', 'recent_days', 'base_days'} if ty == 'rolling' else {'type', 'recent_days'}
            if ty == 'rolling':
                bd = t.get('base_days')
                if not (isinstance(bd, (list, tuple)) and len(bd) == 2 and all(isinstance(x, int) for x in bd)
                        and rd < bd[0] <= bd[1]):
                    raise ValueError(f"timeframes[{j}] (rolling): base_days must be [from, to] with "
                                     f"recent_days < from <= to (day 1 = as_of), e.g. [8, 35].")
                t['base_days'] = list(bd)
        else:
            raise ValueError(f"timeframes[{j}]: type must be calendar, rolling or peers, not {ty!r}.")
        extra = set(t) - ok_keys
        if extra:
            raise ValueError(f"timeframes[{j}] ({ty}): unknown key(s) {', '.join(sorted(extra))}.")
        t['name'] = _tf_name(t)
        if t['name'] in tnames:
            raise ValueError(f"timeframe '{t['name']}' is listed twice.")
        tnames.add(t['name'])
        t['j'] = j
        tfs.append(t)
    return cfg, metrics, tfs, segs


# ============================================================================
# dates
# ============================================================================
def _as_of(config, cfg):
    if config.get('as_of'):
        return pd.Timestamp(config['as_of']).normalize()
    return pd.Timestamp.now(tz=cfg['tz']).tz_localize(None).normalize()


def period_start(d, g):
    d = pd.Timestamp(d).normalize()
    if g == 'daily':
        return d
    if g == 'weekly':                       # Spark date_trunc('week') = Monday
        return d - pd.Timedelta(days=d.weekday())
    return d.replace(day=1)


def _shift(p, g, n):
    if g == 'daily':
        return p + pd.Timedelta(days=n)
    if g == 'weekly':
        return p + pd.Timedelta(weeks=n)
    return (p + pd.DateOffset(months=n)).normalize()


def complete_periods(as_of, g, n):
    """The last n complete periods on as_of, oldest first. The period containing as_of counts only if
    as_of is its last day."""
    cur = period_start(as_of, g)
    last = cur if _shift(cur, g, 1) - pd.Timedelta(days=1) == as_of else _shift(cur, g, -1)
    return [_shift(last, g, -k) for k in range(n - 1, -1, -1)]


def fmt_period(p, g):
    return p.strftime('%Y-%m') if g == 'monthly' else ('wk ' if g == 'weekly' else '') + p.strftime('%Y-%m-%d')


def _windows(t, as_of):
    """Rolling / peers windows as (first day, last day); day 1 = as_of."""
    r = (as_of - pd.Timedelta(days=t['recent_days'] - 1), as_of)
    if t['type'] == 'peers':
        return r, None
    b0, b1 = t['base_days']
    return r, (as_of - pd.Timedelta(days=b1 - 1), as_of - pd.Timedelta(days=b0 - 1))


# ============================================================================
# statistics (copied from html/fisher/src/engine.py so this file stands alone)
# ============================================================================
def _logfact_fn(max_n):
    max_n = int(max_n)
    if max_n <= 50_000_000:
        tab = np.zeros(max_n + 2)
        tab[2:] = np.cumsum(np.log(np.arange(2, max_n + 2, dtype=float)))
        return lambda x: tab[np.asarray(x, dtype=np.int64)]
    lg = np.frompyfunc(lambda v: math.lgamma(v + 1.0), 1, 1)
    return lambda x: np.asarray(lg(np.asarray(x, dtype=float)), dtype=float)


def fisher_greater(a, b, c, d):
    """One-sided Fisher exact test, alternative 'greater', for 2x2 tables [[a, b], [c, d]]
    (same as scipy.stats.fisher_exact(table, alternative='greater')). Vectorised."""
    a, b, c, d = (np.asarray(v, dtype=np.int64) for v in (a, b, c, d))
    p = np.ones(a.size)
    if a.size == 0:
        return p
    N, K, n = a + b + c + d, a + c, a + b
    lo, hi = np.maximum(0, n + K - N), np.minimum(n, K)
    lf = _logfact_fn(N.max())
    lc = lambda x, y: lf(x) - lf(y) - lf(x - y)
    mode = np.floor((n + 1.0) * (K + 1.0) / (N + 2.0)).astype(np.int64)

    def logpmf(x, i):
        return lc(K[i], x) + lc(N[i] - K[i], n[i] - x) - lc(N[i], n[i])

    up = a > mode
    idx = np.where(up)[0]
    if idx.size:
        j = a[idx].copy(); term = np.ones(idx.size); tot = np.ones(idx.size)
        Ki, ni, Ni, hii = K[idx], n[idx], N[idx], hi[idx]
        act = np.arange(idx.size)
        while act.size:
            jj = j[act]
            r = (Ki[act] - jj) * (ni[act] - jj) / ((jj + 1.0) * (Ni[act] - Ki[act] - ni[act] + jj + 1.0))
            r = np.where(jj >= hii[act], 0.0, r)
            term[act] *= r; tot[act] += term[act]; j[act] += 1
            act = act[(term[act] > 1e-17 * tot[act]) & (j[act] < hii[act])]
        p[idx] = np.exp(logpmf(a[idx], idx)) * tot
    idx = np.where(~up & (a - 1 >= lo))[0]
    if idx.size:
        j = a[idx] - 1; term = np.ones(idx.size); tot = np.ones(idx.size)
        Ki, ni, Ni, loi = K[idx], n[idx], N[idx], lo[idx]
        act = np.arange(idx.size)
        while act.size:
            jj = j[act]
            r = jj * (Ni[act] - Ki[act] - ni[act] + jj) / ((Ki[act] - jj + 1.0) * (ni[act] - jj + 1.0))
            r = np.where(jj <= loi[act], 0.0, r)
            term[act] *= r; tot[act] += term[act]; j[act] -= 1
            act = act[(term[act] > 1e-17 * tot[act]) & (j[act] > loi[act])]
        p[idx] = 1.0 - np.exp(logpmf(a[idx] - 1, idx)) * tot
    return np.clip(p, 0.0, 1.0)


def odds_ratio(a, b, c, d):
    """Odds ratio with 0.5 added to every cell."""
    a, b, c, d = (np.asarray(v, dtype=float) + 0.5 for v in (a, b, c, d))
    return a * d / (b * c)


def bh_qvalues(p):
    """Benjamini-Hochberg q-values over one family."""
    p = np.asarray(p, dtype=float)
    if p.size == 0:
        return p
    order = np.argsort(p, kind='mergesort')
    q = p[order] * float(p.size) / np.arange(1, p.size + 1)
    q = np.minimum.accumulate(q[::-1])[::-1]
    out = np.empty_like(q); out[order] = np.minimum(q, 1.0)
    return out


_MW_CACHE = {}


def _mw_exact_sf(n1, n2):
    key = (n1, n2)
    if key not in _MW_CACHE:
        prev = [np.zeros(1) for _ in range(n2 + 1)]
        for j in range(n2 + 1):
            prev[j][0] = 1.0
        for i in range(1, n1 + 1):
            cur = [None] * (n2 + 1)
            cur[0] = np.zeros(1); cur[0][0] = 1.0
            for j in range(1, n2 + 1):
                a_ = np.zeros(i * j + 1)
                a_[j:j + len(prev[j])] += prev[j]
                a_[:len(cur[j - 1])] += cur[j - 1]
                cur[j] = a_
            prev = cur
        cnt = prev[n2]
        _MW_CACHE[key] = np.cumsum(cnt[::-1])[::-1] / cnt.sum()
    return _MW_CACHE[key]


def mannwhitney_greater(x, y, exact_max=40):
    """One-sided Mann-Whitney test: values in x tend to be larger than in y (as scipy.stats.mannwhitneyu,
    alternative='greater'). Exact without ties when len(x) + len(y) <= exact_max, else normal approximation
    with tie and continuity correction. Returns p."""
    X, Y = np.asarray(x, dtype=float)[None, :], np.asarray(y, dtype=float)[None, :]
    n1, n2 = X.shape[1], Y.shape[1]
    if n1 == 0 or n2 == 0:
        return 1.0
    U = (X[:, :, None] > Y[:, None, :]).sum(axis=(1, 2)) + 0.5 * (X[:, :, None] == Y[:, None, :]).sum(axis=(1, 2))
    Z = np.concatenate([X, Y], axis=1)
    n = n1 + n2
    t = (Z[:, :, None] == Z[:, None, :]).sum(axis=2)
    ties = (t ** 2 - 1).sum(axis=1)
    if ties[0] == 0 and n <= exact_max:
        return float(_mw_exact_sf(n1, n2)[int(U[0])])
    mu = n1 * n2 / 2.0
    var = n1 * n2 / 12.0 * ((n + 1) - ties[0] / (n * (n - 1.0)))
    if var <= 0:
        return 1.0
    z = (U[0] - mu - 0.5) / math.sqrt(var)
    return float(_min(1.0, _max(0.0, math.erfc(z / math.sqrt(2.0)) / 2.0)))


def z_of_p(p):
    """One-sided p -> the z with the same upper tail (for ranking tests on one scale)."""
    p = float(_min(_max(p, 1e-300), 1 - 1e-16))
    lo, hi = -40.0, 40.0
    for _ in range(100):                      # bisection on erfc: exact enough, no scipy
        mid = (lo + hi) / 2
        if math.erfc(mid / math.sqrt(2)) / 2 > p:
            lo = mid
        else:
            hi = mid
    return (lo + hi) / 2


# ============================================================================
# Spark: rows -> components -> aggregates
# ============================================================================
def _F():
    from pyspark.sql import functions as F
    return F


def _cond(F, s):
    """A 0/1 column name, or a SQL condition."""
    return (F.col(s) == 1) if _IDENT.match(s) else F.expr(s)


def _ucol(u):
    return re.sub(r'\W', '_', u)


def _wide(sdf, config, metrics, segs, ents, start, as_of):
    """One row per input row: day, components per metric, segment values, entity values."""
    F = _F()
    day = F.to_date(F.col(config['date_col']))
    sdf = sdf.where((day >= F.lit(start.strftime('%Y-%m-%d')).cast('date')) &
                    (day <= F.lit(as_of.strftime('%Y-%m-%d')).cast('date')))
    cols = [day.alias('_day'), F.lit(1).alias('_rows')]
    amt = config.get('amount_col')
    imp = config.get('impact')
    if imp:
        iw = (F.expr(imp['where']) if imp.get('where') else F.lit(True)) & F.col(imp['col']).isNotNull()
        icol = F.when(iw, F.col(imp['col']).cast('double')).otherwise(0.0)
    else:
        icol = F.lit(0.0)
    cols.append(icol.alias('_imp'))
    for m in metrics:
        i = m['i']
        w = F.expr(m['where']) if m.get('where') else F.lit(True)
        if m['type'] == 'rate':
            b = w & (_cond(F, m['base']) if m.get('base') else F.lit(True))
            f = b & _cond(F, m['flag'])
            cols += [F.when(f, 1).otherwise(0).alias(f'_f{i}'), F.when(b, 1).otherwise(0).alias(f'_b{i}'),
                     F.when(w, 1).otherwise(0).alias(f'_w{i}')]
        elif m['type'] == 'count':
            b = w
            cols += [F.when(b, 1).otherwise(0).alias(f'_b{i}')]
        else:
            b = w & F.col(m['col']).isNotNull()
            cols += [F.when(b, F.col(m['col']).cast('double')).otherwise(0.0).alias(f'_x{i}'),
                     F.when(b, 1).otherwise(0).alias(f'_b{i}')]
        cols.append((F.when(b, F.col(amt).cast('double')).otherwise(0.0) if amt else F.lit(0.0)).alias(f'_a{i}'))
        cols.append(F.when(b, icol).otherwise(0.0).alias(f'_ib{i}'))
        if m['type'] == 'rate':
            cols.append(F.when(f, icol).otherwise(0.0).alias(f'_if{i}'))
        for u in m['units']:
            if u != 'rows':
                cols.append(F.col(u).cast('string').alias(f'_u_{_ucol(u)}'))
    for k, s in enumerate(segs):
        v = (F.coalesce(F.col(s['cols'][0]).cast('string'), F.lit('(null)')) if len(s['cols']) == 1 else
             F.concat_ws(' | ', *[F.coalesce(F.col(c).cast('string'), F.lit('(null)')) for c in s['cols']]))
        cols.append(v.alias(f'_s{k}'))
    for e in ents:
        cols.append(F.col(e).cast('string').alias(f'_e_{_ucol(e)}'))
    for k, c in enumerate((config.get('combos') or {}).get('cols') or []):
        cols.append(F.coalesce(F.col(c).cast('string'), F.lit('(null)')).alias(f'_c{k}'))
    out = sdf.select(*cols)
    return out.select(*[c for c in dict.fromkeys(out.columns)])          # a unit column may also be an entity


def _long(wide, segs, prefix='', only=None):
    """Explode the segments: one row per input row x segment column (_sn, _sv)."""
    F = _F()
    use = [k for k in range(len(segs)) if only is None or segs[k]['name'] in only]
    arr = F.array(*[F.struct(F.lit(segs[k]['name']).alias('n'), F.col(f'_s{k}').alias('v')) for k in use])
    keep = [c for c in wide.columns]
    return wide.select(*keep, F.explode(arr).alias('_seg')) \
        .select(*keep, F.col('_seg.n').alias('_' + prefix + 'sn'), F.col('_seg.v').alias('_' + prefix + 'sv'))


def _agg_exprs(F, metrics, distinct=True):
    ex = [F.sum('_rows').alias('rows'), F.sum('_imp').alias('imp')]
    for m in metrics:
        i = m['i']
        ex += [F.sum(f'_b{i}').alias(f'b{i}'), F.sum(f'_a{i}').alias(f'a{i}'), F.sum(f'_ib{i}').alias(f'ib{i}')]
        if m['type'] == 'rate':
            ex += [F.sum(f'_f{i}').alias(f'f{i}'), F.sum(f'_w{i}').alias(f'w{i}'), F.sum(f'_if{i}').alias(f'if{i}')]
        if m['type'] in ('sum', 'mean'):
            ex.append(F.sum(f'_x{i}').alias(f'x{i}'))
        if distinct:
            for u in m['units']:
                if u == 'rows':
                    continue
                uc = F.col(f'_u_{_ucol(u)}')
                ex.append(F.countDistinct(F.when(F.col(f'_b{i}') == 1, uc)).alias(f'b{i}_{_ucol(u)}'))
                if m['type'] == 'rate':
                    ex.append(F.countDistinct(F.when(F.col(f'_f{i}') == 1, uc)).alias(f'f{i}_{_ucol(u)}'))
    return ex


def _bucket(F, t, as_of):
    """Spark column: the period start (calendar) or 'r' / 'b' (rolling, peers)."""
    if t['type'] == 'calendar':
        return F.to_date(F.date_trunc(_TRUNC[t['gran']], F.col('_day')))
    r, b = _windows(t, as_of)
    d = lambda x: F.lit(x.strftime('%Y-%m-%d')).cast('date')
    col = F.when((F.col('_day') >= d(r[0])) & (F.col('_day') <= d(r[1])), F.lit('r'))
    if b is not None:
        col = col.when((F.col('_day') >= d(b[0])) & (F.col('_day') <= d(b[1])), F.lit('b'))
    return col


def _clean(pdf):
    pdf = pdf.copy()
    for c in pdf.columns:
        if re.match(r'^(rows|imp|i[bf]\d+|[bfawx]\d+(_\w+)?)$', c):         # metric columns only
            pdf[c] = pd.to_numeric(pdf[c], errors='coerce').fillna(0).astype(float)
    if '_bk' in pdf.columns and len(pdf) and not isinstance(pdf['_bk'].iloc[0], str):
        pdf['_bk'] = pd.to_datetime(pdf['_bk'])
    return pdf


def spark_main(wide, segs, metrics, t, as_of):
    """Aggregates per segment value x bucket for one timeframe (exact distinct units)."""
    F = _F()
    lg = _long(wide, segs).withColumn('_bk', _bucket(F, t, as_of)).where(F.col('_bk').isNotNull())
    return _clean(lg.groupBy('_bk', '_sn', '_sv').agg(*_agg_exprs(F, metrics)).toPandas())


def spark_daily(wide, segs, metrics, t, as_of):
    """Rows-unit sums per segment value x day inside the recent and base windows (for the rank test)."""
    F = _F()
    lg = _long(wide, segs).withColumn('_bk', _bucket(F, t, as_of)).where(F.col('_bk').isNotNull())
    return _clean(lg.groupBy(F.col('_day').alias('_d'), '_bk', '_sn', '_sv')
                  .agg(*_agg_exprs(F, metrics, distinct=False)).toPandas())


def spark_entities(wide, segs, metrics, t, as_of, ent, targets):
    """For the alarmed segment values only: rows-unit sums per entity value x bucket."""
    F = _F()
    spark = wide.sparkSession if hasattr(wide, 'sparkSession') else wide.sql_ctx.sparkSession
    tg = spark.createDataFrame(targets[['_sn', '_sv']].drop_duplicates().astype(str))
    lg = _long(wide, segs, only=set(targets['_sn'])).join(F.broadcast(tg), ['_sn', '_sv'])
    lg = lg.withColumn('_bk', _bucket(F, t, as_of)).where(F.col('_bk').isNotNull())
    e = F.coalesce(F.col(f'_e_{_ucol(ent)}'), F.lit('(null)'))
    return _clean(lg.groupBy('_sn', '_sv', e.alias('_ev'), '_bk').agg(*_agg_exprs(F, metrics, distinct=False)).toPandas())


def spark_without(wide, segs, metrics, t, as_of, variants, ents):
    """Rerun aggregates for each variant: its segment value without the listed entity values.
    variants: pandas _vid, _sn, _sv, ent, _ev (one row per excluded entity value)."""
    F = _F()
    spark = wide.sparkSession if hasattr(wide, 'sparkSession') else wide.sql_ctx.sparkSession
    heads = variants[['_vid', '_sn', '_sv', 'ent']].drop_duplicates().astype(str)
    lg = _long(wide, segs, only=set(heads['_sn'])).join(F.broadcast(spark.createDataFrame(heads)), ['_sn', '_sv'])
    ev = None
    for e in ents:
        c = F.coalesce(F.col(f'_e_{_ucol(e)}'), F.lit('(null)'))
        ev = F.when(F.col('ent') == e, c) if ev is None else ev.when(F.col('ent') == e, c)
    lg = lg.withColumn('_ev', ev)
    lg = lg.join(F.broadcast(spark.createDataFrame(variants[['_vid', '_ev']].astype(str))), ['_vid', '_ev'], 'left_anti')
    lg = lg.withColumn('_bk', _bucket(F, t, as_of)).where(F.col('_bk').isNotNull())
    out = _clean(lg.groupBy('_vid', '_bk').agg(*_agg_exprs(F, metrics)).toPandas())
    daily = None
    if t['type'] == 'rolling' and any(m['type'] in ('sum', 'mean') for m in metrics):
        daily = _clean(lg.groupBy('_vid', F.col('_day').alias('_d'), '_bk')
                       .agg(*_agg_exprs(F, metrics, distinct=False)).toPandas())
    return out, daily


def spark_drill(wide, segs, metrics, t, as_of, parents):
    """For the alarmed segment values: aggregates of every other segment column inside them."""
    F = _F()
    spark = wide.sparkSession if hasattr(wide, 'sparkSession') else wide.sql_ctx.sparkSession
    pt = spark.createDataFrame(parents[['_sn', '_sv']].drop_duplicates().astype(str)) \
        .withColumnRenamed('_sn', '_psn').withColumnRenamed('_sv', '_psv')
    lg = _long(wide, segs, prefix='p', only=set(parents['_sn'])).join(F.broadcast(pt), ['_psn', '_psv'])
    lg = _long(lg, segs).where(F.col('_sn') != F.col('_psn'))
    lg = lg.withColumn('_bk', _bucket(F, t, as_of)).where(F.col('_bk').isNotNull())
    return _clean(lg.groupBy('_psn', '_psv', '_sn', '_sv', '_bk').agg(*_agg_exprs(F, metrics)).toPandas())


def combo_tf(cb):
    rd, bd = cb.get('recent_days', 7), list(cb.get('base_days', [8, 35]))
    return {'type': 'rolling', 'recent_days': rd, 'base_days': bd, 'name': f"combos {rd}d vs {bd[0]}-{bd[1]}d"}


def spark_combos(wide, cb, metrics, as_of, cfg):
    """Every combination of up to max_depth of the combo columns (GROUPING SETS), recent and base window.
    Only combinations with >= combo_min_rows rows in the recent window are kept (and their base)."""
    F = _F()
    spark = wide.sparkSession if hasattr(wide, 'sparkSession') else wide.sql_ctx.sparkSession
    t = combo_tf(cb)
    view = '_sgm_combo_' + uuid.uuid4().hex[:10]
    wide.withColumn('_bk', _bucket(F, t, as_of)).where(F.col('_bk').isNotNull()).createOrReplaceTempView(view)
    cols = [f'_c{k}' for k in range(len(cb['cols']))]
    sets = [()] + [c for d in range(1, cb.get('max_depth', 3) + 1) for c in combinations(cols, d)]   # () = grand total
    aggs = ['sum(_rows) as rows', 'sum(_imp) as imp']
    for m in metrics:
        i = m['i']
        aggs += [f'sum(_b{i}) as b{i}', f'sum(_ib{i}) as ib{i}', f'sum(_a{i}) as a{i}']
        if m['type'] == 'rate':
            aggs += [f'sum(_f{i}) as f{i}', f'sum(_if{i}) as if{i}']
    sel = ', '.join(f"case when grouping({c}) = 1 then '*' else {c} end as {c}" for c in cols)
    q = (f"select _bk, {sel}, {', '.join(aggs)} from {view} group by _bk, {', '.join(cols)} "
         f"grouping sets ({', '.join('(' + ', '.join(('_bk',) + c) + ')' for c in sets)})")
    res = spark.sql(q)
    R = res.where((F.col('_bk') == 'r') & (F.col('rows') >= cfg['combo_min_rows']))
    B = res.where(F.col('_bk') == 'b').join(R.select(*cols), cols, 'left_semi')
    out = _clean(R.unionByName(B).toPandas())
    spark.catalog.dropTempView(view)
    return out


def score_combos(C, cb, metrics, cfg):
    """Fisher per combination x metric (recent vs base), q per metric, money above normal, and the
    'explained by a more specific combination' collapse. Returns every scored row (fires / shown flags)."""
    names = cb['cols']
    cols = [f'_c{k}' for k in range(len(names))]
    if C.empty:
        return pd.DataFrame()
    t = combo_tf(cb)
    lvl = t['recent_days'] / (t['base_days'][1] - t['base_days'][0] + 1)
    allstar = (C[cols] == '*').all(axis=1)
    tot = C[allstar].groupby('_bk').sum(numeric_only=True)              # grand total per window
    C = C[~allstar]
    R = C[C['_bk'] == 'r'].set_index(cols)
    B = C[C['_bk'] == 'b'].set_index(cols).reindex(R.index).fillna(0)
    use = [m for m in metrics if m['type'] in ('rate', 'count') and (not cb.get('metrics') or m['name'] in cb['metrics'])]
    out = []
    for m in use:
        i = m['i']
        if m['type'] == 'rate':
            a_, nr, c_, nb = R[f'f{i}'].values, R[f'b{i}'].values, B[f'f{i}'].values, B[f'b{i}'].values
            n = nr
        else:
            a_, c_ = R[f'b{i}'].values, B[f'b{i}'].values
            nr = np.full(len(R), tot.loc['r', 'rows'] if 'r' in tot.index else 0.0)
            nb = np.full(len(R), tot.loc['b', 'rows'] if 'b' in tot.index else 0.0)
            n = a_
        df = pd.DataFrame({'a': a_, 'b': np.maximum(nr - a_, 0), 'c': c_, 'd': np.maximum(nb - c_, 0), 'n': n,
                           'amt': R[f'a{i}'].values, 'rows': R['rows'].values})
        with np.errstate(divide='ignore', invalid='ignore'):
            df['value'] = np.where(nr > 0, a_ / np.where(nr > 0, nr, 1), np.nan)
            df['base'] = np.where(nb > 0, c_ / np.where(nb > 0, nb, 1), np.nan)
        df['tested'] = _gate(df['n'].values, df['amt'].values, cfg) & (df['a'].values >= cfg['min_flag'])
        df['p'] = np.where(df['tested'], fisher_greater(df['a'], df['b'], df['c'], df['d']), np.nan)
        df['or'] = odds_ratio(df['a'], df['b'], df['c'], df['d'])
        df['q'] = np.nan
        tt = df['tested'].values
        if tt.any():
            df.loc[tt, 'q'] = bh_qvalues(df.loc[tt, 'p'].values)
        up = df['tested'] & (df['q'] <= cfg['q']) & (df['or'] >= cfg['or_min']) & (df['value'] > df['base'])
        df['hits'] = df['a']
        df['fires'] = up & (df['a'] >= cfg['min_hits'])
        df['few_hits'] = up & (df['a'] < cfg['min_hits'])
        imp_r, imp_b = R['imp'].values, B['imp'].values
        if m['type'] == 'rate':
            with np.errstate(divide='ignore', invalid='ignore'):
                sh = np.where(imp_b > 0, B[f'if{i}'].values / np.where(imp_b > 0, imp_b, 1), 0.0)
            df['impact_excess'] = R[f'if{i}'].values - imp_r * sh
        else:
            df['impact_excess'] = R[f'ib{i}'].values - B[f'ib{i}'].values * lvl
        df['impact'] = imp_r
        df['z'] = [z_of_p(x) if pd.notna(x) else np.nan for x in df['p']]
        keys = [tuple((names[k], v) for k, v in enumerate(ix) if v != '*') for ix in R.index]
        df['combo'] = keys
        df['depth'] = [len(k) for k in keys]
        df['metric'], df['mtype'], df['unit'] = m['name'], m['type'], 'rows'
        df['stat'] = 'rate' if m['type'] == 'rate' else 'share'
        df['shown'] = df['fires']
        df['explained_by'] = None
        # a broader combination mostly carried by a more specific one is hidden behind it
        fired = df[df['fires']]
        best = {}
        for k, x in zip(fired['combo'], fired['impact_excess']):
            if len(k) < 2:
                continue
            for d in range(1, len(k)):
                for sub in combinations(k, d):
                    if sub not in best or x > best[sub][1]:
                        best[sub] = (k, x)
        for ix in fired.index:
            k, x = df.at[ix, 'combo'], df.at[ix, 'impact_excess']
            if k in best and x > 0 and best[k][1] >= cfg['combo_explained'] * x:
                df.at[ix, 'shown'] = False
                df.at[ix, 'explained_by'] = combo_label(best[k][0])
        out.append(df)
    return pd.concat(out, ignore_index=True) if out else pd.DataFrame()


def combo_label(k):
    return ' · '.join(f'{c} = {v}' for c, v in k)


def spark_combo_entities(wide, cb, metrics, as_of, ent, top):
    """For the shown combinations: sums per combination x entity value x window (rows unit, additive)."""
    F = _F()
    t = combo_tf(cb)
    names = cb['cols']
    conds = []
    for cid, k in enumerate(top['combo']):
        c = None
        for col, v in k:
            e = F.col(f'_c{names.index(col)}') == F.lit(v)
            c = e if c is None else c & e
        conds.append(F.when(c, F.lit(cid)))
    lg = wide.withColumn('_bk', _bucket(F, t, as_of)).where(F.col('_bk').isNotNull()) \
        .withColumn('_cid', F.explode(F.array(*conds))).where(F.col('_cid').isNotNull())
    e = F.coalesce(F.col(f'_e_{_ucol(ent)}'), F.lit('(null)'))
    return _clean(lg.groupBy('_cid', e.alias('_ev'), '_bk').agg(*_agg_exprs(F, metrics, distinct=False)).toPandas())


def combo_concentration(E, row, m, cfg, family_p):
    """Entity excess for one shown combination, the 'few' group, and the Fisher re-test without it
    (exact: rows-unit counts are additive by entity)."""
    i = m['i']
    num, den = (f'f{i}', f'b{i}') if m['type'] == 'rate' else (f'b{i}', None)
    R = E[E['_bk'] == 'r'].groupby('_ev')[[num] + ([den] if den else [])].sum()
    Bk = E[E['_bk'] == 'b'].groupby('_ev')[[num] + ([den] if den else [])].sum()
    idx = R.index.union(Bk.index)
    R, Bk = R.reindex(idx).fillna(0), Bk.reindex(idx).fillna(0)
    nr, nb = row['a'] + row['b'], row['c'] + row['d']
    exp = Bk[num] * (nr / nb if nb > 0 else 0.0)
    ex = pd.DataFrame({'recent': R[num], 'expected': exp, 'excess': R[num] - exp}).sort_values('excess', ascending=False)
    few = pick_few(ex, cfg)
    res = {'ex': ex, 'few': few, 'without': None}
    if few:
        ids = few['ids']
        ra, ba = R.loc[ids, num].sum(), Bk.loc[ids, num].sum()
        rd_, bd_ = (R.loc[ids, den].sum(), Bk.loc[ids, den].sum()) if den else (ra, ba)
        a2, c2 = row['a'] - ra, row['c'] - ba
        nr2, nb2 = nr - rd_, nb - bd_
        b2, d2 = _max(nr2 - a2, 0), _max(nb2 - c2, 0)
        ok_gate = bool(_gate(np.array([a2 if m['type'] == 'count' else nr2]), np.array([0.0]), cfg)[0]) and a2 >= cfg['min_flag']
        p = float(fisher_greater([a2], [b2], [c2], [d2])[0]) if ok_gate else np.nan
        orr = float(odds_ratio(a2, b2, c2, d2))
        q = _q_in_family(p, family_p, row['p']) if ok_gate else np.nan
        v2 = a2 / nr2 if nr2 > 0 else np.nan
        b2v = c2 / nb2 if nb2 > 0 else np.nan
        fires = ok_gate and pd.notna(q) and q <= cfg['q'] and orr >= cfg['or_min'] and v2 > b2v and a2 >= cfg['min_hits']
        res['without'] = {'p': _nz(p, 8), 'q': _nz(q, 6), 'or': _nz(orr, 3), 'value': _nz(v2), 'base': _nz(b2v),
                          'fires': bool(fires)}
    return res


# ============================================================================
# scoring (pandas)
# ============================================================================
def _cols(m, u):
    """(numerator, denominator or None, gate count column) for metric m and unit u."""
    i, uc = m['i'], ('' if u == 'rows' else '_' + _ucol(u))
    if m['type'] == 'rate':
        return f'f{i}{uc}', f'b{i}{uc}', f'b{i}{uc}'
    if m['type'] == 'count':
        return f'b{i}{uc}', None, f'b{i}{uc}'
    if m['type'] == 'sum':
        return f'x{i}', None, f'b{i}'
    return f'x{i}', f'b{i}', f'b{i}'


def _value(num, den):
    if den is None:
        return num
    with np.errstate(divide='ignore', invalid='ignore'):
        return np.where(den > 0, num / np.where(den > 0, den, 1), np.nan)


def _gate(n, amt, cfg):
    ok = n >= cfg['min_n']
    if cfg['min_amt'] is not None:
        ok = ok | (amt > cfg['min_amt'])
    return ok


def calendar_periods(agg_all, m, t, as_of):
    """The periods scored for metric m: complete on as_of, and mature enough for a rate with min_mature."""
    per = complete_periods(as_of, t['gran'], t['history'] + t['recent'])
    if m['type'] == 'rate' and m.get('min_mature'):
        i = m['i']
        tot = agg_all[agg_all['_sn'] == agg_all['_sn'].iloc[0]].groupby('_bk')[[f'b{i}', f'w{i}']].sum() \
            if len(agg_all) else pd.DataFrame(columns=[f'b{i}', f'w{i}'])
        share = (tot[f'b{i}'] / tot[f'w{i}'].replace(0, np.nan)).reindex(per)
        per = [p for p in per if share.get(p, 0) >= m['min_mature']]
    return per


def score_calendar(agg, keys, m, u, t, per, cfg):
    """z of each of the last `recent` periods against the usable periods before them.
    Returns one row per key (its strongest recent period), plus the chart series per key."""
    num_c, den_c, n_c = _cols(m, u)
    rec_n = t['recent']
    if len(per) < rec_n + 1 or agg.empty:
        return pd.DataFrame(), {}
    rec_p, base_p = per[-rec_n:], per[:-rec_n]
    a = agg[agg['_bk'].isin(per)]
    if a.empty:
        return pd.DataFrame(), {}
    idx = pd.MultiIndex.from_frame(a[keys].drop_duplicates())

    def piv(c):
        return a.pivot_table(index=keys, columns='_bk', values=c, aggfunc='sum').reindex(index=idx, columns=per).fillna(0)

    num = piv(num_c); n = piv(n_c); amt = piv(f"a{m['i']}")
    den = piv(den_c) if den_c else None
    val = pd.DataFrame(_value(num.values, den.values if den is not None else None), index=num.index, columns=per)
    ok = pd.DataFrame(_gate(n.values, amt.values, cfg), index=num.index, columns=per)
    v = val.where(ok)
    stats = [('value', v)]
    if m['type'] == 'count' and u == 'rows':           # share of the segment column's total
        tot = a.groupby(['_sn', '_bk'])[num_c].sum().unstack().reindex(columns=per).fillna(0)
        sn = num.index.get_level_values('_sn') if '_sn' in keys else None
        if sn is not None:
            tt = tot.reindex(sn).values
            with np.errstate(divide='ignore', invalid='ignore'):
                sh = pd.DataFrame(np.where(tt > 0, num.values / np.where(tt > 0, tt, 1), np.nan), index=num.index, columns=per)
            stats.append(('share', sh.where(ok)))
    nb = v[base_p].notna().sum(axis=1)
    rows, series = [], {}
    for st_name, S in stats:
        mu, sd = S[base_p].mean(axis=1), S[base_p].std(axis=1)
        for lag, p in enumerate(reversed(rec_p), 1):
            x = S[p]
            with np.errstate(divide='ignore', invalid='ignore'):
                z = (x - mu) / sd.replace(0, np.nan)
            z = z.where(~((sd == 0) & (x > mu)), 99.0)       # flat history, then up: as strong as it gets
            z = z.where(nb >= cfg['min_base'])
            rows.append(pd.DataFrame({'_key': list(num.index), 'stat': st_name, 'lag': lag, 'period': p,
                                      'value': x.values, 'base': mu.values, 'sd': sd.values, 'z': z.values,
                                      'num': num[p].values, 'den': den[p].values if den is not None else np.nan,
                                      'n': n[p].values, 'amt': amt[p].values, 'n_base': nb.values}))
    out = pd.concat(rows, ignore_index=True)
    out['hits'] = out['n'] if m['type'] in ('sum', 'mean') else out['num']
    up = (out['z'] > cfg['z']) & out['value'].notna()
    out['fires'] = up & (out['hits'] >= cfg['min_hits'])
    out['few_hits'] = up & (out['hits'] < cfg['min_hits'])
    w = {1: 1.0, 2: 0.8, 3: 0.6}
    out['strength'] = out['z'].fillna(-99).clip(upper=99) * out['lag'].map(lambda L: w.get(L, 0.5))
    out = out.sort_values(['fires', 'strength'], ascending=[False, False], kind='mergesort').drop_duplicates('_key')
    SD = dict(stats)
    rn_c, rd_c, _ = _cols(m, 'rows')
    rnum = piv(rn_c) if u != 'rows' else num
    rden = (piv(rd_c) if rd_c else None) if u != 'rows' else den
    tot_sn = a.groupby(['_sn', '_bk'])[num_c].sum().unstack().reindex(columns=per).fillna(0) if '_sn' in keys else None
    r2 = lambda arr: [_round(float(x), 2) for x in arr]
    for k, st in zip(out['_key'], out['stat']):
        S = SD[st]                                      # the chart shows the statistic that alarmed
        series[k] = {'p': [fmt_period(p, t['gran']) for p in per], 'v': [_nz(x) for x in S.loc[k].values],
                     'mu': _nz(S.loc[k, base_p].mean()), 'sd': _nz(S.loc[k, base_p].std()), 'rec': rec_n,
                     # per-period totals, for any range picked in the report
                     'num': r2(num.loc[k].values), 'den': r2(den.loc[k].values) if den is not None else None,
                     'tot': r2(tot_sn.loc[k[0]].values) if (st == 'share' and tot_sn is not None) else None,
                     'rnum': r2(rnum.loc[k].values), 'rden': r2(rden.loc[k].values) if rden is not None else None}
    return out, series


def _nz(x, nd=6):
    return None if x is None or (isinstance(x, float) and (math.isnan(x) or math.isinf(x))) or pd.isna(x) else _round(float(x), nd)


def score_window(agg, keys, m, u, t, cfg, rest=None):
    """Rolling: recent vs base window. Peers: the segment value vs the rest of its column, recent window.
    rate -> Fisher on flagged / not flagged; count -> Fisher on the segment's share of its column.
    Returns one row per key with the 2x2 table and p (q is added per family by the caller)."""
    num_c, den_c, n_c = _cols(m, u)
    if agg.empty:
        return pd.DataFrame()
    g = agg.groupby(keys + ['_bk'])[[c for c in {num_c, n_c, f"a{m['i']}", den_c or num_c}]].sum()
    R = g.xs('r', level='_bk') if 'r' in g.index.get_level_values('_bk') else None
    if R is None:
        return pd.DataFrame()
    if t['type'] == 'rolling':
        B = g.xs('b', level='_bk').reindex(R.index).fillna(0) if 'b' in g.index.get_level_values('_bk') else R * 0
    out = pd.DataFrame({'_key': list(R.index), 'n': R[n_c].values, 'amt': R[f"a{m['i']}"].values})
    if m['type'] == 'rate':
        a_, nr = R[num_c].values, R[den_c].values
        if t['type'] == 'rolling':
            c_, nb = B[num_c].values, B[den_c].values
        else:
            c_, nb = rest[num_c].reindex(R.index).values - a_, rest[den_c].reindex(R.index).values - nr
    else:                                              # count: share of the column total
        a_ = R[num_c].values
        colR = R[num_c].groupby(level='_sn').transform('sum').values
        if t['type'] == 'rolling':
            c_ = B[num_c].values
            colB = B[num_c].groupby(level='_sn').transform('sum').values if len(B) else c_ * 0
            nr, nb = colR, colB
        else:
            return pd.DataFrame()
    out['a'], out['b'] = a_, np.maximum(nr - a_, 0)
    out['c'], out['d'] = c_, np.maximum(nb - c_, 0)
    with np.errstate(divide='ignore', invalid='ignore'):
        out['value'] = np.where(nr > 0, a_ / np.where(nr > 0, nr, 1), np.nan)
        out['base'] = np.where(nb > 0, c_ / np.where(nb > 0, nb, 1), np.nan)
    gate = _gate(out['n'].values, out['amt'].values, cfg) & (out['a'].values >= cfg['min_flag'])
    out['tested'] = gate
    out['p'] = np.where(gate, fisher_greater(out['a'], out['b'], out['c'], out['d']), np.nan)
    out['or'] = odds_ratio(out['a'], out['b'], out['c'], out['d'])
    out['stat'] = 'share' if m['type'] == 'count' else 'rate'
    out['hits'] = out['a']
    return out


def _column_totals(A, m, u):
    """Recent-window totals of each segment column, on the index of every (column, value)."""
    cs = list(dict.fromkeys(c for c in _cols(m, u) if c))
    R = A[A['_bk'] == 'r']
    tot = R.groupby('_sn')[cs].sum()
    keys = pd.MultiIndex.from_frame(R[['_sn', '_sv']].drop_duplicates())
    out = tot.reindex(keys.get_level_values('_sn'))
    out.index = keys
    return out


def window_table(sub, m, u, t, alarm, A):
    """The 2x2 table of an alarm recomputed on `sub` (its segment's rows without some entities).
    Rolling rate: recent vs base. Peers rate: recent vs the alarm's own rest of the column (unchanged).
    Rolling count: the segment's share of its column, the column also losing the removed rows."""
    num_c, den_c, n_c = _cols(m, u)
    g = sub.groupby('_bk')[list(dict.fromkeys([num_c, n_c, f"a{m['i']}"] + ([den_c] if den_c else [])))].sum()
    R = g.loc['r'] if 'r' in g.index else pd.Series(0.0, index=g.columns)
    B = g.loc['b'] if 'b' in g.index else pd.Series(0.0, index=g.columns)
    if m['type'] == 'rate':
        a_, nr = R[num_c], R[den_c]
        if t['type'] == 'rolling':
            c_, nb = B[num_c], B[den_c]
        else:
            c_, nb = alarm['c'], alarm['c'] + alarm['d']
    else:
        orig = A[(A['_sn'] == alarm['_sn']) & (A['_sv'] == alarm['_sv'])].groupby('_bk')[num_c].sum()
        col = A[A['_sn'] == alarm['_sn']].groupby('_bk')[num_c].sum()
        a_, c_ = R[num_c], B[num_c]
        nr = col.get('r', 0) - orig.get('r', 0) + a_
        nb = col.get('b', 0) - orig.get('b', 0) + c_
    return {'a': a_, 'b': _max(nr - a_, 0), 'c': c_, 'd': _max(nb - c_, 0), 'n': R[n_c], 'amt': R[f"a{m['i']}"],
            'value': a_ / nr if nr > 0 else np.nan, 'base': c_ / nb if nb > 0 else np.nan}


def score_rank(daily, keys, m, t, as_of, cfg):
    """Rolling, sum / mean: daily totals (or means) of the recent days vs the base days, one-sided rank test."""
    if daily is None or daily.empty:
        return pd.DataFrame()
    i = m['i']
    r, b = _windows(t, as_of)
    rdays = pd.date_range(r[0], r[1]); bdays = pd.date_range(b[0], b[1])
    d = daily.copy(); d['_d'] = pd.to_datetime(d['_d'])
    rows = []
    for k, g in d.groupby(keys):
        k = k if isinstance(k, tuple) else (k,)
        s = g.set_index('_d')
        xs, ns = s[f'x{i}'], s[f'b{i}']
        if m['type'] == 'sum':
            xr, xb = xs.reindex(rdays).fillna(0).values, xs.reindex(bdays).fillna(0).values
        else:
            mean = (xs / ns.replace(0, np.nan))
            xr, xb = mean.reindex(rdays).dropna().values, mean.reindex(bdays).dropna().values
        n = ns.reindex(rdays).fillna(0).sum()
        amt = s[f'a{i}'].reindex(rdays).fillna(0).sum()
        tested = bool(_gate(np.array([n]), np.array([amt]), cfg)[0]) and len(xr) >= 3 and len(xb) >= 3
        p = mannwhitney_greater(xr, xb) if tested else np.nan
        rows.append({'_key': k, 'n': n, 'hits': n, 'amt': amt, 'value': float(np.mean(xr)) if len(xr) else np.nan,
                     'base': float(np.mean(xb)) if len(xb) else np.nan, 'tested': tested, 'p': p,
                     'or': np.nan, 'stat': m['type'], 'a': np.nan, 'b': np.nan, 'c': np.nan, 'd': np.nan})
    return pd.DataFrame(rows)


def add_impact(s, A, t, m, per):
    """impact = the segment's impact money in the scored period (calendar) or recent window;
    impact_excess = the money above normal on the metric's rows: rate -> money on flagged rows minus what the
    base share of flagged money predicts; count / sum / mean -> money on its rows minus the base level."""
    if s.empty:
        return s
    i, rate = m['i'], m['type'] == 'rate'
    cs = ['imp', f'ib{i}'] + ([f'if{i}'] if rate else [])
    keys = list(zip(s['_sn'], s['_sv']))
    if t['type'] == 'calendar':
        base_p = per[:-t['recent']]
        g = A[A['_bk'].isin(per)].groupby(['_sn', '_sv', '_bk'])[cs].sum()
        R = g.reindex(pd.MultiIndex.from_tuples([(a, b, p) for (a, b), p in zip(keys, s['period'])])).fillna(0)
        B = A[A['_bk'].isin(base_p)].groupby(['_sn', '_sv'])[cs].sum().reindex(pd.MultiIndex.from_tuples(keys)).fillna(0)
        lvl = 1.0 / _max(len(base_p), 1)
    else:
        g = A.groupby(['_sn', '_sv', '_bk'])[cs].sum()
        idx = pd.MultiIndex.from_tuples(keys)
        R = g.xs('r', level='_bk').reindex(idx).fillna(0) if 'r' in g.index.get_level_values('_bk') else pd.DataFrame(0.0, index=idx, columns=cs)
        if t['type'] == 'rolling':
            B = g.xs('b', level='_bk').reindex(idx).fillna(0) if 'b' in g.index.get_level_values('_bk') else R * 0
            lvl = t['recent_days'] / (t['base_days'][1] - t['base_days'][0] + 1)
        else:                                             # peers: the rest of the column, same window
            col = A[A['_bk'] == 'r'].groupby('_sn')[cs].sum()
            B = pd.DataFrame(col.reindex([k[0] for k in keys]).values, index=idx, columns=cs).fillna(0) - R.values
            lvl = None
    imp_r = R['imp'].values
    if rate:
        with np.errstate(divide='ignore', invalid='ignore'):
            share_b = np.where(B['imp'].values > 0, B[f'if{i}'].values / np.where(B['imp'].values > 0, B['imp'].values, 1), 0.0)
        exc = R[f'if{i}'].values - imp_r * share_b
    elif lvl is None:
        exc = np.full(len(s), np.nan)
    else:
        exc = R[f'ib{i}'].values - B[f'ib{i}'].values * lvl
    s = s.copy()
    s['impact'], s['impact_excess'] = imp_r, exc
    return s


def _finish_window(df, cfg, family_cols):
    """q per family, fires, strength."""
    if df.empty:
        return df
    df = df.copy()
    df['q'] = np.nan
    for _, idx in df[df['tested']].groupby(family_cols).groups.items():
        df.loc[idx, 'q'] = bh_qvalues(df.loc[idx, 'p'].values)
    is_fisher = df['stat'].isin(['rate', 'share'])
    up = df['tested'] & (df['q'] <= cfg['q']) & (df['value'] > df['base']) & (~is_fisher | (df['or'] >= cfg['or_min']))
    df['fires'] = up & (df['hits'] >= cfg['min_hits'])
    df['few_hits'] = up & (df['hits'] < cfg['min_hits'])
    df['z'] = [z_of_p(p) if pd.notna(p) else np.nan for p in df['p']]
    df['strength'] = df['z'].fillna(-99)
    return df


# ============================================================================
# concentration
# ============================================================================
def entity_excess(ent_agg, alarm, m, t, per_rec, per_base, peer_rate=None):
    """Per entity value: its recent numerator, what was expected, and its share of the excess."""
    num_c, den_c, _ = _cols(m, 'rows')
    e = ent_agg[(ent_agg['_sn'] == alarm['_sn']) & (ent_agg['_sv'] == alarm['_sv'])]
    if e.empty:
        return None
    cols = [num_c] + ([den_c] if den_c else [])
    if t['type'] == 'calendar':
        R = e[e['_bk'].isin(per_rec)].groupby('_ev')[cols].sum()
        B = e[e['_bk'].isin(per_base)].groupby('_ev')[cols].sum()
        n_b = _max(len(per_base), 1)
    else:
        R = e[e['_bk'] == 'r'].groupby('_ev')[cols].sum()
        B = e[e['_bk'] == 'b'].groupby('_ev')[cols].sum()
        n_b = None
    idx = R.index.union(B.index)
    R, B = R.reindex(idx).fillna(0), B.reindex(idx).fillna(0)
    if t['type'] == 'peers':
        exp = R[den_c] * peer_rate if den_c else R[num_c] * 0
    elif m['type'] == 'rate':
        scale = R[den_c].sum() / B[den_c].sum() if B[den_c].sum() > 0 else 0.0
        exp = B[num_c] * scale
    elif t['type'] == 'calendar':
        exp = B[num_c] / n_b
    else:
        rb = t['recent_days'] / (t['base_days'][1] - t['base_days'][0] + 1)
        exp = B[num_c] * rb
    out = pd.DataFrame({'recent': R[num_c], 'expected': exp})
    out['excess'] = out['recent'] - out['expected']
    return out.sort_values('excess', ascending=False)


def net_rise(ex):
    """The segment's rise = actual - expected, summed over all its entities (those that went down offset it).
    One entity can hold more than the whole rise: without it the segment would be below normal."""
    return float(ex['excess'].sum()) if ex is not None and len(ex) else 0.0


def pick_few(ex, cfg):
    """Smallest group of top entities (<= conc_max, each with >= conc_min_events recent events) holding
    >= conc_share of the segment's net rise."""
    if ex is None or ex.empty or ex['excess'].sum() <= 0:
        return None
    gross = net_rise(ex)
    top = ex[(ex.index != '(null)') & (ex['excess'] > 0) & (ex['recent'] >= cfg['conc_min_events'])]
    if top.empty:
        return None
    cum = top['excess'].cumsum() / gross
    hit = cum[cum >= cfg['conc_share'] - 1e-12]
    if hit.empty:
        return None
    k = list(cum.index).index(hit.index[0]) + 1
    if k > cfg['conc_max']:
        return None
    return {'ids': list(top.index[:k]), 'share': float(cum.iloc[k - 1]), 'total': gross}


# ============================================================================
# report
# ============================================================================
def _mask(x, on):
    return 'e_' + hashlib.sha1(str(x).encode()).hexdigest()[:8] if on else x


def render_html(payload):
    data = json.dumps(payload, default=str, allow_nan=False).replace('</', '<\\/')
    return _HTML.replace('__TITLE__', _esc(payload['meta']['title'])).replace('__DATA__', data)


def _esc(s):
    return str(s).replace('&', '&amp;').replace('<', '&lt;').replace('>', '&gt;')


def _clean_json(o):
    if isinstance(o, dict):
        return {str(k): _clean_json(v) for k, v in o.items()}
    if isinstance(o, (list, tuple)):
        return [_clean_json(v) for v in o]
    if isinstance(o, (np.integer,)):
        return int(o)
    if isinstance(o, (np.floating, float)):
        return None if (math.isnan(o) or math.isinf(o)) else float(o)
    if isinstance(o, (np.bool_,)):
        return bool(o)
    if isinstance(o, pd.Timestamp):
        return o.strftime('%Y-%m-%d')
    return o


# ============================================================================
# main
# ============================================================================
def run_segment_monitor(config, spark=None, sql_var=None, replace_sql_var=None, dry_run=False,
                        stop_on_error=True, log=print):
    """
    config          CONFIG dict (see EXAMPLE_CONFIG and the module docstring)
    dry_run         True = print the plan and the data SQL, run nothing
    stop_on_error   True = stop at the first failed step; False = skip it (concentration / drill-down only)
    spark, sql_var, replace_sql_var   default to sachGiaoKhoa
    Returns a dict: ok, out_path, as_of, alarms (DataFrame), scored (DataFrame of every test), failed.
    """
    t0 = time.time()
    cfg, metrics, tfs, segs = check_config(config)
    ents = list(config.get('entities') or [])
    as_of = _as_of(config, cfg)
    title = config.get('title') or 'Segment monitor'
    out_path = config.get('out_path') or 'segment_monitor.html'
    result = {'ok': False, 'out_path': out_path, 'as_of': as_of.strftime('%Y-%m-%d'), 'alarms': None,
              'scored': None, 'failed': [], 'title': title, 'kind': 'segment'}
    if spark is None or (sql_var and replace_sql_var is None):
        import sachGiaoKhoa as sgk
        spark = spark if spark is not None else sgk.SPARK
        replace_sql_var = replace_sql_var or sgk.replace_sql_var
    q = config['data']
    if sql_var and isinstance(q, str):
        q = replace_sql_var(q, sql_var)

    starts = []
    for t in tfs:
        if t['type'] == 'calendar':
            starts.append(complete_periods(as_of, t['gran'], t['history'] + t['recent'])[0])
        else:
            r, b = _windows(t, as_of)
            starts.append(b[0] if b is not None else r[0])
    start = _min(starts)
    plan = []
    for t in tfs:
        plan.append(('aggregate', t))
        if t['type'] == 'peers' or t['type'] == 'rolling':
            if t['type'] == 'rolling' and any(m['type'] in ('sum', 'mean') for m in metrics):
                plan.append(('daily', t))
    post = []
    for t in tfs:
        for e in ents:
            post.append(('entities ' + e, t))
        if ents:
            post.append(('without', t))
        if cfg['drill'] and len(segs) > 1:
            post.append(('drill', t))
    cb = config.get('combos')
    if cb:
        ct = combo_tf(cb)
        post.append(('search', ct))
        for e in ents:
            post.append(('entities ' + e, ct))
    steps = plan + post
    n_steps = len(steps)
    lab = lambda kind, t: f"{kind} / {t['name']}"
    log(f"segment_monitor: as of {as_of:%Y-%m-%d}, data from {start:%Y-%m-%d}; {len(segs)} segment column(s), "
        f"{len(metrics)} metric(s), {len(tfs)} timeframe(s), {len(ents)} entity column(s); {n_steps} Spark steps")
    if dry_run:
        log('\n--- data ---')
        log(q.rstrip() if isinstance(q, str) else f"(a Spark DataFrame: {type(q).__name__})")
        log(f"    date {config['date_col']}; segments {', '.join(s['name'] for s in segs)}; entities {', '.join(ents) or '-'}")
        for m in metrics:
            log(f"    metric {m['name']}: {m['type']}" + (f", flag {m['flag']}" if m.get('flag') else '') +
                (f", base {m['base']}" if m.get('base') else '') + (f", col {m['col']}" if m.get('col') else '') +
                f", units {', '.join(m['units'])}" + (f", min_mature {m['min_mature']}" if m.get('min_mature') else ''))
        for t in tfs:
            if t['type'] == 'calendar':
                per = complete_periods(as_of, t['gran'], t['history'] + t['recent'])
                log(f"    timeframe {t['name']}: z-score, last {t['recent']} of {len(per)} periods "
                    f"({fmt_period(per[0], t['gran'])} .. {fmt_period(per[-1], t['gran'])})")
            else:
                r, b = _windows(t, as_of)
                log(f"    timeframe {t['name']}: recent {r[0]:%Y-%m-%d}..{r[1]:%Y-%m-%d}" +
                    (f" vs base {b[0]:%Y-%m-%d}..{b[1]:%Y-%m-%d}" if b is not None else ' vs the rest of the column'))
        if cb:
            r_, b_ = _windows(combo_tf(cb), as_of)
            log(f"    combinations of up to {cb.get('max_depth', 3)} of {', '.join(cb['cols'])}: recent {r_[0]:%Y-%m-%d}..{r_[1]:%Y-%m-%d} "
                f"vs base {b_[0]:%Y-%m-%d}..{b_[1]:%Y-%m-%d}, ranked by money above normal")
        if config.get('impact'):
            im = config['impact']
            log(f"    impact: sum of {im['col']}" + (f" where {im['where']}" if im.get('where') else ''))
        log('\nPlan:')
        for k, s in enumerate(steps, 1):
            log(f"  {k:>3}. {lab(*s)}")
        log(f"\nDry run: nothing was run. The report would be written to {out_path}")
        result.update(ok=True, dry_run=True, plan=[lab(*s) for s in steps])
        return result

    def fail(k, kind, t, e, essential):
        msg = str(e).strip()
        first = msg.splitlines()[0][:500] if msg else type(e).__name__
        if stop_on_error or essential:
            rest = [lab(*s) for s in steps[k:k + 10]]
            log(f"\nFAILED at step {k}/{n_steps}: {lab(kind, t)}: {first}")
            log(f"  not run: {', '.join(rest + (['...'] if n_steps - k > 10 else [])) or '-'}")
            result.update(failed_step=k, failed_at=lab(kind, t), error=msg)
            try:
                wide.unpersist()
            except Exception:
                pass
            return True
        result['failed'].append(f"{lab(kind, t)}: {first[:200]}")
        log(f"  {k:>3}/{n_steps} {lab(kind, t)}: FAILED, skipped ({first[:200]})")
        return False

    # ---- 1. aggregate ----
    log('\n[1/4] aggregate in Spark')
    try:
        sdf = spark.sql(q) if isinstance(q, str) else q
        wide = _wide(sdf, config, metrics, segs, ents, start, as_of).cache()     # read the data once, reuse it
        st = time.time()
        n_rows = wide.count()
        log(f"  data read and cached: {n_rows:,} rows from {start:%Y-%m-%d} to {as_of:%Y-%m-%d} ({time.time() - st:.1f}s)")
    except Exception as e:
        fail(1, 'aggregate', tfs[0], e, True)
        return result
    aggs, dailies = {}, {}
    for k, (kind, t) in enumerate(plan, 1):
        st = time.time()
        try:
            if kind == 'aggregate':
                aggs[t['name']] = spark_main(wide, segs, metrics, t, as_of)
                n = len(aggs[t['name']])
            else:
                dailies[t['name']] = spark_daily(wide, segs, metrics, t, as_of)
                n = len(dailies[t['name']])
        except Exception as e:
            fail(k, kind, t, e, True)
            return result
        log(f"  {k:>3}/{n_steps} {lab(kind, t)}: {n:,} rows ({time.time() - st:.1f}s)")

    # ---- 2. score ----
    log('\n[2/4] score (increases only)')
    scored, series, periods = [], {}, {}
    for t in tfs:
        A = aggs[t['name']]
        for m in metrics:
            for u in m['units']:
                if t['type'] == 'calendar':
                    per = calendar_periods(A, m, t, as_of)
                    periods[(t['name'], m['name'])] = per
                    s, ser = score_calendar(A, ['_sn', '_sv'], m, u, t, per, cfg)
                    if not s.empty:
                        s['test'] = 'z'
                    for key, v in ser.items():
                        series[f"{t['name']}|{m['name']}|{u}|{key[0]}|{key[1]}"] = v
                else:
                    if m['type'] in ('sum', 'mean'):
                        if t['type'] == 'peers':
                            continue
                        s = score_rank(dailies.get(t['name']), ['_sn', '_sv'], m, t, as_of, cfg)
                        if not s.empty:
                            s['test'] = 'rank'
                    else:
                        if t['type'] == 'peers' and (u != 'rows' or m['type'] == 'count'):
                            continue                  # peers: rows only (distinct units don't subtract)
                        if t['type'] == 'rolling' and m['type'] == 'count' and u != 'rows':
                            continue
                        if t['type'] == 'rolling' and m['type'] == 'rate' and m.get('min_mature'):
                            i = m['i']
                            rr = A[(A['_bk'] == 'r') & (A['_sn'] == A['_sn'].iloc[0])][[f'b{i}', f'w{i}']].sum()
                            if rr[f'w{i}'] == 0 or rr[f'b{i}'] / rr[f'w{i}'] < m['min_mature']:
                                log(f"      {m['name']} / {t['name']}: recent window not mature on {as_of:%Y-%m-%d} "
                                    f"(< {m['min_mature']:.0%} observable), not tested")
                                continue
                        rest = _column_totals(A, m, u) if t['type'] == 'peers' else None
                        s = score_window(A, ['_sn', '_sv'], m, u, t, cfg, rest)
                        if not s.empty:
                            s['test'] = 'fisher'
                    if not s.empty:
                        s = _finish_window(s, cfg, ['stat'])
                if s is None or s.empty:
                    continue
                s['timeframe'], s['tf_type'], s['metric'], s['mtype'], s['unit'] = t['name'], t['type'], m['name'], m['type'], u
                s['_sn'] = [k[0] for k in s['_key']]
                s['_sv'] = [k[1] for k in s['_key']]
                s = add_impact(s, A, t, m, periods.get((t['name'], m['name'])))
                scored.append(s.drop(columns=['_key']))
    if not scored:
        log('Nothing could be tested (too little data or history for these settings).')
        result['error'] = 'nothing tested'
        wide.unpersist()
        return result
    sc = pd.concat(scored, ignore_index=True)
    for c in ('lag', 'period', 'sd', 'n_base', 'num', 'den', 'a', 'b', 'c', 'd', 'q', 'p', 'or', 'impact', 'impact_excess', 'hits'):
        if c not in sc.columns:
            sc[c] = np.nan
    sc['fires'] = sc['fires'].fillna(False).astype(bool)
    sc['few_hits'] = (sc['few_hits'].fillna(False).astype(bool) if 'few_hits' in sc.columns else False) & ~sc['fires']
    sc = sc.sort_values(['fires', 'strength', 'timeframe', 'metric', 'unit', '_sn', '_sv'],
                        ascending=[False, False, True, True, True, True, True], kind='mergesort').reset_index(drop=True)
    al = sc[sc['fires']].copy()
    al['akey'] = al['timeframe'] + '|' + al['metric'] + '|' + al['unit'] + '|' + al['_sn'] + '|' + al['_sv']
    nfh = int(sc['few_hits'].sum())
    log(f"  {len(sc):,} tests; {len(al):,} alarm(s)" +
        (f" ({', '.join(f'{n} {k}' for k, n in al['timeframe'].value_counts().items())})" if len(al) else '') +
        (f"; {nfh} more with fewer than {cfg['min_hits']} hits (not alarms)" if nfh else ''))

    # ---- 3. concentration + drill-down ----
    log('\n[3/4] concentration (without the top entities) and drill-down')
    top = al.head(cfg['max_alarms'])
    if len(al) > len(top):
        log(f"  only the strongest {len(top)} of {len(al)} alarms are analysed (max_alarms)")
    conc, drills, without, wk_ent, raw_few = {}, {}, {}, {}, {}
    mby = {m['name']: m for m in metrics}
    k = len(plan)
    for t in tfs:
        ta = top[top['timeframe'] == t['name']]
        ent_aggs = {}
        for e in ents:
            k += 1
            if ta.empty:
                log(f"  {k:>3}/{n_steps} {lab('entities ' + e, t)}: no alarm, skipped")
                continue
            st = time.time()
            try:
                ent_aggs[e] = spark_entities(wide, segs, metrics, t, as_of, e, ta)
                log(f"  {k:>3}/{n_steps} {lab('entities ' + e, t)}: {len(ent_aggs[e]):,} rows ({time.time() - st:.1f}s)")
            except Exception as ex:
                if fail(k, 'entities ' + e, t, ex, False):
                    return result
        variants = []
        for _, a in ta.iterrows():
            m = mby[a['metric']]
            per = periods.get((t['name'], m['name']))
            if t['type'] == 'calendar':
                p_rec = [a['period']]
                p_base = per[:-t['recent']]
            else:
                p_rec = p_base = None
            peer_rate = None
            if t['type'] == 'peers':
                peer_rate = a['c'] / (a['c'] + a['d']) if (a['c'] + a['d']) > 0 else 0.0
            info = {}
            for e in ents:
                if e not in ent_aggs:
                    continue
                ex = entity_excess(ent_aggs[e], a, m, t, p_rec, p_base, peer_rate)
                few = pick_few(ex, cfg)
                lst = []
                if ex is not None and ex['excess'].sum() > 0:
                    tot = net_rise(ex)
                    for ev, r in ex.head(cfg['conc_list']).iterrows():
                        lst.append({'id': _mask(ev, cfg['mask_entities']), 'recent': _nz(r['recent'], 2),
                                    'expected': _nz(r['expected'], 2), 'excess': _nz(r['excess'], 2),
                                    'share': _nz(r['excess'] / tot, 4)})
                info[e] = {'top': lst, 'few': None}
                if t['type'] == 'calendar':
                    wk_ent.setdefault(a['akey'], {})[e] = week_entities(ent_aggs[e], a, m, per, cfg)
                if few:
                    vid = f"{a['akey']}|{e}"
                    info[e]['few'] = {'ids': [_mask(x, cfg['mask_entities']) for x in few['ids']],
                                      'share': _round(few['share'], 4), 'vid': vid}
                    variants += [{'_vid': vid, '_sn': a['_sn'], '_sv': a['_sv'], 'ent': e, '_ev': x} for x in few['ids']]
                    raw_few[(a['akey'], e)] = list(few['ids'])
            conc[a['akey']] = info
        if ents:
            k += 1
            if variants:
                st = time.time()
                try:
                    V = pd.DataFrame(variants)
                    wa, wd = spark_without(wide, segs, metrics, t, as_of, V, ents)
                    without[t['name']] = (wa, wd, V)
                    log(f"  {k:>3}/{n_steps} {lab('without', t)}: {V['_vid'].nunique()} variant(s) ({time.time() - st:.1f}s)")
                except Exception as ex:
                    if fail(k, 'without', t, ex, False):
                        return result
            else:
                log(f"  {k:>3}/{n_steps} {lab('without', t)}: no alarm concentrated in <= {cfg['conc_max']} entities")
        if cfg['drill'] and len(segs) > 1:
            k += 1
            if ta.empty:
                log(f"  {k:>3}/{n_steps} {lab('drill', t)}: no alarm, skipped")
            else:
                st = time.time()
                try:
                    drills[t['name']] = spark_drill(wide, segs, metrics, t, as_of, ta)
                    log(f"  {k:>3}/{n_steps} {lab('drill', t)}: {len(drills[t['name']]):,} rows ({time.time() - st:.1f}s)")
                except Exception as ex:
                    if fail(k, 'drill', t, ex, False):
                        return result

    # rerun the tests without the entities, and label
    labels, wo_res, wo_series = {}, {}, {}
    for t in tfs:
        if t['name'] not in without:
            continue
        wa, wd, V = without[t['name']]
        A = aggs[t['name']]
        for vid in V['_vid'].unique():
            akey = vid.rsplit('|', 1)[0]
            a = al[al['akey'] == akey].iloc[0]
            m, u = mby[a['metric']], a['unit']
            sub = wa[wa['_vid'] == vid].copy()
            sub['_sn'], sub['_sv'] = a['_sn'], a['_sv']
            if t['type'] == 'calendar':
                per = periods[(t['name'], m['name'])]
                zz, ser = _z_at(sub, m, u, per, per[:-t['recent']], a['period'], a['stat'], cfg, A, a)
                wo_series[vid] = {'v': ser}
                hc = _cols(m, u)[2] if m['type'] in ('sum', 'mean') else _cols(m, u)[0]
                hits_wo = sub[sub['_bk'] == a['period']][hc].sum()
                wo_res[vid] = {'z': _nz(zz, 2), 'fires': bool(zz is not None and zz > cfg['z'] and hits_wo >= cfg['min_hits'])}
            elif t['type'] == 'rolling' and m['type'] in ('sum', 'mean'):
                dd = wd[wd['_vid'] == vid].copy() if wd is not None else pd.DataFrame()
                if dd.empty:
                    wo_res[vid] = {'fires': False}
                    continue
                dd['_sn'], dd['_sv'] = a['_sn'], a['_sv']
                r0 = score_rank(dd, ['_sn', '_sv'], m, t, as_of, cfg).iloc[0]
                fam = sc[(sc['timeframe'] == t['name']) & (sc['metric'] == a['metric']) & (sc['unit'] == u) &
                         (sc['stat'] == a['stat']) & sc['tested']]['p'].values
                q = _q_in_family(r0['p'], fam, a['p']) if r0['tested'] else np.nan
                ok = bool(r0['tested']) and pd.notna(q) and q <= cfg['q'] and r0['value'] > r0['base'] and r0['hits'] >= cfg['min_hits']
                wo_res[vid] = {'p': _nz(r0['p'], 8), 'q': _nz(q, 6), 'value': _nz(r0['value']), 'base': _nz(r0['base']),
                               'fires': bool(ok)}
            else:
                w = window_table(sub, m, u, t, a, A)
                tested = bool(_gate(np.array([w['n']]), np.array([w['amt']]), cfg)[0]) and w['a'] >= cfg['min_flag']
                p = float(fisher_greater([w['a']], [w['b']], [w['c']], [w['d']])[0]) if tested else np.nan
                orr = float(odds_ratio(w['a'], w['b'], w['c'], w['d']))
                fam = sc[(sc['timeframe'] == t['name']) & (sc['metric'] == a['metric']) & (sc['unit'] == u) &
                         (sc['stat'] == a['stat']) & sc['tested']]['p'].values
                q = _q_in_family(p, fam, a['p']) if tested else np.nan
                ok = tested and pd.notna(q) and q <= cfg['q'] and orr >= cfg['or_min'] and w['value'] > w['base'] and w['a'] >= cfg['min_hits']
                wo_res[vid] = {'p': _nz(p, 8), 'q': _nz(q, 6), 'or': _nz(orr, 3), 'value': _nz(w['value']),
                               'base': _nz(w['base']), 'a': _nz(w['a'], 2), 'n': _nz(w['n'], 2), 'fires': bool(ok)}
    for akey, info in conc.items():
        best = None
        for e, d in info.items():
            if d['few'] and d['few']['vid'] in wo_res:
                d['without'] = wo_res[d['few']['vid']]
                if not d['without']['fires']:
                    cand = (len(d['few']['ids']), -d['few']['share'], e)
                    best = cand if best is None or cand < best else best
        labels[akey] = ('few', best[2]) if best else ('broad', None)
    al['label'] = [labels.get(k, ('broad', None))[0] if k in conc else 'not checked' for k in al['akey']]
    al['driven_by'] = [labels.get(k, (None, None))[1] for k in al['akey']]
    al['entities'] = [', '.join(conc[k][labels[k][1]]['few']['ids']) if k in labels and labels[k][1] else ''
                      for k in al['akey']]
    log(f"  labels: {(al['label'] == 'broad').sum()} broad, {(al['label'] == 'few').sum()} driven by few" +
        (f", {(al['label'] == 'not checked').sum()} not checked" if (al['label'] == 'not checked').any() else ''))

    # drill-down tables
    drill_out, wk_drill = {}, {}
    for t in tfs:
        D = drills.get(t['name'])
        if D is None or D.empty:
            continue
        ta = top[top['timeframe'] == t['name']]
        for _, a in ta.iterrows():
            m, u = mby[a['metric']], a['unit']
            sub = D[(D['_psn'] == a['_sn']) & (D['_psv'] == a['_sv'])]
            if sub.empty:
                continue
            tabs = {}
            wk = {}
            for csn, g in sub.groupby('_sn'):
                rows = _drill_rows(g, m, u, t, a, periods.get((t['name'], m['name'])), cfg)
                if rows:
                    tabs[csn] = rows
                if t['type'] == 'calendar':
                    wk[csn] = week_drill(g, m, u, periods[(t['name'], m['name'])], cfg)
            if tabs:
                drill_out[a['akey']] = tabs
            if wk:
                wk_drill[a['akey']] = wk

    # combinations
    combo_recs, cs_all = [], None
    if cb:
        ct = combo_tf(cb)
        k += 1
        st = time.time()
        C = None
        try:
            C = spark_combos(wide, cb, metrics, as_of, cfg)
        except Exception as ex:
            if fail(k, 'search', ct, ex, False):
                return result
        if C is not None:
            cs_all = score_combos(C, cb, metrics, cfg)
            if len(cs_all):
                sh = cs_all[cs_all['shown']].copy()
                sh['_lab'] = sh['combo'].map(combo_label)
                sh = sh.sort_values(['impact_excess', '_lab', 'metric'], ascending=[False, True, True], kind='mergesort')
                ups = sh.groupby('_lab')['metric'].apply(list).to_dict()
                shown = sh.drop_duplicates('_lab').head(cb.get('top', 50)).reset_index(drop=True)   # one per combination
                shown['metrics_up'] = shown['_lab'].map(ups)
            else:
                shown = pd.DataFrame()
            log(f"  {k:>3}/{n_steps} {lab('search', ct)}: {len(C[C['_bk'] == 'r']):,} combinations with >= {cfg['combo_min_rows']} rows, "
                f"{int(cs_all['fires'].sum()) if len(cs_all) else 0} significant, {len(shown)} shown ({time.time() - st:.1f}s)")
            mby2 = {m['name']: m for m in metrics}
            cconc = [{} for _ in range(len(shown))]
            for e in ents:
                k += 1
                if shown.empty:
                    log(f"  {k:>3}/{n_steps} {lab('entities ' + e, ct)}: nothing to check")
                    continue
                st = time.time()
                try:
                    E = spark_combo_entities(wide, cb, metrics, as_of, e, shown)
                except Exception as ex:
                    if fail(k, 'entities ' + e, ct, ex, False):
                        return result
                    continue
                log(f"  {k:>3}/{n_steps} {lab('entities ' + e, ct)}: {len(E):,} rows ({time.time() - st:.1f}s)")
                for cid, row in shown.iterrows():
                    m = mby2[row['metric']]
                    fam = cs_all[(cs_all['metric'] == row['metric']) & cs_all['tested']]['p'].values
                    cc = combo_concentration(E[E['_cid'] == cid], row, m, cfg, fam)
                    ex_, tot = cc['ex'], net_rise(cc['ex'])
                    top_ = [{'id': _mask(ev, cfg['mask_entities']), 'recent': _nz(r['recent'], 2), 'expected': _nz(r['expected'], 2),
                             'excess': _nz(r['excess'], 2), 'share': _nz(r['excess'] / tot, 4) if tot > 0 else None}
                            for ev, r in ex_.head(cfg['conc_list']).iterrows()] if tot > 0 else []
                    d = {'top': top_, 'few': None}
                    if cc['few']:
                        raw_few[(f"combo|{row['metric']}|{combo_label(row['combo'])}", e)] = list(cc['few']['ids'])
                        d['few'] = {'ids': [_mask(x, cfg['mask_entities']) for x in cc['few']['ids']],
                                    'share': _round(cc['few']['share'], 4), 'vid': None}
                        d['without'] = cc['without']
                    cconc[cid][e] = d
            for cid, row in shown.iterrows():
                info = cconc[cid]
                best = None
                for e, d in info.items():
                    if d['few'] and d.get('without') and not d['without']['fires']:
                        cand = (len(d['few']['ids']), -d['few']['share'], e)
                        best = cand if best is None or cand < best else best
                lab_ = combo_label(row['combo'])
                akey = f"combo|{row['metric']}|{lab_}"
                raw_few[('pairs', akey)] = list(row['combo'])
                same = cs_all[cs_all['combo'].map(lambda x: x == row['combo'])]
                combo_recs.append({
                    'akey': akey, 'timeframe': ct['name'], 'tf_type': 'combo', 'metric': row['metric'],
                    'mtype': row['mtype'], 'unit': 'rows', 'stat': row['stat'], 'test': 'fisher',
                    'label': ('few' if best else 'broad') if ents else 'not checked', 'driven_by': best[2] if best else None,
                    'entities': ', '.join(info[best[2]]['few']['ids']) if best else '',
                    'seg': 'combination', 'val': lab_, 'title': lab_, 'depth': int(row['depth']),
                    'value': row['value'], 'base': row['base'], 'z': row['z'], 'p': row['p'], 'q': row['q'], 'or': row['or'],
                    'n': row['n'], 'a': row['a'], 'b': row['b'], 'c': row['c'], 'd': row['d'], 'rows': row['rows'],
                    'impact': row['impact'], 'impact_excess': row['impact_excess'], 'conc': info or None,
                    'metrics_up': row['metrics_up'],
                    'hidden_below': sorted({combo_label(x) for x in cs_all[cs_all['explained_by'] == lab_]['combo']}),
                    'all_metrics': [{'metric': r_['metric'], 'stat': r_['stat'], 'mtype': r_['mtype'], 'value': r_['value'],
                                     'base': r_['base'], 'q': r_['q'], 'or': r_['or'], 'fires': bool(r_['fires']),
                                     'impact_excess': r_['impact_excess'], 'tested': bool(r_['tested'])}
                                    for _, r_ in same.iterrows()]})
            log(f"  combinations: {_sum(r['label'] == 'broad' for r in combo_recs)} broad, "
                f"{_sum(r['label'] == 'few' for r in combo_recs)} driven by few")

    # ---- 4. report ----
    log('\n[4/4] write report')
    cols_out = ['timeframe', 'tf_type', 'metric', 'mtype', 'unit', 'stat', '_sn', '_sv', 'period', 'lag', 'value', 'base',
                'z', 'p', 'q', 'or', 'n', 'hits', 'amt', 'num', 'den', 'a', 'b', 'c', 'd', 'n_base', 'impact', 'impact_excess',
                'test', 'label', 'driven_by', 'entities', 'akey']
    alarms = al[cols_out].rename(columns={'_sn': 'segment', '_sv': 'value_of_segment'})
    alarms['period'] = [fmt_period(p, t_) if isinstance(p, pd.Timestamp) else None
                        for p, t_ in zip(alarms['period'], [_gran_of(tfs, n) for n in alarms['timeframe']])]
    scored_out = sc.drop(columns=[c for c in ('fires',) if c not in sc.columns]).rename(columns={'_sn': 'segment', '_sv': 'value_of_segment'})
    payload = {
        'meta': {'title': title, 'as_of': as_of.strftime('%Y-%m-%d'), 'start': start.strftime('%Y-%m-%d'),
                 'generated': pd.Timestamp.now(tz=cfg['tz']).strftime('%Y-%m-%d %H:%M'),
                 'n_tests': int(len(sc)), 'n_alarms': int(len(al)), 'failed': result['failed'],
                 'cfg': {k: cfg[k] for k in ('z', 'q', 'or_min', 'min_n', 'min_amt', 'min_flag', 'min_base', 'min_hits',
                                             'conc_share', 'conc_max', 'conc_min_events', 'conc_list')},
                 'segments': [s['name'] for s in segs], 'entities': ents,
                 'metrics': [{'name': m['name'], 'type': m['type'], 'units': m['units']} for m in metrics],
                 'timeframes': [{'name': t['name'], 'type': t['type'],
                                 'desc': _tf_desc(t, as_of)} for t in tfs],
                 'impact': ({'label': config['impact'].get('label') or config['impact']['col']} if config.get('impact') else None),
                 'min_impact': cfg['min_impact'],
                 'combos': ({'name': combo_tf(cb)['name'], 'cols': cb['cols'], 'depth': cb.get('max_depth', 3),
                             'desc': 'Fisher: {0[0]:%d %b}–{0[1]:%d %b} vs {1[0]:%d %b}–{1[1]:%d %b %Y}'.format(*_windows(combo_tf(cb), as_of)),
                             'n': len(combo_recs),
                             'explained': cfg['combo_explained']} if cb else None)},
        'alarms': [],
        'combos': combo_recs,
        'few_hits': [{'seg': r_['_sn'], 'val': r_['_sv'], 'metric': r_['metric'], 'unit': r_['unit'], 'stat': r_['stat'],
                      'mtype': r_['mtype'], 'timeframe': r_['timeframe'],
                      'period': fmt_period(r_['period'], _gran_of(tfs, r_['timeframe'])) if isinstance(r_['period'], pd.Timestamp) else None,
                      'value': r_['value'], 'base': r_['base'], 'hits': r_['hits'], 'z': r_['z'], 'q': r_['q'], 'test': r_['test']}
                     for _, r_ in sc[sc['few_hits']].head(200).iterrows()],
        'few_hits_combos': ([{'val': combo_label(r_['combo']), 'metric': r_['metric'], 'stat': r_['stat'], 'mtype': r_['mtype'],
                              'value': r_['value'], 'base': r_['base'], 'hits': r_['a'], 'q': r_['q']}
                             for _, r_ in cs_all[cs_all['few_hits'] & ~cs_all['fires']].sort_values('impact_excess', ascending=False).head(100).iterrows()]
                            if cs_all is not None and len(cs_all) else []),
    }
    for _, a in al.iterrows():
        rec = {k: a[k] for k in ('akey', 'timeframe', 'tf_type', 'metric', 'mtype', 'unit', 'stat', 'test', 'label',
                                 'driven_by', 'entities', 'lag', 'value', 'base', 'z', 'p', 'q', 'or', 'n', 'amt',
                                 'num', 'den', 'a', 'b', 'c', 'd', 'n_base', 'impact', 'impact_excess')}
        same = sc[(sc['timeframe'] == a['timeframe']) & (sc['_sn'] == a['_sn']) & (sc['_sv'] == a['_sv'])]
        rec['all_metrics'] = [{'metric': r_['metric'], 'unit': r_['unit'], 'stat': r_['stat'], 'mtype': r_['mtype'],
                               'period': fmt_period(r_['period'], _gran_of(tfs, a['timeframe'])) if isinstance(r_['period'], pd.Timestamp) else None,
                               'value': r_['value'], 'base': r_['base'], 'z': r_['z'], 'q': r_['q'], 'test': r_['test'],
                               'fires': bool(r_['fires']), 'impact_excess': r_['impact_excess']} for _, r_ in same.iterrows()]
        rec['seg'], rec['val'] = a['_sn'], a['_sv']
        rec['period'] = fmt_period(a['period'], _gran_of(tfs, a['timeframe'])) if isinstance(a['period'], pd.Timestamp) else None
        rec['series'] = series.get(a['akey'])
        rec['conc'] = conc.get(a['akey'])
        if rec['conc']:
            for e, d in rec['conc'].items():
                if d.get('few') and d['few']['vid'] in wo_series:
                    d['series'] = wo_series[d['few']['vid']]
        rec['drill'] = drill_out.get(a['akey'])
        if a['tf_type'] == 'calendar':
            rec['weeks'] = {'ent': wk_ent.get(a['akey']), 'drill': wk_drill.get(a['akey'])}
        payload['alarms'].append(rec)
    html = render_html(_clean_json(payload))
    d = os.path.dirname(out_path)
    if d:
        os.makedirs(d, exist_ok=True)
    with open(out_path, 'w', encoding='utf-8') as f:
        f.write(html)
    log(f"  written: {out_path} ({len(html.encode('utf-8')) / 1e6:.1f} MB)")
    log(f"\nDone in {time.time() - t0:.0f}s: {len(al)} alarm(s) as of {as_of:%Y-%m-%d}." +
        (f" {len(result['failed'])} step(s) failed and were skipped." if result['failed'] else ''))
    combos_df = None
    if cs_all is not None and len(cs_all):
        combos_df = cs_all.assign(combination=cs_all['combo'].map(combo_label)).drop(columns=['combo'])
        lab_by = {r['val'] + '|' + r['metric']: r for r in combo_recs}
        combos_df['label'] = [lab_by.get(c + '|' + m_, {}).get('label') for c, m_ in zip(combos_df['combination'], combos_df['metric'])]
        combos_df['entities'] = [lab_by.get(c + '|' + m_, {}).get('entities') for c, m_ in zip(combos_df['combination'], combos_df['metric'])]
        combos_df = combos_df.sort_values(['shown', 'impact_excess'], ascending=[False, False]).reset_index(drop=True)
    keys = alarm_keys(config, segs, tfs, metrics, al, combo_recs, cb, as_of, conc, raw_few)
    try:
        wide.unpersist()
    except Exception:
        pass
    result.update(ok=True, alarms=alarms.reset_index(drop=True), scored=scored_out, combos=combos_df, alarm_keys=keys)
    return result


def _sql_lit(v):
    """A Spark SQL string literal."""
    return "'" + str(v).replace('\\', '\\\\').replace("'", "\\'") + "'"


def _cond_sql(s):
    """A 0/1 column name -> 'col = 1'; anything else is already a condition."""
    return f'{s} = 1' if _IDENT.match(s) else f'({s})'


def alarm_keys(config, segs, tfs, metrics, al, combo_recs, cb, as_of, conc, raw_few):
    """One row per alarm and per shown combination, ready to join back to the data:
    one column per segment / combination column, date_from / date_to, the numbers, and SQL:
      join_sql   t = your data, a = this table:  t.col = a.col and ... and to_date(t.<date>) between a.date_from and a.date_to
      where_sql  the rows behind the alarm, values filled in
      flag_sql   the metric's own condition (only its flagged / counted rows)
      few_sql    the entities it is driven by, when 'Driven by few'"""
    dc = config['date_col']
    by_tf = {t['name']: t for t in tfs}
    mby = {m['name']: m for m in metrics}
    seg_cols = {sp['name']: sp['cols'] for sp in segs}
    all_cols = list(dict.fromkeys([c for sp in segs for c in sp['cols']] + ((cb or {}).get('cols') or [])))
    lab = lambda c: c.split('.')[-1]

    def flag_sql(m):
        parts = [f"({m['where']})"] if m.get('where') else []
        if m['type'] == 'rate':
            if m.get('base'):
                parts.append(_cond_sql(m['base']))
            parts.append(_cond_sql(m['flag']))
        elif m['type'] in ('sum', 'mean'):
            parts.append(f"{m['col']} is not null")
        return ' and '.join(parts) or None

    def where_join(pairs, d0, d1):
        w = [(f'{c} is null' if v == '(null)' else f'{c} = {_sql_lit(v)}') for c, v in pairs]
        w.append(f"to_date({dc}) between '{d0:%Y-%m-%d}' and '{d1:%Y-%m-%d}'")
        j = [f't.{c} = a.{lab(c)}' for c, _ in pairs] + [f'to_date(t.{dc}) between a.date_from and a.date_to']
        return ' and '.join(w), ' and '.join(j)

    def few_sql(akey, label, driven_by):
        if label != 'few' or not driven_by or (akey, driven_by) not in raw_few:
            return None
        return f"{driven_by} in ({', '.join(_sql_lit(x) for x in raw_few[(akey, driven_by)])})"

    rows = []
    for k, (_, a) in enumerate(al.iterrows(), 1):
        t = by_tf[a['timeframe']]
        if t['type'] == 'calendar':
            d0 = a['period']
            d1 = _shift(d0, t['gran'], 1) - pd.Timedelta(days=1)
        else:
            d0, d1 = _windows(t, as_of)[0]
        cols = seg_cols[a['_sn']]
        vals = str(a['_sv']).split(' | ', len(cols) - 1) if len(cols) > 1 else [str(a['_sv'])]
        pairs = list(zip(cols, vals))
        where, join = where_join(pairs, d0, d1)
        r = {'alarm_id': f'A{k:04d}', 'kind': 'alarm', 'timeframe': a['timeframe'], 'metric': a['metric'], 'unit': a['unit'],
             'stat': a['stat'], 'test': a['test'], 'segment': a['_sn'], 'value_of_segment': a['_sv']}
        r.update({lab(c): None for c in all_cols})
        r.update({lab(c): v for c, v in pairs})
        r.update({'date_from': d0.date(), 'date_to': d1.date(), 'value': a['value'], 'base': a['base'], 'z': a['z'],
                  'q': a['q'], 'or': a['or'], 'impact': a['impact'], 'impact_excess': a['impact_excess'],
                  'label': a['label'], 'driven_by': a['driven_by'], 'entities': a['entities'],
                  'join_sql': join, 'where_sql': where, 'flag_sql': flag_sql(mby[a['metric']]),
                  'few_sql': few_sql(a['akey'], a['label'], a['driven_by'])})
        rows.append(r)
    if cb:
        d0, d1 = _windows(combo_tf(cb), as_of)[0]
        for k, c in enumerate(combo_recs, 1):
            pairs = raw_few[('pairs', c['akey'])]
            where, join = where_join(pairs, d0, d1)
            r = {'alarm_id': f'C{k:04d}', 'kind': 'combination', 'timeframe': c['timeframe'], 'metric': c['metric'],
                 'unit': 'rows', 'stat': c['stat'], 'test': 'fisher', 'segment': '+'.join(lab(p[0]) for p in pairs),
                 'value_of_segment': c['val']}
            r.update({lab(x): None for x in all_cols})
            r.update({lab(x): v for x, v in pairs})
            r.update({'date_from': d0.date(), 'date_to': d1.date(), 'value': c['value'], 'base': c['base'], 'z': c['z'],
                      'q': c['q'], 'or': c['or'], 'impact': c['impact'], 'impact_excess': c['impact_excess'],
                      'label': c['label'], 'driven_by': c['driven_by'], 'entities': c['entities'],
                      'join_sql': join, 'where_sql': where, 'flag_sql': flag_sql(mby[c['metric']]),
                      'few_sql': few_sql(c['akey'], c['label'], c['driven_by'])})
            rows.append(r)
    return pd.DataFrame(rows)


def _gran_of(tfs, name):
    for t in tfs:
        if t['name'] == name:
            return t.get('gran', 'daily')
    return 'daily'


def _tf_desc(t, as_of):
    if t['type'] == 'calendar':
        return f"z-score of the last {t['recent']} complete {t['gran'].replace('ly', '').replace('dai', 'day')}s against up to {t['history']} before them"
    r, b = _windows(t, as_of)
    if b is None:
        return f"Fisher: {r[0]:%d %b}–{r[1]:%d %b %Y} vs the rest of the segment column"
    return f"Fisher / rank test: {r[0]:%d %b}–{r[1]:%d %b} vs {b[0]:%d %b}–{b[1]:%d %b %Y}"


def _q_in_family(p_new, fam_ps, p_old):
    """q of p_new in the alarm's family, with p_new replacing the alarm's own p."""
    if p_new is None or pd.isna(p_new):
        return np.nan
    ps = list(fam_ps)
    for i, x in enumerate(ps):
        if x == p_old:
            ps[i] = p_new
            break
    else:
        ps.append(p_new)
    q = bh_qvalues(np.array(ps))
    return float(q[ps.index(p_new)])


def _z_at(sub, m, u, per, base_p, period, stat, cfg, A=None, alarm=None):
    """z of the alarm's period for `sub` (the segment without some entities), same baseline rules.
    share: (segment - removed) / (column - removed), every period."""
    num_c, den_c, n_c = _cols(m, u)
    g = sub.groupby('_bk')[list(dict.fromkeys([num_c, n_c, f"a{m['i']}"] + ([den_c] if den_c else [])))].sum().reindex(per).fillna(0)
    val = pd.Series(_value(g[num_c].values, g[den_c].values if den_c else None), index=per)
    ok = pd.Series(_gate(g[n_c].values, g[f"a{m['i']}"].values, cfg), index=per)
    if stat == 'share':
        col = A[A['_sn'] == alarm['_sn']].groupby('_bk')[num_c].sum().reindex(per).fillna(0)
        orig = A[(A['_sn'] == alarm['_sn']) & (A['_sv'] == alarm['_sv'])].groupby('_bk')[num_c].sum().reindex(per).fillna(0)
        tot = col - orig + g[num_c]
        val = (g[num_c] / tot.replace(0, np.nan))
    v = val.where(ok)
    b = v[base_p].dropna()
    ser = [_nz(x) for x in v.values]
    if len(b) < cfg['min_base'] or pd.isna(v.get(period)):
        return None, ser
    mu, sd = b.mean(), b.std()
    if sd == 0:
        return (99.0 if v[period] > mu else 0.0), ser
    return float((v[period] - mu) / sd), ser


def week_entities(ent_agg, alarm, m, per, cfg):
    """Per period: the top entities by events (rows unit), as sparse weekly series, for any range picked in the report."""
    num_c = _cols(m, 'rows')[0]
    e = ent_agg[(ent_agg['_sn'] == alarm['_sn']) & (ent_agg['_sv'] == alarm['_sv']) & ent_agg['_bk'].isin(per)]
    e = e[(e['_ev'] != '(null)') & (e[num_c] > 0)]
    if e.empty:
        return {'ids': [], 'w': []}
    ids = set()
    for _, g in e.groupby('_bk'):
        ids.update(g.nlargest(cfg['conc_list'], num_c)['_ev'])
    pos = {p: i for i, p in enumerate(per)}
    e = e[e['_ev'].isin(ids)]
    out_ids, out_w = [], []
    for ev, g in e.groupby('_ev'):
        out_ids.append(_mask(ev, cfg['mask_entities']))
        out_w.append([[pos[p], _round(float(v), 2)] for p, v in zip(g['_bk'], g[num_c])])
    return {'ids': out_ids, 'w': out_w}


def week_drill(g, m, u, per, cfg):
    """Per period: the sub-segments of one column inside an alarm (largest drill_top by volume)."""
    num_c, den_c, n_c = _cols(m, u)
    if num_c not in g.columns:
        num_c, den_c, n_c = _cols(m, 'rows')
    a_c = f"a{m['i']}"
    g = g[g['_bk'].isin(per)]
    keep = g.groupby('_sv')[n_c].sum().nlargest(cfg['drill_top']).index
    out = []
    for v in keep:
        h = g[g['_sv'] == v].groupby('_bk')[list(dict.fromkeys([num_c, n_c, a_c] + ([den_c] if den_c else [])))].sum().reindex(per).fillna(0)
        out.append({'v': v, 'num': [_round(float(x), 2) for x in h[num_c]],
                    'den': [_round(float(x), 2) for x in h[den_c]] if den_c else None,
                    'n': [_round(float(x), 2) for x in h[n_c]], 'amt': [_round(float(x), 2) for x in h[a_c]]})
    return out


def _drill_rows(g, m, u, t, a, per, cfg):
    """Sub-segments of an alarm: recent value vs its baseline, largest first."""
    num_c, den_c, n_c = _cols(m, u if u in ('rows',) or not u else u)
    if num_c not in g.columns:
        num_c, den_c, n_c = _cols(m, 'rows')
    rows = []
    for v, h in g.groupby('_sv'):
        if t['type'] == 'calendar':
            per_b = per[:-t['recent']]
            R = h[h['_bk'] == a['period']]
            B = h[h['_bk'].isin(per_b)]
            nb = _max(len(per_b), 1)
        else:
            R, B, nb = h[h['_bk'] == 'r'], h[h['_bk'] == 'b'], 1
        rn, rd = R[num_c].sum(), (R[den_c].sum() if den_c else None)
        bn, bd = B[num_c].sum(), (B[den_c].sum() if den_c else None)
        n = R[n_c].sum()
        if den_c:
            val = rn / rd if rd else None
            base = bn / bd if bd else None
        else:
            val, base = rn, (bn / nb if t['type'] == 'calendar' else None)
        thin = not bool(_gate(np.array([n]), np.array([R[f"a{m['i']}"].sum()]), cfg)[0])
        rows.append({'v': v, 'n': _nz(n, 2), 'thin': thin, 'num': _nz(rn, 2), 'den': _nz(rd, 2), 'value': _nz(val),
                     'base': _nz(base), 'lift': _nz(val / base, 3) if val is not None and base else None})
    rows.sort(key=lambda r: -(r['n'] or 0))
    return rows[:cfg['drill_top']]


# ============================================================================
# report template (data goes in at __DATA__)
# ============================================================================
_HTML = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>__TITLE__</title>
<style>
:root{--bg:#f7f7f5;--card:#fff;--fg:#1d1d1b;--mut:#6b6b66;--bd:#e3e2dd;--up:#c2410c;--upbg:#fff1e6;
--ok:#15803d;--okbg:#e8f6ec;--few:#7c3aed;--fewbg:#f1eafe;--rec:rgba(194,65,12,.08);--ln:#57534e;--alt:#2a78d6}
@media (prefers-color-scheme:dark){:root{--bg:#161615;--card:#1f1f1d;--fg:#ecebe6;--mut:#9b9a94;--bd:#33322f;
--up:#fb923c;--upbg:#3a2414;--ok:#4ade80;--okbg:#12301c;--few:#b79cff;--fewbg:#2a1f45;--rec:rgba(251,146,60,.12);--ln:#c9c7c0;--alt:#5b9cf0}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--fg);font:13px/1.45 -apple-system,Segoe UI,Roboto,sans-serif}
header{padding:18px 16px 0;max-width:1100px;margin:0 auto}h1{margin:0;font-size:20px}.sub{color:var(--mut);margin-top:4px}
main{padding:14px 16px 40px;max-width:1100px;margin:0 auto}
.card{background:var(--card);border:1px solid var(--bd);border-radius:10px;padding:12px 14px;margin-bottom:12px}
h2{font-size:15px;margin:0 0 8px}h3{font-size:12px;margin:14px 0 6px;color:var(--mut);text-transform:uppercase;letter-spacing:.04em}
.tfs{margin:0;padding-left:18px;color:var(--mut)}.tfs b{color:var(--fg)}
.sum{display:flex;flex-wrap:wrap;gap:8px;margin-top:10px}
.pill{border:1px solid var(--bd);border-radius:18px;padding:4px 10px;background:var(--card);font-weight:600}
.pill.few{color:var(--few);border-color:var(--few)}.pill.broad{color:var(--up);border-color:var(--up)}
.filters{display:flex;flex-wrap:wrap;gap:8px;margin-bottom:10px}
.filters label{display:flex;flex-direction:column;font-size:11px;color:var(--mut);gap:3px;min-width:0}
select,input{font:inherit;padding:5px 8px;border:1px solid var(--bd);border-radius:6px;background:var(--card);color:var(--fg);max-width:100%}
.count{color:var(--mut);margin-bottom:6px}
.al{display:block;width:100%;text-align:left;font:inherit;color:inherit;background:var(--card);border:1px solid var(--bd);
border-left:4px solid var(--up);border-radius:9px;padding:9px 12px;margin-bottom:8px;cursor:pointer}
.al.few{border-left-color:var(--few)}.al:hover{border-color:var(--up)}
.al .t{font-weight:700;font-size:14px;overflow-wrap:anywhere}.al .t span{color:var(--mut);font-weight:500}
.al .m{display:flex;flex-wrap:wrap;gap:4px 12px;margin-top:3px;color:var(--mut);font-size:12px}
.al .m b{color:var(--fg)}
.lab{display:inline-block;font-size:11px;font-weight:700;padding:1px 7px;border-radius:9px}
.lab.broad{background:var(--upbg);color:var(--up)}.lab.few{background:var(--fewbg);color:var(--few)}.lab.nc{background:var(--bd);color:var(--mut)}
.empty{color:var(--mut);font-style:italic;padding:6px 0}
.wrap{overflow-x:auto}table{border-collapse:collapse;width:100%}
th,td{padding:4px 8px;border-bottom:1px solid var(--bd);text-align:left;white-space:nowrap}
th{font-size:11px;color:var(--mut);font-weight:600}.num{text-align:right;font-variant-numeric:tabular-nums}
td.id{max-width:180px;overflow:hidden;text-overflow:ellipsis}
.ov{position:fixed;inset:0;background:rgba(0,0,0,.45);display:flex;justify-content:center;align-items:flex-start;
padding:20px 10px;overflow-y:auto;z-index:50}.ov[hidden]{display:none}
.modal{background:var(--bg);border:1px solid var(--bd);border-radius:12px;width:min(900px,100%);padding:14px;min-width:0}
.mh{display:flex;gap:10px;align-items:flex-start;margin-bottom:8px}.mh>div{flex:1;min-width:0}
.mt{font-size:17px;font-weight:700;overflow-wrap:anywhere}.mt span{color:var(--mut);font-weight:500}
.x{border:0;background:none;color:var(--mut);font-size:24px;line-height:1;cursor:pointer;padding:0 4px}
.ev{display:grid;grid-template-columns:repeat(auto-fit,minmax(140px,1fr));gap:8px}
.ev div{border:1px solid var(--bd);border-radius:8px;padding:7px 9px;background:var(--card)}
.ev small{display:block;color:var(--mut);font-size:11px}.ev b{font-size:15px}
.verdict{border-radius:8px;padding:9px 11px;margin:10px 0;font-weight:600}
.verdict.broad{background:var(--upbg);color:var(--up)}.verdict.few{background:var(--fewbg);color:var(--few)}
.verdict span{display:block;font-weight:400;color:var(--fg);margin-top:2px}
.seg{display:inline-flex;border:1px solid var(--bd);border-radius:7px;overflow:hidden;margin:4px 0 6px}
.seg button{border:0;background:var(--card);color:var(--mut);padding:5px 10px;font:inherit;font-weight:600;cursor:pointer}
.seg button.on{background:var(--fg);color:var(--bg)}
.ch{overflow-x:auto;margin:4px 0}.ch svg{display:block;width:100%;height:auto}
.tk{font-size:14px;line-height:1.45;margin:2px 0 6px}.tk b{color:var(--up)}
.ch .band{fill:var(--fg);opacity:.07}.ch .bandl{font-size:12px;fill:var(--mut)}
.ch .serr{fill:none;stroke:var(--up);stroke-width:2.4}.ch .rp{fill:var(--up)}.ch .hp{fill:var(--mut)}
.ch .vl{font-size:12px;fill:var(--mut)}.ch .rl{font-size:12px;fill:var(--up)}.ch .altl{font-size:12px;fill:var(--alt);font-weight:600}
.ch .ax{font-size:12px;fill:var(--mut)}.ch .grid{stroke:var(--bd)}.ch .base{stroke:var(--mut);stroke-dasharray:4 3}
.ch .hi{stroke:var(--up);stroke-dasharray:4 3}.ch .ser{fill:none;stroke:var(--mut);stroke-width:1.6;opacity:.8}
.ch .alt{fill:none;stroke:var(--alt);stroke-width:1.6;stroke-dasharray:5 3}.ch .rec{fill:var(--rec)}
.ch .pt{fill:var(--up)}.ch .zl{font-size:13px;font-weight:700;fill:var(--up)}
.leg{display:flex;flex-wrap:wrap;gap:10px;color:var(--mut);font-size:11px}
.leg i{display:inline-block;width:16px;height:0;border-top:2px solid var(--ln);vertical-align:middle;margin-right:4px}
.leg i.d{border-top-style:dashed;border-color:var(--mut)}.leg i.h{border-top-style:dashed;border-color:var(--up)}.leg i.a{border-top-style:dashed;border-color:var(--alt)}
.ch .altp{fill:var(--alt)}.ch .selb{fill:rgba(42,120,214,.14)}.ch .hit{fill:transparent;cursor:pointer}
.leg i.s{border-top:8px solid rgba(42,120,214,.3);height:8px;width:12px}
.altc{border-left:3px solid var(--alt);padding:3px 8px;margin:2px 0 6px;font-size:12.5px}
.selc{border:1px solid var(--alt);border-radius:9px;padding:9px 11px;margin-top:10px;background:var(--card)}
.selh{display:flex;flex-wrap:wrap;gap:6px;align-items:center}.selh span{color:var(--mut)}
.selh button{margin-left:auto;font:inherit;border:1px solid var(--bd);background:var(--bg);color:var(--fg);border-radius:6px;padding:2px 9px;cursor:pointer}
.tabs{display:flex;gap:6px;margin:0 0 8px}.tabs button{font:inherit;font-weight:600;border:1px solid var(--bd);background:var(--card);color:var(--mut);border-radius:8px;padding:6px 12px;cursor:pointer}
.tabs button.on{background:var(--fg);color:var(--bg);border-color:var(--fg)}
.imp{display:flex;flex-wrap:wrap;gap:6px 10px;align-items:center}.imp label{font-weight:600}.imp input{width:90px}
.imp button{font:inherit;border:1px solid var(--bd);background:var(--bg);color:var(--fg);border-radius:6px;padding:3px 9px;cursor:pointer}.imp .sub{flex-basis:100%;margin:0}
.mchip{background:var(--upbg);color:var(--up);border-radius:9px;padding:0 7px;font-weight:600}
tr.up td{background:var(--upbg)}.upt{color:var(--up)}
.fewh{margin-top:10px}.fewh summary{cursor:pointer;color:var(--mut);font-weight:600;padding:4px 0}
.al.fh{opacity:.55;cursor:default;border-left-color:var(--bd)}.al.fh:hover{border-color:var(--bd)}
.warn{background:var(--upbg);border-color:var(--up);color:var(--up)}
.fewrow td{background:var(--fewbg)}
</style></head><body>
<header><h1 id="ttl"></h1><div class="sub" id="meta"></div></header>
<main>
<div id="warn"></div>
<div class="card"><h2>What was tested</h2><ul class="tfs" id="tfs"></ul><div class="sum" id="sum"></div></div>
<div class="card imp" id="impBox" hidden><label>Min impact <input id="fI" inputmode="decimal" placeholder="0"> M <span id="impLbl"></span></label>
<button id="fIX">clear</button><div class="sub" id="impNote"></div></div>
<div class="tabs" id="tabs"><button data-tab="al" class="on">Alarms</button><button data-tab="co" id="tabCoB" hidden>Top combinations</button></div>
<div class="card" id="tabAl">
<div class="filters">
<label>View<select id="fV"><option value="list">List</option><option value="seg">By segment</option></select></label>
<label>Timeframe<select id="fT"></select></label>
<label>Metric<select id="fM"></select></label>
<label>Label<select id="fL"><option value="">All</option><option value="broad">Broad</option><option value="few">Driven by few</option></select></label>
<label id="sortL">Sort<select id="fS"><option value="s">strongest first</option><option value="m">money above normal</option></select></label>
<label>Search<input id="fQ" placeholder="segment or value"></label>
</div>
<div class="count" id="cnt"></div>
<div id="list"></div>
<details class="fewh" id="fewA"><summary></summary><div></div></details>
</div>
<div class="card" id="tabCo" hidden>
<div class="sub" id="coDesc" style="margin:0 0 8px"></div>
<div class="filters">
<label>Metric<select id="cM"></select></label>
<label>Label<select id="cL"><option value="">All</option><option value="broad">Broad</option><option value="few">Driven by few</option></select></label>
<label>Search<input id="cQ" placeholder="column or value"></label>
</div>
<div class="count" id="ccnt"></div>
<div id="clist"></div>
<details class="fewh" id="fewC"><summary></summary><div></div></details>
</div>
<div class="sub">Only increases are flagged. Click an alarm or a combination for the evidence, every metric, the entities behind it and the drill-down.</div>
</main>
<div class="ov" id="ov" hidden><div class="modal" role="dialog" aria-modal="true"><div class="mh"><div id="mH"></div>
<button class="x" id="mX" aria-label="Close">×</button></div><div id="mB"></div></div></div>
<script>
const D = __DATA__;
const M = D.meta;
const $ = s => document.querySelector(s);
const esc = s => String(s==null?'':s).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fN = v => v==null ? '–' : Math.abs(v)>=1e9 ? (v/1e9).toFixed(2)+'B' : Math.abs(v)>=1e6 ? (v/1e6).toFixed(1)+'M' :
  Math.abs(v)>=1e4 ? Math.round(v).toLocaleString('en-US') : (Math.round(v*100)/100).toLocaleString('en-US');
const fP = v => v==null ? '–' : (v*100).toFixed(v<0.1?2:1)+'%';
const shareTxt = x => x>1 ? 'more than the whole rise ('+Math.round(x*100)+'%): without them the segment would be below normal' : Math.round(x*100)+'% of the rise';
const fS = x => x==null ? '–' : x>1 ? '> 100%' : fP(x);
const isPct = a => a.mtype==='rate' || a.stat==='share';
const fV = (a, v) => isPct(a) ? fP(v) : fN(v);
const fQ = v => v==null ? '–' : v<0.0001 ? v.toExponential(1) : v.toFixed(4);
const unitL = u => u==='rows' ? '' : ' by '+u;
const statL = a => a.stat==='share' ? 'share of '+a.seg : a.stat==='value' ? '' : a.stat==='rate' ? '' : '';
function strength(a){ return a.test==='z' ? 'z '+(a.z>=99?'∞ (flat history)':a.z.toFixed(1)) : 'q '+fQ(a.q)+(a.test==='fisher' ? ' · OR '+(a.or||0).toFixed(1) : ''); }
function labHtml(a){ return a.label==='few' ? `<span class="lab few">Driven by few: ${esc(a.driven_by)} ${esc(a.entities)}</span>` :
  a.label==='broad' ? '<span class="lab broad">Broad</span>' : '<span class="lab nc">not checked</span>'; }
$('#ttl').textContent = M.title;
document.title = M.title;
$('#meta').textContent = `As of ${M.as_of} · data from ${M.start} · ${M.n_tests.toLocaleString()} tests · ${M.n_alarms} alarm(s) · generated ${M.generated}`;
if(M.failed && M.failed.length) $('#warn').innerHTML = '<div class="card warn"><b>Some steps failed and were skipped:</b><br>'+M.failed.map(esc).join('<br>')+'</div>';
$('#tfs').innerHTML = M.timeframes.map(t=>`<li><b>${esc(t.name)}</b>: ${esc(t.desc)}</li>`).join('') +
  `<li>Metrics: ${M.metrics.map(m=>'<b>'+esc(m.name)+'</b> ('+m.type+(m.units.length>1||m.units[0]!=='rows'?', by '+m.units.join(' and '):'')+')').join(', ')}. Segments: ${M.segments.map(esc).join(', ')}.</li>` +
  `<li>Alarm: z &gt; ${M.cfg.z} (calendar), or q ≤ ${M.cfg.q} with odds ratio ≥ ${M.cfg.or_min} (Fisher) · volume: n ≥ ${M.cfg.min_n}${M.cfg.min_amt!=null?' or amount > '+fN(M.cfg.min_amt):''} · at least ${M.cfg.min_hits} hits (fewer: listed under "Too few hits").</li>` +
  (M.entities.length ? `<li>Concentration: ${M.entities.map(esc).join(', ')}. "Driven by few" = ≤ ${M.cfg.conc_max} of them, each with ≥ ${M.cfg.conc_min_events} recent events, hold ≥ ${Math.round(M.cfg.conc_share*100)}% of the rise, and without them the test no longer fires. The rise = actual − expected for the segment; one entity can hold more than all of it when others went down.</li>` : '');
const A = D.alarms;
const nF = A.filter(a=>a.label==='few').length, nB = A.filter(a=>a.label==='broad').length;
$('#sum').innerHTML = `<span class="pill">${A.length} alarm(s)</span><span class="pill broad">${nB} broad</span><span class="pill few">${nF} driven by few</span>`;
const opts = (sel, vals) => { sel.innerHTML = '<option value="">All</option>'+vals.map(v=>`<option>${esc(v)}</option>`).join(''); };
opts($('#fT'), M.timeframes.map(t=>t.name)); opts($('#fM'), M.metrics.map(m=>m.name));
// ---- impact filter (live, remembered in this browser) ----
const CO = D.combos || [];
const IMPL = M.impact ? M.impact.label : null;
let MINI = 0;
if(IMPL){
  $('#impBox').hidden=false; $('#impLbl').textContent='('+IMPL+')';
  let v=null; try{ v=localStorage.getItem('sgm_min_impact_m'); }catch(e){}
  if(v==null && M.min_impact!=null) v=String(M.min_impact/1e6);
  if(v) $('#fI').value=v;
}
const readMin = () => { const x=parseFloat(String($('#fI').value).replace(/[,\s]/g,'')); MINI = isFinite(x)&&x>0 ? x*1e6 : 0; };
const impOk = a => !IMPL || !MINI || (a.impact!=null && a.impact>=MINI);
const impTxt = a => IMPL && a.impact!=null ? `<span>${esc(IMPL)} <b>${fN(a.impact)}</b>${a.impact_excess!=null?' · '+(a.impact_excess>=0?'+':'')+fN(a.impact_excess)+' above normal':''}</span>` : '';
function onImp(){ readMin(); try{ localStorage.setItem('sgm_min_impact_m', $('#fI').value); }catch(e){} render(); renderCo(); }
if(IMPL){ $('#fI').oninput=onImp; $('#fIX').onclick=()=>{ $('#fI').value=''; onImp(); }; readMin(); }
else $('#sortL').hidden=true;
const title = a => a.title ? a.title : `${a.seg} = ${a.val}`;
const card = a => `<button class="al ${a.label==='few'?'few':''}" data-k="${esc(a.akey)}">
    <div class="t">${esc(title(a))} <span>· ${esc(a.metric)}${esc(unitL(a.unit))}${a.stat==='share'?' (share)':''}</span></div>
    <div class="m"><span>${esc(a.timeframe)}${a.period?' · '+esc(a.period):''}</span><span><b>${fV(a,a.value)}</b> vs ${fV(a,a.base)}</span><span>${strength(a)}</span>${a.hits!=null?'<span>'+fN(a.hits)+' hits</span>':''}${impTxt(a)}${labHtml(a)}</div></button>`;
function render(){
  const t=$('#fT').value, m=$('#fM').value, l=$('#fL').value, q=$('#fQ').value.trim().toLowerCase(), view=$('#fV').value;
  let L = A.filter(a=>(!t||a.timeframe===t)&&(!m||a.metric===m)&&(!l||a.label===l)&&(!q||(a.seg+' '+a.val).toLowerCase().includes(q))&&impOk(a));
  if($('#fS').value==='m') L = L.slice().sort((p,r)=>(r.impact_excess??-Infinity)-(p.impact_excess??-Infinity));
  const hid = A.length - A.filter(impOk).length;
  $('#impNote').textContent = IMPL ? (MINI ? `${hid} alarm(s) and ${CO.length-CO.filter(impOk).length} combination(s) below ${fN(MINI)} hidden.` : `Type a number to hide alarms whose ${IMPL} in the scored period is below it.`) : '';
  if(view==='seg'){
    const G = new Map();
    L.forEach(a=>{ const k=a.seg+'\u0001'+a.val; if(!G.has(k)) G.set(k,[]); G.get(k).push(a); });
    const groups=[...G.values()].sort((p,r)=>new Set(r.map(x=>x.metric)).size-new Set(p.map(x=>x.metric)).size);
    $('#cnt').textContent = `${groups.length} segment value(s) with ${L.length} alarm(s); most metrics rising first`;
    $('#list').innerHTML = groups.length ? groups.map(g=>{ const a=g[0], ms=[...new Set(g.map(x=>x.metric+unitL(x.unit)))];
      const few=g.find(x=>x.label==='few'), imp=Math.max(...g.map(x=>x.impact_excess??-Infinity));
      return `<button class="al ${few?'few':''}" data-k="${esc(a.akey)}"><div class="t">${esc(a.seg)} = ${esc(a.val)} <span>· ${ms.length} metric(s) up</span></div>
        <div class="m">${ms.map(x=>`<span class="mchip">${esc(x)} ↑</span>`).join('')}${IMPL&&isFinite(imp)?`<span>up to <b>${fN(imp)}</b> above normal</span>`:''}${few?labHtml(few):''}</div></button>`; }).join('')
      : '<div class="empty">No alarm with these filters.</div>';
  } else {
    $('#cnt').textContent = `${L.length} of ${A.length} alarm(s), ${$('#fS').value==='m'?'most money above normal':'strongest'} first`;
    $('#list').innerHTML = L.length ? L.map(card).join('') : '<div class="empty">No alarm with these filters.</div>';
  }
  document.querySelectorAll('#list .al').forEach(b=>b.onclick=()=>open_(b.dataset.k));
  const F = (D.few_hits||[]).filter(a=>(!t||a.timeframe===t)&&(!m||a.metric===m)&&(!q||(a.seg+' '+a.val).toLowerCase().includes(q)));
  fewList('#fewA', F, x=>`${esc(x.seg)} = ${esc(x.val)} <span>· ${esc(x.metric)}${esc(unitL(x.unit))}${x.stat==='share'?' (share)':''}</span>`,
    x=>`${esc(x.timeframe)}${x.period?' · '+esc(x.period):''}`);
}
function fewList(sel, F, head, sub){
  const el=$(sel); el.hidden=!F.length; if(!F.length) return;
  el.querySelector('summary').textContent = `Too few hits (${F.length}): would alarm, but fewer than ${M.cfg.min_hits} hits`;
  el.querySelector('div').innerHTML = F.map(x=>`<div class="al fh"><div class="t">${head(x)}</div><div class="m">${sub?'<span>'+sub(x)+'</span>':''}<span><b>${fV(x,x.value)}</b> vs ${fV(x,x.base)}</span><span>${fN(x.hits)} hits</span></div></div>`).join('');
}
function renderCo(){
  if(!M.combos) return;
  const m=$('#cM').value, l=$('#cL').value, q=$('#cQ').value.trim().toLowerCase();
  const L = CO.filter(a=>(!m||(a.metrics_up||[a.metric]).includes(m))&&(!l||a.label===l)&&(!q||a.val.toLowerCase().includes(q))&&impOk(a));
  $('#ccnt').textContent = `${L.length} of ${CO.length} combination(s), most money above normal first`;
  $('#clist').innerHTML = L.length ? L.map(a=>card(a).replace('<span>'+esc(a.timeframe)+'</span>',
      (a.metrics_up||[a.metric]).map(x=>`<span class="mchip">${esc(x)} ↑</span>`).join('') + (a.hidden_below&&a.hidden_below.length?`<span>covers ${a.hidden_below.length} broader</span>`:''))).join('')
    : '<div class="empty">No combination with these filters.</div>';
  document.querySelectorAll('#clist .al').forEach(b=>b.onclick=()=>open_(b.dataset.k));
  const F = (D.few_hits_combos||[]).filter(a=>(!m||a.metric===m)&&(!q||a.val.toLowerCase().includes(q)));
  fewList('#fewC', F, x=>`${esc(x.val)} <span>· ${esc(x.metric)}</span>`, null);
}
['#fT','#fM','#fL','#fV','#fS'].forEach(s=>$(s).onchange=render); $('#fQ').oninput=render; render();
if(M.combos){
  $('#tabCoB').hidden=false; $('#tabCoB').textContent=`Top combinations (${CO.length})`;
  $('#coDesc').innerHTML = `Every combination of up to ${M.combos.depth} of <b>${M.combos.cols.map(esc).join(', ')}</b>, ${esc(M.combos.desc)}. Kept when significantly up on a metric (q ≤ ${M.cfg.q}, odds ratio ≥ ${M.cfg.or_min}); ranked by money above normal. A broader combination is hidden when a more specific one holds ≥ ${Math.round(M.combos.explained*100)}% of its money above normal.`;
  opts($('#cM'), [...new Set(CO.flatMap(a=>a.metrics_up||[a.metric]))]);
  ['#cM','#cL'].forEach(s=>$(s).onchange=renderCo); $('#cQ').oninput=renderCo; renderCo();
}
document.querySelectorAll('#tabs button').forEach(b=>b.onclick=()=>{
  document.querySelectorAll('#tabs button').forEach(x=>x.classList.toggle('on',x===b));
  $('#tabAl').hidden = b.dataset.tab!=='al'; $('#tabCo').hidden = b.dataset.tab!=='co'; });

let CUR=null, ALT=null, DRAWN=null;
function open_(k){ CUR = A.find(a=>a.akey===k) || CO.find(a=>a.akey===k); ALT=null; SEL=null; DRAWN=null; $('#ov').hidden=false; document.body.style.overflow='hidden'; draw(); }
function close_(){ $('#ov').hidden=true; document.body.style.overflow=''; }
$('#mX').onclick=close_; $('#ov').onclick=e=>{ if(e.target.id==='ov') close_(); };
document.addEventListener('keydown',e=>{ if(e.key==='Escape') close_(); });

function evidence(a){
  const box=(l,v)=>`<div><small>${l}</small><b>${v}</b></div>`;
  return evidence0(a, box) + (IMPL && a.impact!=null ? box(esc(IMPL), fN(a.impact)) + box('money above normal', (a.impact_excess>=0?'+':'')+fN(a.impact_excess)) : '');
}
function evidence0(a, box){
  if(a.test==='z') return box(a.period+' value', fV(a,a.value)) + box('baseline mean', fV(a,a.base)) + box('z', a.z>=99?'∞':a.z.toFixed(2)) +
    box(a.stat==='rate'?'flagged / base':'volume', a.den!=null?fN(a.num)+' / '+fN(a.den):fN(a.n)) + box('baseline periods', a.n_base);
  if(a.test==='rank') return box('recent daily '+(a.mtype==='sum'?'total':'mean'), fN(a.value)) + box('base daily', fN(a.base)) + box('p · q', fQ(a.p)+' · '+fQ(a.q)) + box('rows in recent', fN(a.n));
  const r1 = a.tf_type==='peers' ? 'this value' : 'recent', r2 = a.tf_type==='peers' ? 'rest of '+a.seg : 'base';
  const what = a.stat==='share' ? (a.tf_type==='combo' ? ['in combination','all other rows'] : ['in segment','rest of column']) : ['flagged','not flagged'];
  return box(r1, fV(a,a.value)) + box(r2, fV(a,a.base)) + box('p · q', fQ(a.p)+' · '+fQ(a.q)) + box('odds ratio', (a.or||0).toFixed(2)) +
    `<div style="grid-column:1/-1"><div class="wrap"><table><tr><th></th><th class="num">${what[0]}</th><th class="num">${what[1]}</th></tr>
    <tr><td>${r1}</td><td class="num">${fN(a.a)}</td><td class="num">${fN(a.b)}</td></tr><tr><td>${r2}</td><td class="num">${fN(a.c)}</td><td class="num">${fN(a.d)}</td></tr></table></div></div>`;
}
const MON=['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
function pdate(p){ const m=String(p).match(/(\d{4})-(\d{2})(?:-(\d{2}))?/); return m ? {y:+m[1], m:+m[2]-1, d:m[3]?+m[3]:1} : null; }
function chart(a, alt, sel){
  // storytelling: no grid, no y-axis; grey history, orange scored periods; a soft band = the normal range;
  // numbers only where they matter (alarm, scored periods, highest and lowest of the history)
  const s=a.series; if(!s) return '';
  const n=s.p.length, rec=s.rec, W=Math.max(560, n*26), H=270, L=14, R=96, T=30, B=30, pw=W-L-R, ph=H-T-B;
  const i0 = Math.max(0, n-rec-1);
  // the "without" line only where it differs from the line (plus the point before, to join it)
  const dif = alt ? alt.v.map((v,i)=>i>=i0 && v!=null && (s.v[i]==null || Math.abs(v-s.v[i])>1e-12)) : null;
  const altv = alt ? alt.v.map((v,i)=>(dif[i]||dif[i+1])&&i>=i0?v:null) : null;
  const lo = s.mu!=null&&s.sd!=null ? Math.max(0, s.mu-2*s.sd) : null, hi = s.mu!=null&&s.sd!=null ? s.mu+2*s.sd : null;
  const vals=s.v.concat(altv||[]).filter(v=>v!=null); if(!vals.length) return '';
  const vmin=Math.min(...vals, lo!=null?lo:Infinity), vmax=Math.max(...vals, hi!=null?hi:-Infinity), pad=(vmax-vmin||vmax||1)*0.15;
  const y0=Math.max(0, vmin-pad), y1=vmax+pad;               // a line chart: the scale follows the data
  const st=pw/(n-1||1), x=i=>L+(n<2?pw/2:i*st), y=v=>T+ph-(v-y0)/(y1-y0)*ph;
  const f = v => isPct(a) ? (v*100).toFixed(v<0.1?1:0)+'%' : fN(v);
  let h=`<svg viewBox="0 0 ${W} ${H}" style="min-width:${W}px">`;
  const right=[];                                             // labels in the right margin, kept apart below
  if(hi!=null){ h+=`<rect class="band" x="${L}" y="${y(hi)}" width="${pw}" height="${Math.max(1,y(lo)-y(hi))}"/>`;
    right.push({y:y(hi)+4, cls:'bandl', t:`normal ≤ ${f(hi)}`}); }
  if(sel) h+=`<rect class="selb" x="${x(sel[0])-st/2}" y="${T}" width="${st*(sel[1]-sel[0]+1)}" height="${ph}"/>`;
  // x: month names where the month changes
  let last=null; s.p.forEach((p,i)=>{ const d=pdate(p); if(!d) return; const k=d.y*12+d.m;
    if(k!==last){ h+=`<text class="ax" x="${x(i)}" y="${H-10}" text-anchor="${x(i)<L+24?'start':'middle'}">${MON[d.m]}${d.m===0||last===null?" '"+String(d.y).slice(2):''}</text>`; last=k; } });
  const path=(v,cls)=>{ let d='',pen=false; v.forEach((q,i)=>{ if(q==null){pen=false;return;} d+=(pen?'L':'M')+x(i).toFixed(1)+' '+y(q).toFixed(1); pen=true; }); return d?`<path class="${cls}" d="${d}"/>`:''; };
  h+=path(s.v,'ser');
  h+=path(s.v.map((v,i)=>i>=i0?v:null),'serr');
  if(altv){ h+=path(altv,'alt'); altv.forEach((v,i)=>{ if(v!=null&&i>=n-rec) h+=`<circle class="altp" cx="${x(i)}" cy="${y(v)}" r="3"/>`; }); }
  // numbers where they matter
  const lab=(i,v,cls,dy)=>`<text class="${cls}" x="${x(i)}" y="${y(v)+dy}" text-anchor="middle">${f(v)}</text>`;
  const hist=[...Array(n-rec).keys()].filter(i=>s.v[i]!=null);
  if(hist.length){ const imax=hist.reduce((p,i)=>s.v[i]>s.v[p]?i:p,hist[0]), imin=hist.reduce((p,i)=>s.v[i]<s.v[p]?i:p,hist[0]);
    h+=`<circle class="hp" cx="${x(imax)}" cy="${y(s.v[imax])}" r="2.5"/>`+lab(imax,s.v[imax],'vl',-8);
    if(imin!==imax) h+=`<circle class="hp" cx="${x(imin)}" cy="${y(s.v[imin])}" r="2.5"/>`+lab(imin,s.v[imin],'vl',15); }
  const ai=s.p.indexOf(a.period);
  for(let i=n-rec;i<n;i++){ const v=s.v[i]; if(v==null) continue;
    if(i===ai) h+=`<circle class="pt" cx="${x(i)}" cy="${y(v)}" r="5"/><text class="zl" x="${x(i)}" y="${y(v)-11}" text-anchor="middle">${f(v)} · z ${a.z>=99?'∞':a.z.toFixed(1)}</text>`;
    else { const pv=s.v[i-1], nv=s.v[i+1], dip=(pv==null||v<pv)&&(nv==null||v<nv);   // a dip: label below the dot
      h+=`<circle class="rp" cx="${x(i)}" cy="${y(v)}" r="3"/>`+lab(i,v,'rl',dip?18:-8); } }
  if(alt && ai>=0 && alt.v[ai]!=null){ const ye = altv[n-1]!=null ? altv[n-1] : alt.v[ai];
    if(altv[ai]==null) h+=`<circle class="altp" cx="${x(ai)}" cy="${y(alt.v[ai])}" r="3"/>`;
    right.push({y:y(ye)+4, cls:'altl', t:`without ${f(alt.v[ai])}`}); }
  right.sort((p,q)=>p.y-q.y);
  for(let k=1;k<right.length;k++) if(right[k].y-right[k-1].y<15) right[k].y=right[k-1].y+15;
  right.forEach(r=>{ h+=`<text class="${r.cls}" x="${W-R+8}" y="${r.y}">${r.t}</text>`; });
  if(a.weeks) for(let i=0;i<n;i++) h+=`<rect class="hit" data-i="${i}" x="${x(i)-st/2}" y="${T}" width="${st}" height="${ph}"><title>${esc(s.p[i])}: ${s.v[i]==null?'thin':f(s.v[i])}</title></rect>`;
  return h+'</svg>';
}
function takeaway(a, altKey){
  // one sentence with the point of the chart
  const C=a.conc||{}, s=a.series, ai=s?s.p.indexOf(a.period):-1;
  const what = `${esc(a.metric)}${esc(unitL(a.unit))}${a.stat==='share'?' share':''} in ${esc(a.seg)} = ${esc(a.val)}`;
  const x = a.base>0 ? ` ${(a.value/a.base).toFixed(1)}× normal (${fV(a,a.base)})` : ` up from ${fV(a,a.base)}`;
  let t = `${what} jumped to <b>${fV(a,a.value)}</b> in ${esc(a.period)},${x}.`;
  const key = altKey || (a.label==='few' ? a.driven_by : null);
  if(key && C[key] && C[key].series && ai>=0){ const w=C[key].series.v[ai], hi = s.mu!=null&&s.sd!=null ? s.mu+2*s.sd : null;
    t += ` Without ${esc(key==='client_id'||key==='seller_id'?key.replace('_id',''):key)} ${esc(C[key].few.ids.join(', '))} it's <b>${fV(a,w)}</b>${hi!=null&&w!=null&&w<=hi?', back to normal':''}.`; }
  else if(a.label==='broad') t += ' Broad: no small group of entities explains it.';
  return t;
}
// ---- a period picked on the chart: what drove it (descriptive, no re-test) ----
let SEL=null;                                        // [from, to, done]
const sumAt = (arr, idx) => arr ? idx.reduce((t,i)=>t+(arr[i]||0),0) : 0;
function rangeValue(a, s, idx){
  if(!idx.length) return null;
  if(a.stat==='share') { const d=sumAt(s.tot,idx); return d>0 ? sumAt(s.num,idx)/d : null; }
  if(s.den) { const d=sumAt(s.den,idx); return d>0 ? sumAt(s.num,idx)/d : null; }
  return sumAt(s.num,idx)/idx.length;                // count, sum: per period
}
function selHtml(a){
  const s=a.series, W=a.weeks; if(!SEL||!W) return '';
  const n=s.p.length, idx=[], oth=[];
  for(let i=0;i<n;i++){ if(i>=SEL[0]&&i<=SEL[1]) idx.push(i); else if(s.v[i]!=null) oth.push(i); }
  const lbl = SEL[0]===SEL[1] ? esc(s.p[SEL[0]]) : esc(s.p[SEL[0]])+' → '+esc(s.p[SEL[1]]);
  const v=rangeValue(a,s,idx), b=rangeValue(a,s,oth);
  let h=`<div class="selc"><div class="selh"><b>Picked: ${lbl}</b> <span>(${idx.length} period${idx.length>1?'s':''})</span><button id="selX">Clear</button></div>`+
    `<div class="sub">${esc(a.metric)}${esc(unitL(a.unit))}: <b>${fV(a,v)}</b> vs <b>${fV(a,b)}</b> in the other ${oth.length} periods${v!=null&&b?' (× '+(v/b).toFixed(2)+')':''}. `+
    `${SEL[2]?'Tap a week to start again.':'Tap another week to make a range.'} Descriptive only: no test or verdict for a picked period.</div>`;
  // entities: excess against what their own other periods predict
  const rate = !!s.rden || a.mtype==='mean';
  const scale = rate ? (sumAt(s.rden||s.den,oth)>0 ? sumAt(s.rden||s.den,idx)/sumAt(s.rden||s.den,oth) : 0) : (oth.length ? idx.length/oth.length : 0);
  Object.entries(W.ent||{}).forEach(([e,d])=>{
    const rows = d.ids.map((id,k)=>{ let r=0,o=0; d.w[k].forEach(([i,q])=>{ if(i>=SEL[0]&&i<=SEL[1]) r+=q; else o+=q; }); return {id, r, exp:o*scale, ex:r-o*scale}; })
      .filter(x=>x.r>0).sort((p,q)=>q.ex-p.ex);
    const gross = sumAt(s.rnum,idx) - sumAt(s.rnum,oth)*scale;      // the segment's net rise in the picked period
    h+=`<h3>${esc(e)}: who holds the rise in the picked period</h3>`;
    if(!rows.length||gross<=0){ h+='<div class="empty">No rise in the picked period (it is at or below what the other periods predict).</div>'; return; }
    h+=`<div class="wrap"><table><tr><th>${esc(e)}</th><th class="num">picked</th><th class="num">expected</th><th class="num">excess</th><th class="num">share</th></tr>`+
      rows.slice(0,M.cfg.conc_list||10).map(x=>`<tr><td class="id" title="${esc(x.id)}">${esc(x.id)}</td><td class="num">${fN(x.r)}</td><td class="num">${fN(x.exp)}</td><td class="num">${fN(x.ex)}</td><td class="num">${fS(x.ex/gross)}</td></tr>`).join('')+'</table></div>'+
      `<div class="sub">Among the top ${M.cfg.conc_list||10} ${esc(e)} of each period. Expected = their events in the other periods, scaled to the picked one. Share = of the segment's rise (${fN(gross)} events above expected).</div>`;
  });
  Object.entries(W.drill||{}).forEach(([col,kids])=>{
    h+=`<h3>Inside, by ${esc(col)}: picked vs other periods</h3><div class="wrap"><table><tr><th>${esc(col)}</th><th class="num">n</th><th class="num">picked</th><th class="num">other</th><th class="num">×</th></tr>`+
      kids.map(k=>{ const nn=sumAt(k.n,idx), am=sumAt(k.amt,idx);
        const val=(ix)=> k.den ? (sumAt(k.den,ix)>0?sumAt(k.num,ix)/sumAt(k.den,ix):null) : (ix.length?sumAt(k.num,ix)/ix.length:null);
        const pv=val(idx), ov=val(oth), thin = !(nn>=M.cfg.min_n || (M.cfg.min_amt!=null && am>M.cfg.min_amt));
        const f = q => q==null ? '–' : (a.mtype==='rate' ? fP(q) : fN(q));
        return `<tr><td class="id" title="${esc(k.v)}">${esc(k.v)}</td><td class="num">${fN(nn)}</td>`+(thin?'<td class="num" colspan="3" style="color:var(--mut)">thin</td>':
          `<td class="num">${f(pv)}</td><td class="num">${f(ov)}</td><td class="num">${pv!=null&&ov?(pv/ov).toFixed(2):'–'}</td>`)+'</tr>'; }).join('')+'</table></div>';
  });
  return h+'</div>';
}
function draw(){
  const a=CUR;
  $('#mH').innerHTML = `<div class="mt">${esc(title(a))} <span>· ${esc(a.metric)}${esc(unitL(a.unit))}${a.stat==='share'?' (share)':''}</span></div>
    <div class="sub">${esc(a.timeframe)}${a.period?' · '+esc(a.period):''} · ${a.test==='z'?'z-score':a.test==='fisher'?'Fisher exact, one-sided':'rank test, one-sided'}</div>`;
  let h = `<div class="ev">${evidence(a)}</div>`;
  const C=a.conc||{}, ents=Object.keys(C);
  if(a.label==='few'){ const d=C[a.driven_by], w=d.without||{};
    h+=`<div class="verdict few">Driven by few: ${esc(a.driven_by)} ${esc(d.few.ids.join(', '))}<span>They hold ${shareTxt(d.few.share)}. Without them: ${a.test==='z'?'z '+(w.z==null?'–':w.z.toFixed(1)):'q '+fQ(w.q)+(w.value!=null?' ('+fV(a,w.value)+' vs '+fV(a,w.base)+')':'')} → no alarm.</span></div>`; }
  else if(a.label==='broad') h+=`<div class="verdict broad">Broad<span>${ents.length?'No group of ≤ '+M.cfg.conc_max+' '+ents.join(' / ')+' explains it: it still fires without the top ones, or the rise is spread.':''}</span></div>`;
  if(a.all_metrics && a.all_metrics.length){
    h+=`<h3>Every metric for ${a.tf_type==='combo'?'this combination':esc(a.seg)+' = '+esc(a.val)} (${esc(a.timeframe)})</h3><div class="wrap"><table><tr><th>metric</th>${a.tf_type==='calendar'?'<th>period</th>':''}<th class="num">value</th><th class="num">normal</th><th class="num">×</th><th class="num">${a.tf_type==='calendar'?'z':'q'}</th>${IMPL?'<th class="num">above normal</th>':''}<th></th></tr>`+
      a.all_metrics.slice().sort((p,r)=>(r.fires-p.fires)||((r.z??0)-(p.z??0))).map(r=>{ const pc = r.mtype==='rate'||r.stat==='share', f=v=>v==null?'–':pc?fP(v):fN(v);
        return `<tr class="${r.fires?'up':''}"><td>${esc(r.metric)}${esc(unitL(r.unit||'rows'))}${r.stat==='share'?' (share)':''}</td>${a.tf_type==='calendar'?'<td>'+esc(r.period||'')+'</td>':''}<td class="num">${f(r.value)}</td><td class="num">${f(r.base)}</td><td class="num">${r.value!=null&&r.base?(r.value/r.base).toFixed(2):'–'}</td>`+
          `<td class="num">${a.tf_type==='calendar'?(r.z==null?'–':r.z>=99?'∞':r.z.toFixed(1)):fQ(r.q)}</td>${IMPL?'<td class="num">'+(r.impact_excess==null?'–':fN(r.impact_excess))+'</td>':''}<td>${r.fires?'<b class="upt">↑ alarm</b>':''}</td></tr>`; }).join('')+'</table></div>';
  }
  if(a.hidden_below && a.hidden_below.length) h+=`<div class="sub" style="margin-top:8px">Also explains (hidden): ${a.hidden_below.map(esc).join('; ')}.</div>`;
  if(a.series){
    const alts = ents.filter(e=>C[e].series);
    h+='<h3>History</h3>';
    if(alts.length) h+=`<div class="seg" id="alt"><button data-e="" class="${!ALT?'on':''}">All</button>`+alts.map(e=>`<button data-e="${esc(e)}" class="${ALT===e?'on':''}">Without top ${esc(e)}</button>`).join('')+'</div>';
    h+=`<div class="tk">${takeaway(a, ALT)}</div>`;
    if(ALT){ const al=C[ALT].series.v, s=a.series, same=s.v.slice(0,s.p.length-s.rec).every((v,i)=>v==null?al[i]==null:al[i]!=null&&Math.abs(v-al[i])<1e-9);
      h+=`<div class="altc">Blue: without ${esc(C[ALT].few.ids.join(', '))}.${same?' Before the scored periods the line is the same without them.':''}</div>`; }
    h+=`<div class="ch">${chart(a, ALT?C[ALT].series:null, SEL)}</div>`;
    h+=`<div class="sub">Grey band = normal range (up to the alarm level). Orange = the scored periods.${a.weeks?' Tap a week to see what drove it; tap a second week for a range.':''}</div>`;
    h+=selHtml(a);
  }
  ents.forEach(e=>{ const d=C[e];
    h+=`<h3>${esc(e)}: who holds the rise</h3>`;
    if(!d.top.length){ h+='<div class="empty">No excess to split.</div>'; return; }
    const few=new Set(d.few?d.few.ids:[]);
    h+=`<div class="wrap"><table><tr><th>${esc(e)}</th><th class="num">recent</th><th class="num">expected</th><th class="num">excess</th><th class="num">share</th></tr>`+
      d.top.map(r=>`<tr class="${few.has(r.id)?'fewrow':''}"><td class="id" title="${esc(r.id)}">${esc(r.id)}</td><td class="num">${fN(r.recent)}</td><td class="num">${fN(r.expected)}</td><td class="num">${fN(r.excess)}</td><td class="num">${fS(r.share)}</td></tr>`).join('')+'</table></div>';
    if(d.few){ const w=d.without||{}; h+=`<div class="sub">Top ${d.few.ids.length} hold ${shareTxt(d.few.share)}. Without them: ${a.test==='z'?'z '+(w.z==null?'–':w.z.toFixed(1)):'q '+fQ(w.q)} → ${w.fires?'<b>still an alarm</b>':'<b>no alarm</b>'}.</div>`; }
    else h+=`<div class="sub">No group of ≤ ${M.cfg.conc_max} (each with ≥ ${M.cfg.conc_min_events} recent events) holds ${Math.round(M.cfg.conc_share*100)}% of the rise.</div>`;
  });
  if(a.drill){
    h+='<h3>Inside '+esc(a.seg)+' = '+esc(a.val)+'</h3>';
    Object.entries(a.drill).forEach(([col,rows])=>{
      h+=`<div class="sub" style="margin:6px 0 2px"><b>by ${esc(col)}</b></div><div class="wrap"><table><tr><th>${esc(col)}</th><th class="num">n</th><th class="num">${a.tf_type==='calendar'?esc(a.period||'recent'):'recent'}</th><th class="num">base</th><th class="num">× base</th></tr>`+
        rows.map(r=>`<tr><td class="id" title="${esc(r.v)}">${esc(r.v)}</td><td class="num">${fN(r.n)}</td>`+(r.thin?'<td class="num" colspan="3" style="color:var(--mut)">thin (under the volume gate)</td>':
`<td class="num">${a.mtype==='rate'?fP(r.value):fN(r.value)}</td><td class="num">${a.mtype==='rate'?fP(r.base):fN(r.base)}</td><td class="num">${r.lift==null?'–':r.lift.toFixed(2)}</td>`)+'</tr>').join('')+'</table></div>';
    });
  }
  const old=document.querySelector('#mB .ch'), keep=old&&DRAWN===a ? old.scrollLeft : null;
  $('#mB').innerHTML = h;
  const ch=document.querySelector('#mB .ch');
  if(ch) ch.scrollLeft = keep!=null ? keep : ch.scrollWidth;          // open on the newest periods
  DRAWN=a;
  document.querySelectorAll('#alt button').forEach(b=>b.onclick=()=>{ ALT=b.dataset.e||null; draw(); });
  document.querySelectorAll('#mB .hit').forEach(r=>r.onclick=()=>{ const i=+r.dataset.i;
    SEL = (!SEL||SEL[2]) ? [i,i,false] : [Math.min(SEL[0],i), Math.max(SEL[0],i), true]; draw(); });
  const sx=document.getElementById('selX'); if(sx) sx.onclick=()=>{ SEL=null; draw(); };
}
</script></body></html>
"""
