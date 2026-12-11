"""Tests for segment_monitor on a local Spark (needs pyspark + java), with planted cases.

Run:  python python/monitoring/tests/test_segment_monitor.py

Fake transactions, 1 Jun - 31 Oct 2026, about 600 a day. Planted (as of 31 Oct 2026):
  broad      region = south: suspicious rate x4 in the last 7 days, spread over many clients and sellers
  few-seller channel = web: seller S_BAD adds flagged transactions in the last 7 days
  few-client product = c: client C_777 adds 300 transactions in the week of 19 Oct (last complete week)
  drop       region = central: volume halves in the last week          -> must NOT fire (increases only)
  thin       channel = kiosk: 1 flagged transaction in the last 7 days  -> must NOT fire (volume gate)
  amount     channel = app: daily amount x3 in the last 7 days          -> rank test
  old spike  region = north: suspicious rate x5 on 20-26 Aug            -> fires only as of 26 Aug
  immature   fpd30 observable only for loans older than 30 days
  hotspot    age 50+ x Tay Ninh x iphone17_orange: 10 a day in the last 7 days hitting bad rules, 30M approved
             each, over many clients and sellers -> top combination; Tay Ninh x iphone17_orange hidden behind it
"""
import os, sys, re, json, tempfile
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
import numpy as np
import pandas as pd
import segment_monitor as sm

R = []
def ok(name, cond, extra=''):
    R.append(('PASS' if cond else 'FAIL', name, extra))

def raises(fn, text):
    try:
        fn()
    except Exception as e:
        return text in str(e)
    return False

TMP = tempfile.mkdtemp(prefix='segment_monitor_test_')
AS_OF = '2026-10-31'

# ---------------------------------------------------------------- data
def make_data(seed=7):
    rng = np.random.default_rng(seed)
    days = pd.date_range('2026-06-01', AS_OF)
    asof = pd.Timestamp(AS_OF)
    rows = []
    for d in days:
        n = rng.poisson(600)
        recent7 = d > asof - pd.Timedelta(days=7)
        lastwk = pd.Timestamp('2026-10-19') <= d <= pd.Timestamp('2026-10-25')
        ch = rng.choice(['app', 'web', 'partner'], n, p=[.55, .3, .15])
        rg = rng.choice(['north', 'south', 'central'], n, p=[.4, .35, .25])
        if lastwk:                                           # central volume halves in the last complete week
            keep = (rg != 'central') | (rng.random(n) < .5)
            ch, rg, n = ch[keep], rg[keep], keep.sum()
        pr = rng.choice(['a', 'b', 'c'], n, p=[.5, .3, .2])
        cl = rng.integers(1, 20000, n).astype(str)
        se = np.char.add('S', rng.integers(1, 400, n).astype(str))
        ps = np.full(n, .02)
        ps[(rg == 'south') & recent7] = .08
        ps[(rg == 'north') & (pd.Timestamp('2026-08-20') <= d <= pd.Timestamp('2026-08-26'))] = .10
        amt = rng.lognormal(15, .5, n)
        amt[(ch == 'app') & recent7] *= 3
        df = pd.DataFrame({'txn_date': d.date(), 'channel': ch, 'region': rg, 'product': pr, 'client_id': cl,
                           'seller_id': se, 'f_susp': (rng.random(n) < ps).astype(int), 'amount': amt,
                           'f_pd30': (rng.random(n) < .04).astype(int),
                           'f_pd30_obs': int(d <= asof - pd.Timedelta(days=30))})
        rows.append(df)
        if recent7:                                          # the hotspot
            rows.append(pd.DataFrame({'txn_date': d.date(), 'channel': rng.choice(['app', 'web', 'partner'], 10),
                                      'region': rng.choice(['north', 'south', 'central'], 10), 'product': rng.choice(['a', 'b', 'c'], 10),
                                      'client_id': np.char.add('H', rng.integers(1, 5000, 10).astype(str)),
                                      'seller_id': np.char.add('S', rng.integers(1, 400, 10).astype(str)),
                                      'f_susp': 0, 'amount': 30e6, 'f_pd30': 0, 'f_pd30_obs': 0,
                                      'age_band': '50+', 'province': 'Tay Ninh', 'model': 'iphone17_orange',
                                      'status': 'approved', 'n_bad_rules': 2, 'n_appl_30d': 1}))
        if recent7:                                          # S_BAD in web: 12 flagged a day
            rows.append(pd.DataFrame({'txn_date': d.date(), 'channel': 'web', 'region': rng.choice(['north', 'central'], 12),
                                      'product': 'a', 'client_id': rng.integers(1, 20000, 12).astype(str),
                                      'seller_id': 'S_BAD', 'f_susp': 1, 'amount': rng.lognormal(15, .5, 12),
                                      'f_pd30': 0, 'f_pd30_obs': 0}))
        if lastwk:                                           # C_777 in product c: 300 in the week
            k = 43 if d < pd.Timestamp('2026-10-25') else 42
            rows.append(pd.DataFrame({'txn_date': d.date(), 'channel': 'app', 'region': 'north', 'product': 'c',
                                      'client_id': 'C_777', 'seller_id': rng.choice(['S1', 'S2'], k), 'f_susp': 0,
                                      'amount': rng.lognormal(15, .5, k), 'f_pd30': 0, 'f_pd30_obs': 1}))
        if d == asof:                                        # kiosk: one flagged transaction
            rows.append(pd.DataFrame({'txn_date': [d.date()], 'channel': ['kiosk'], 'region': ['south'], 'product': ['a'],
                                      'client_id': ['K1'], 'seller_id': ['S9'], 'f_susp': [1], 'amount': [1e6],
                                      'f_pd30': [0], 'f_pd30_obs': [0]}))
    out = pd.concat(rows, ignore_index=True)
    r2 = np.random.default_rng(seed + 1)                      # fraud-style columns for every other row
    n = len(out)
    fill = {'age_band': r2.choice(['<30', '30-49', '50+'], n, p=[.45, .4, .15]),
            'province': r2.choice(['HCM', 'Ha Noi', 'Tay Ninh', 'Da Nang'], n, p=[.4, .35, .1, .15]),
            'model': r2.choice(['iphone17_orange', 'galaxy_s25', 'oppo_a5', 'iphone16'], n, p=[.1, .3, .4, .2]),
            'status': r2.choice(['approved', 'rejected'], n, p=[.85, .15]),
            'n_bad_rules': (r2.random(n) < .05).astype(int), 'n_appl_30d': r2.poisson(1, n)}
    for c, v in fill.items():
        if c not in out.columns:
            out[c] = v
        else:
            out[c] = out[c].where(out[c].notna(), pd.Series(v, index=out.index))
    out['n_bad_rules'] = out['n_bad_rules'].astype(int); out['n_appl_30d'] = out['n_appl_30d'].astype(int)
    return out

DF = make_data()

CONFIG = {
    'title': 'Test segment monitor',
    'out_path': os.path.join(TMP, 'report.html'),
    'data': 'select * from txn_test',
    'date_col': 'txn_date',
    'as_of': AS_OF,
    'segments': ['channel', 'region', 'product', ['channel', 'region']],
    'entities': ['client_id', 'seller_id'],
    'amount_col': 'amount',
    'impact': {'col': 'amount', 'where': "status = 'approved'", 'label': 'approved amount'},
    'metrics': [
        {'name': 'susp', 'type': 'rate', 'flag': 'f_susp', 'units': ['rows', 'client_id']},
        {'name': 'volume', 'type': 'count'},
        {'name': 'amount', 'type': 'sum', 'col': 'amount'},
        {'name': 'fpd30', 'type': 'rate', 'flag': 'f_pd30', 'base': 'f_pd30_obs', 'min_mature': 0.8},
        {'name': 'bad_rule', 'type': 'rate', 'flag': 'n_bad_rules > 0'},
        {'name': 'repeat', 'type': 'rate', 'flag': 'n_appl_30d >= 3'},
        {'name': 'hot_model', 'type': 'count', 'where': "model = 'iphone17_orange'"},
    ],
    'timeframes': [
        {'type': 'calendar', 'gran': 'weekly'},
        {'type': 'rolling', 'recent_days': 7, 'base_days': [8, 35]},
        {'type': 'peers', 'recent_days': 7},
    ],
    'combos': {'cols': ['age_band', 'province', 'model', 'channel'], 'max_depth': 3, 'recent_days': 7, 'base_days': [8, 35]},
}

# ---------------------------------------------------------------- config checks (no Spark)
def bad(**kw):
    c = dict(CONFIG); c.update(kw); return lambda: sm.check_config(c)
ok('config: unknown key', raises(bad(foo=1), 'Unknown CONFIG key(s): foo'))
ok('config: unknown setting', raises(bad(settings={'zz': 1}), 'Unknown setting(s): zz'))
ok('config: metric type', raises(bad(metrics=[{'name': 'x', 'type': 'avg'}]), "type must be one of count, rate, sum, mean"))
ok('config: rate needs flag', raises(bad(metrics=[{'name': 'x', 'type': 'rate'}]), "needs 'flag'"))
ok('config: rolling base_days after recent', raises(bad(timeframes=[{'type': 'rolling', 'recent_days': 7, 'base_days': [5, 20]}]),
                                                     'recent_days < from <= to'))
ok('config: min_amt needs amount_col', raises(bad(amount_col=None, settings={'min_amt': 5}), "needs CONFIG['amount_col']"))
ok('config: segment twice', raises(bad(segments=['channel', 'channel']), 'appear twice'))

# ---------------------------------------------------------------- dates
ok('periods: as of Sat 31 Oct, the last complete week is 19-25 Oct',
   sm.complete_periods(pd.Timestamp(AS_OF), 'weekly', 2) == [pd.Timestamp('2026-10-12'), pd.Timestamp('2026-10-19')])
ok('periods: as of Sun 1 Nov, the week of 26 Oct counts',
   sm.complete_periods(pd.Timestamp('2026-11-01'), 'weekly', 1) == [pd.Timestamp('2026-10-26')])
ok('periods: as of 31 Oct (last day), October counts', sm.complete_periods(pd.Timestamp(AS_OF), 'monthly', 1) == [pd.Timestamp('2026-10-01')])

# ---------------------------------------------------------------- statistics vs scipy
try:
    from scipy import stats as ss
    tabs = [(12, 5, 3, 40), (0, 10, 5, 5), (30, 970, 10, 990), (5, 0, 0, 5), (200, 4800, 150, 4850)]
    pf = sm.fisher_greater(*[np.array(c) for c in zip(*tabs)])
    ok('stats: Fisher one-sided = scipy', np.allclose(pf, [ss.fisher_exact([[a, b], [c, d]], alternative='greater')[1] for a, b, c, d in tabs], rtol=1e-9))
    rng = np.random.default_rng(1)
    x, y = rng.normal(1, 1, 7), rng.normal(0, 1, 28)
    xt, yt = np.round(rng.normal(1, 1, 14), 1), np.round(rng.normal(0, 1, 40), 1)      # ties -> approximation
    ok('stats: rank test = scipy (exact up to 40 days without ties, else the normal approximation)',
       abs(sm.mannwhitney_greater(x, y) - ss.mannwhitneyu(x, y, alternative='greater', method='exact').pvalue) < 1e-12 and
       abs(sm.mannwhitney_greater(xt, yt) - ss.mannwhitneyu(xt, yt, alternative='greater', method='asymptotic').pvalue) < 1e-9)
    ps = rng.random(50)
    ok('stats: BH q = scipy', np.allclose(sm.bh_qvalues(ps), ss.false_discovery_control(ps)))
    ok('stats: z of p', abs(sm.z_of_p(0.025) - 1.959964) < 1e-5)
except ImportError:
    R.append(('SKIP', 'stats vs scipy', 'scipy not installed'))

# ---------------------------------------------------------------- Spark runs
try:
    from pyspark.sql import SparkSession
except ImportError:
    R.append(('SKIP', 'Spark runs', 'pyspark not installed'))
    SparkSession = None

if SparkSession is not None:
    spark = SparkSession.builder.master('local[2]').config('spark.ui.enabled', 'false') \
        .config('spark.sql.shuffle.partitions', '4').getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    spark.createDataFrame(DF).createOrReplaceTempView('txn_test')

    buf = []
    r = sm.run_segment_monitor(CONFIG, spark=spark, dry_run=True, log=buf.append)
    out = '\n'.join(buf)
    ok('dry run: plan and windows printed, nothing written',
       r['ok'] and 'recent 2026-10-25..2026-10-31 vs base 2026-09-27..2026-10-24' in out and 'select * from txn_test' in out
       and not os.path.exists(CONFIG['out_path']), out[-600:])

    buf = []
    r = sm.run_segment_monitor(CONFIG, spark=spark, log=buf.append)
    LOG = '\n'.join(buf)
    ok('run: ok, report written', r['ok'] and os.path.exists(CONFIG['out_path']), r.get('error'))
    al = r['alarms']
    find = lambda **kw: al[np.logical_and.reduce([al[k] == v for k, v in kw.items()])] if len(al) else al

    s7 = find(timeframe='7d vs 8-35d', metric='susp', unit='rows', segment='region', value_of_segment='south')
    ok('broad: south suspicious rate fires on 7 vs 8-35 days, labelled Broad',
       len(s7) == 1 and s7['label'].iloc[0] == 'broad', s7[['label', 'q', 'or']].to_dict('records') if len(s7) else list(al['akey'][:15]))
    sp = find(timeframe='peers 7d', metric='susp', segment='region', value_of_segment='south')
    ok('broad: south also fires against its peers (north, central)', len(sp) == 1 and sp['label'].iloc[0] == 'broad')
    wc = find(timeframe='7d vs 8-35d', metric='susp', unit='rows', segment='channel+region', value_of_segment='web | central')
    ok('few: web | central suspicious rate fires, driven by seller S_BAD',
       len(wc) == 1 and wc['label'].iloc[0] == 'few' and wc['driven_by'].iloc[0] == 'seller_id' and wc['entities'].iloc[0] == 'S_BAD',
       wc[['label', 'driven_by', 'entities']].to_dict('records') if len(wc) else '')
    w7 = find(timeframe='7d vs 8-35d', metric='susp', unit='rows', segment='channel', value_of_segment='web')
    ok('broad + few inside: web fires, S_BAD holds most of its excess, but web (with south x4) still fires without S_BAD',
       len(w7) == 1 and w7['label'].iloc[0] == 'broad', w7[['label', 'entities']].to_dict('records') if len(w7) else '')
    pc = find(timeframe='weekly', metric='volume', unit='rows', segment='product', value_of_segment='c')
    ok('few: product c volume fires in the week of 19 Oct, driven by client C_777',
       len(pc) >= 1 and pc['period'].iloc[0] == 'wk 2026-10-19' and pc['label'].iloc[0] == 'few'
       and pc['entities'].iloc[0] == 'C_777', pc[['period', 'stat', 'z', 'label', 'entities']].to_dict('records') if len(pc) else '')
    ok('increase only: central (volume halved) never fires', find(segment='region', value_of_segment='central', metric='volume').empty)
    ok('volume gate: kiosk (1 transaction) never fires', find(value_of_segment='kiosk').empty)
    am = find(timeframe='7d vs 8-35d', metric='amount', segment='channel', value_of_segment='app')
    ok('rank test: app daily amount x3 fires', len(am) == 1 and am['test'].iloc[0] == 'rank')
    no = find(segment='region', value_of_segment='north', metric='susp')
    ok('as of 31 Oct: the August north spike is out of every window (north only alarms through S_BAD)',
       len(no) and (no['label'] == 'few').all() and (no['entities'] == 'S_BAD').all(), no[['timeframe', 'label', 'entities']].to_dict('records'))
    ok('immature: fpd30 rolling not tested (recent window not observable)', 'fpd30 / 7d vs 8-35d: recent window not mature' in LOG)
    sc = r['scored']
    fp = sc[(sc['metric'] == 'fpd30') & (sc['timeframe'] == 'weekly')]
    ok('immature: fpd30 weekly scores only matured weeks (latest scored is before October)',
       len(fp) and pd.to_datetime(fp['period']).max() < pd.Timestamp('2026-10-01'), fp['period'].max() if len(fp) else '')
    ok('distinct clients: south also fires by client_id', len(find(metric='susp', unit='client_id', segment='region', value_of_segment='south')) >= 1)

    # numbers = plain pandas
    D = DF.copy(); D['txn_date'] = pd.to_datetime(D['txn_date'])
    asof = pd.Timestamp(AS_OF)
    rec = D[(D.txn_date > asof - pd.Timedelta(days=7))]
    base = D[(D.txn_date >= asof - pd.Timedelta(days=34)) & (D.txn_date <= asof - pd.Timedelta(days=7))]
    a_, n_ = rec[rec.region == 'south'].f_susp.sum(), (rec.region == 'south').sum()
    c_, m_ = base[base.region == 'south'].f_susp.sum(), (base.region == 'south').sum()
    row = s7.iloc[0] if len(s7) else None
    ok('pandas: south 2x2 table and p are exactly the plain-pandas ones',
       row is not None and (row['a'], row['b'], row['c'], row['d']) == (a_, n_ - a_, c_, m_ - c_)
       and abs(row['p'] - sm.fisher_greater([a_], [n_ - a_], [c_], [m_ - c_])[0]) < 1e-12,
       (row[['a', 'b', 'c', 'd']].tolist() if row is not None else None, (a_, n_ - a_, c_, m_ - c_)))
    D['w'] = D.txn_date - pd.to_timedelta(D.txn_date.dt.weekday, 'D')
    per = sm.complete_periods(asof, 'weekly', 29)
    tot = D.groupby('w').size().reindex(per).fillna(0)
    c = D[D['product'] == 'c'].groupby('w').size().reindex(per).fillna(0)
    c7 = D[(D['product'] == 'c') & (D.client_id == 'C_777')].groupby('w').size().reindex(per).fillna(0)
    def zlast3(v):
        b = v.iloc[:-3][c.iloc[:-3] >= 4]
        return (v.iloc[-1] - b.mean()) / b.std()          # 19 Oct = the last complete week (lag 1)
    z = zlast3(c / tot)
    z2 = zlast3((c - c7) / (tot - c7))
    pcz = pc[pc['stat'] == 'share']
    ok('pandas: product c weekly share z is the plain-pandas z', len(pcz) and abs(pcz['z'].iloc[0] - z) < 1e-9, (pcz['z'].tolist(), z))
    H = open(CONFIG['out_path'], encoding='utf-8').read()
    P = json.loads(re.search(r'const D = (\{.*?\});\nconst M', H, re.S).group(1))
    pa = [a for a in P['alarms'] if a['akey'] == pc['akey'].iloc[0]][0]
    ok('pandas: without C_777 the z is the plain-pandas z, and below the threshold',
       abs(pa['conc']['client_id']['without']['z'] - round(z2, 2)) < 0.006 and z2 < 2, (pa['conc']['client_id'].get('without'), z2))
    bw = [a for a in P['alarms'] if a['akey'] == w7['akey'].iloc[0]][0] if len(w7) else None
    ok('report: web shows S_BAD as the top seller with most of the excess, and "still an alarm" without it',
       bw is not None and bw['conc']['seller_id']['top'][0]['id'] == 'S_BAD' and bw['conc']['seller_id']['top'][0]['share'] > 0.5
       and bw['conc']['seller_id']['without']['fires'] is True)
    shares = [r['share'] for a in P['alarms'] for d in (a['conc'] or {}).values() for r in d['top'] if r['share'] is not None]
    wcs = [a for a in P['alarms'] if a['akey'] == wc['akey'].iloc[0]][0]['conc']['seller_id']
    ok('share of the net rise: S_BAD holds most of web | central (C_777 59% of product c), shares can pass 100%',
       wcs['top'][0]['id'] == 'S_BAD' and wcs['top'][0]['share'] > 0.5 and abs(pa['conc']['client_id']['top'][0]['share'] - 0.59) < 0.02
       and max(shares) > 0, (wcs['top'][0], pa['conc']['client_id']['top'][0]))
    wcw = [a for a in P['alarms'] if a['seg'] == 'channel+region' and a['val'] == 'web | central' and a['timeframe'] == 'weekly'
           and a['unit'] == 'rows' and a['metric'] == 'susp']
    ok('min events: clients with 1 flag each never make "few" (web | central weekly)',
       len(wcw) == 1 and wcw[0]['conc']['client_id']['few'] is None and wcw[0]['label'] == 'few' and wcw[0]['driven_by'] == 'seller_id',
       wcw[0]['conc']['client_id']['few'] if wcw else 'no alarm')
    ok('weeks: calendar alarms carry per-week entities and sub-segments (C_777 among product c clients)',
       pa.get('weeks') and 'C_777' in pa['weeks']['ent']['client_id']['ids'] and 'channel' in pa['weeks']['drill']
       and len(pa['series']['num']) == len(pa['series']['p']))
    ok('report: drill-down inside an alarm (south split by channel and product)',
       any(a['seg'] == 'region' and a['val'] == 'south' and a['drill'] and 'channel' in a['drill'] for a in P['alarms']))
    # impact, every metric, combinations
    south = [a for a in P['alarms'] if a['akey'] == s7['akey'].iloc[0]][0]
    imp_s = rec[(rec.region == 'south') & (rec.status == 'approved')].amount.sum()
    ok('impact: south approved amount in the recent window = plain pandas', abs(south['impact'] - imp_s) < 1, (south['impact'], imp_s))
    ok('every metric: the south panel lists all metrics x units of that timeframe',
       {r['metric'] for r in south['all_metrics']} >= {'susp', 'volume', 'bad_rule', 'repeat', 'hot_model', 'amount'})
    cmb = r['combos']
    first = P['combos'][0] if P['combos'] else {}
    top1 = cmb[(cmb['combination'] == first.get('val')) & (cmb['metric'] == 'bad_rule')].iloc[0] if first else None
    ok('combinations: the first card is 50+ x Tay Ninh x iphone17_orange, rising on bad_rule (and volume), > 1.5B above normal',
       first.get('val') == 'age_band = 50+ · province = Tay Ninh · model = iphone17_orange' and 'bad_rule' in first['metrics_up']
       and first['impact_excess'] > 1.5e9, [(c['val'], c['metrics_up'], round(c['impact_excess'] / 1e6)) for c in P['combos'][:5]])
    ok('combinations: one card per combination', len({c['val'] for c in P['combos']}) == len(P['combos']))
    par = cmb[(cmb['combination'] == 'province = Tay Ninh · model = iphone17_orange') & (cmb['metric'] == 'bad_rule')]
    ok('combinations: the broader Tay Ninh x iphone17_orange fires but is hidden behind the specific one',
       len(par) == 1 and bool(par['fires'].iloc[0]) and not bool(par['shown'].iloc[0])
       and par['explained_by'].iloc[0] == top1['combination'], par[['fires', 'shown', 'explained_by']].to_dict('records'))
    hc = rec[(rec.age_band == '50+') & (rec.province == 'Tay Ninh') & (rec.model == 'iphone17_orange')]
    hb = base[(base.age_band == '50+') & (base.province == 'Tay Ninh') & (base.model == 'iphone17_orange')]
    exp_tab = ((hc.n_bad_rules > 0).sum(), (hc.n_bad_rules == 0).sum(), (hb.n_bad_rules > 0).sum(), (hb.n_bad_rules == 0).sum())
    ok('combinations: the 2x2 table = plain pandas', (top1['a'], top1['b'], top1['c'], top1['d']) == exp_tab,
       ((top1['a'], top1['b'], top1['c'], top1['d']), exp_tab))
    ok('combinations: spread over many clients -> Broad', first.get('label') == 'broad', first.get('label'))
    pc1 = first
    ok('combinations: its panel data has every metric, the entities, and the hidden broader ones',
       {x['metric'] for x in pc1['all_metrics']} >= {'bad_rule', 'repeat', 'hot_model', 'susp'} and pc1['conc']['client_id']['top'] is not None
       and 'province = Tay Ninh · model = iphone17_orange' in pc1['hidden_below'])
    # minimum hits + cache
    ok('min hits: every alarm has at least 5 hits; the data is read and cached once',
       (al['hits'] >= 5).all() and 'data read and cached' in LOG, al.loc[al['hits'] < 5, ['akey', 'hits']].head().to_dict('records'))
    cq = dict(CONFIG, out_path=os.path.join(TMP, 'hits.html'), metrics=[CONFIG['metrics'][0]], combos=None, entities=[],
              timeframes=[CONFIG['timeframes'][1]], settings={'min_hits': 200})
    rq = sm.run_segment_monitor(cq, spark=spark, log=lambda *a: None)
    Hq = open(cq['out_path'], encoding='utf-8').read()
    Pq = json.loads(re.search(r'const D = (\{.*?\});\nconst M', Hq, re.S).group(1))
    sq = [x for x in Pq['few_hits'] if x['seg'] == 'region' and x['val'] == 'south' and x['unit'] == 'rows']
    ok('min hits: at 200, south (about 120 flagged) is not an alarm but listed under "too few hits"',
       rq['ok'] and not ((rq['alarms']['value_of_segment'] == 'south') & (rq['alarms']['unit'] == 'rows')).any()
       and len(sq) == 1 and 50 < sq[0]['hits'] < 200, sq)
    # alarm_keys: SQL that finds the rows again
    K = r['alarm_keys']
    kw = K[(K['kind'] == 'alarm') & (K['segment'] == 'channel+region') & (K['value_of_segment'] == 'web | central')
           & (K['timeframe'] == 'weekly') & (K['metric'] == 'susp') & (K['unit'] == 'rows')]
    ok('keys: one row per alarm and shown combination, a column per segment / combination column, dates, SQL',
       len(K) == len(al) + len(P['combos']) and {'channel', 'region', 'product', 'age_band', 'province', 'model', 'date_from', 'date_to',
                                                 'join_sql', 'where_sql', 'flag_sql', 'few_sql', 'alarm_id'} <= set(K.columns)
       and len(kw) == 1 and kw['channel'].iloc[0] == 'web' and kw['region'].iloc[0] == 'central' and pd.isna(kw['product'].iloc[0]),
       (len(K), len(al), len(P['combos']), sorted(K.columns), len(kw)))
    kr = kw.iloc[0]
    ok('keys: where_sql / join_sql / few_sql read as intended',
       kr['where_sql'] == "channel = 'web' and region = 'central' and to_date(txn_date) between '2026-10-19' and '2026-10-25'"
       and kr['join_sql'] == 't.channel = a.channel and t.region = a.region and to_date(t.txn_date) between a.date_from and a.date_to'
       and kr['flag_sql'] == 'f_susp = 1' and kr['few_sql'] == "seller_id in ('S_BAD')", kr[['where_sql', 'join_sql', 'flag_sql', 'few_sql']].to_dict())
    al_w = al[al['akey'] == '|'.join(['weekly', 'susp', 'rows', 'channel+region', 'web | central'])].iloc[0]
    n_all, n_flag = spark.sql(f"select count(*), sum(case when {kr['flag_sql']} then 1 else 0 end) from txn_test where {kr['where_sql']}").first()
    ok('keys: where_sql on the data gives exactly the alarm\'s rows and flags', (n_all, n_flag) == (al_w['den'], al_w['num']),
       ((n_all, n_flag), (al_w['den'], al_w['num'])))
    spark.createDataFrame(K[['alarm_id', 'channel', 'region', 'date_from', 'date_to']].astype({'channel': str, 'region': str})).createOrReplaceTempView('keys_test')
    n_join = spark.sql(f"select count(*) from txn_test t join (select * from keys_test where alarm_id = '{kr['alarm_id']}') a on {kr['join_sql']}").first()[0]
    n_few = spark.sql(f"select count(*) from txn_test where {kr['where_sql']} and {kr['flag_sql']} and {kr['few_sql']}").first()[0]
    sb = D[(D.seller_id == 'S_BAD') & (D.channel == 'web') & (D.region == 'central') & (D.f_susp == 1)
           & (D.txn_date >= '2026-10-19') & (D.txn_date <= '2026-10-25')]
    ok('keys: join_sql gives the same rows; few_sql picks the driver\'s flagged rows (= plain pandas)',
       n_join == n_all and n_few == len(sb) > 0, (n_join, n_all, n_few, len(sb)))
    kc = K[K['kind'] == 'combination'].iloc[0]
    n_c, n_cf = spark.sql(f"select count(*), sum(case when {kc['flag_sql']} then 1 else 0 end) from txn_test where {kc['where_sql']}").first()
    ok('keys: the top combination\'s where_sql gives its rows and flags', kc['age_band'] == '50+' and (n_c, n_cf) == (first['a'] + first['b'], first['a']),
       (kc['where_sql'], (n_c, n_cf), (first['a'] + first['b'], first['a'])))
    ok('report: offline (no http/https, no fetch)', not re.search(r'(src|href)=["\']https?:', H) and 'fetch(' not in H)

    # as of 2 months ago
    c2 = dict(CONFIG, as_of='2026-08-26', out_path=os.path.join(TMP, 'aug.html'))
    r2 = sm.run_segment_monitor(c2, spark=spark, log=lambda *a: None)
    a2 = r2['alarms']
    ok('as of 26 Aug: the north spike fires, nothing planted later does',
       r2['ok'] and ((a2['segment'] == 'region') & (a2['value_of_segment'] == 'north') & (a2['metric'] == 'susp')).any()
       and not (a2['entities'] == 'S_BAD').any() and not ((a2['value_of_segment'] == 'south') & (a2['metric'] == 'susp') & (a2['timeframe'] == '7d vs 8-35d')).any())

    # failures
    buf = []
    rb = sm.run_segment_monitor(dict(CONFIG, data='select * from txn_test where no_such_col = 1', out_path=os.path.join(TMP, 'bad.html')),
                                spark=spark, log=buf.append)
    ok('failure: bad data SQL stops with one FAILED line', not rb['ok'] and any(l.startswith('FAILED at step 1/') for l in '\n'.join(buf).splitlines()))
    orig = sm.spark_drill
    sm.spark_drill = lambda *a, **k: (_ for _ in ()).throw(RuntimeError('boom'))
    rs = sm.run_segment_monitor(dict(CONFIG, out_path=os.path.join(TMP, 'skip.html')), spark=spark, stop_on_error=False, log=lambda *a: None)
    sm.spark_drill = orig
    ok('failure: stop_on_error=False skips the drill-down and still writes the report',
       rs['ok'] and len(rs['failed']) == 3 and 'boom' in rs['failed'][0])

    # star import
    ns = {'__name__': 'pasted'}                          # as if the whole file were pasted into a notebook cell
    exec('from pyspark.sql.functions import *', ns)
    exec(open(sm.__file__, encoding='utf-8').read(), ns)
    rp = ns['run_segment_monitor'](dict(CONFIG, out_path=os.path.join(TMP, 'pasted.html')), spark=spark, log=lambda *a: None)
    ok('star import: the file pasted after `from pyspark.sql.functions import *` gives the same alarms',
       rp['ok'] and rp['alarms'].equals(al) and rp['combos'].equals(r['combos']))

    wk_aug = [pd.Timestamp('2026-08-03'), pd.Timestamp('2026-08-10'), pd.Timestamp('2026-08-17')]
    aug_share = c.reindex(wk_aug).sum() / tot.reindex(wk_aug).sum()
    # browser
    try:
        from playwright.sync_api import sync_playwright
        with sync_playwright() as p:
            b = p.chromium.launch()
            for w in (1280, 360):
                pg = b.new_page(viewport={'width': w, 'height': 900}); errs = []
                pg.on('pageerror', lambda e: errs.append(str(e)))
                pg.goto('file://' + CONFIG['out_path']); pg.wait_for_timeout(200)
                n_cards = pg.locator('#list .al').count()
                pg.select_option('#fL', 'few'); pg.wait_for_timeout(50)
                n_few = pg.locator('#list .al').count()
                pg.locator('#list .al').filter(has_text='product = c').filter(has_text='volume').first.click(); pg.wait_for_timeout(150)
                body = pg.inner_text('#mB')
                has_alt = pg.locator('#alt button').count() >= 2
                if has_alt:
                    pg.click('#alt button[data-e=client_id]'); pg.wait_for_timeout(80)
                ok(f'browser {w}px: list, filter, panel with verdict, entities, history and the without line',
                   n_cards == len(al) and n_few == (al['label'] == 'few').sum() and 'Driven by few: client_id C_777' in body
                   and has_alt and pg.locator('.ch path.alt').count() == 1 and not errs, (n_cards, n_few, int((al['label'] == 'few').sum()), has_alt, pg.locator('.ch path.alt').count(), errs[:2]))
                ok(f'browser {w}px: no sideways scroll', not pg.evaluate('document.documentElement.scrollWidth > window.innerWidth'))
                pg.screenshot(path=os.path.join(TMP, f'panel_{w}.png'), full_page=True)
                ok(f'browser {w}px: the chart opens on the newest periods; takeaway title, no grid, normal band, numbers on the chart',
                   pg.evaluate("document.querySelector('#mB .ch').scrollLeft") >= pg.evaluate("document.querySelector('#mB .ch').scrollWidth - document.querySelector('#mB .ch').clientWidth - 2")
                   and (w > 900 or pg.evaluate("document.querySelector('#mB .ch').scrollLeft") > 0)
                   and 'jumped to' in pg.inner_text('#mB .tk') and 'Without client C_777' in pg.inner_text('#mB .tk')
                   and pg.locator('#mB .ch .grid').count() == 0 and pg.locator('#mB .ch .band').count() == 1
                   and 'z ' in pg.inner_text('#mB .ch'), pg.inner_text('#mB .tk') if pg.locator('#mB .tk').count() else '')
                # pick the last week, then a range in August
                n_p = pg.evaluate("CUR.series.p.length")
                pg.evaluate(f"document.querySelector('#mB .hit[data-i=\"{n_p - 1}\"]').dispatchEvent(new MouseEvent('click', {{bubbles: true}}))"); pg.wait_for_timeout(80)
                last = pg.inner_text('#mB .selc')
                first_id = pg.evaluate("(document.querySelector('#mB .selc table tr:nth-child(2) td')||{}).textContent")
                i0 = pg.evaluate("CUR.series.p.indexOf('wk 2026-08-03')"); i1 = pg.evaluate("CUR.series.p.indexOf('wk 2026-08-17')")
                pg.evaluate(f"document.querySelector('#mB .hit[data-i=\"{i0}\"]').dispatchEvent(new MouseEvent('click', {{bubbles: true}}))")
                pg.evaluate("SEL=null; draw()")
                pg.evaluate(f"document.querySelector('#mB .hit[data-i=\"{i0}\"]').dispatchEvent(new MouseEvent('click', {{bubbles: true}}))")
                pg.evaluate(f"document.querySelector('#mB .hit[data-i=\"{i1}\"]').dispatchEvent(new MouseEvent('click', {{bubbles: true}}))"); pg.wait_for_timeout(80)
                rng = pg.inner_text('#mB .selc')
                rv = pg.evaluate(f"rangeValue(CUR, CUR.series, [{i0},{i0 + 1},{i1}])")
                ok(f'browser {w}px: pick the last week -> C_777 tops the clients; pick 3-17 Aug -> C_777 absent, a range',
                   'Picked: wk 2026-10-19' in last and first_id == 'C_777'
                   and 'Picked: wk 2026-08-03 → wk 2026-08-17' in rng and '(3 periods)' in rng and 'C_777' not in rng,
                   (last[:300], rng[:300]))
                ok(f'browser {w}px: picked-period share = plain pandas (product c, 3-17 Aug)', abs(rv - aug_share) < 1e-9, (rv, aug_share))
                pg.click('#selX'); pg.wait_for_timeout(50)
                ok(f'browser {w}px: Clear removes the picked period', pg.locator('#mB .selc').count() == 0)
                pg.keyboard.press('Escape'); pg.select_option('#fL', '')
                pg.select_option('#fV', 'seg'); pg.wait_for_timeout(60)
                n_seg = pg.locator('#list .al').count()
                segs_txt = pg.inner_text('#list')
                pg.select_option('#fV', 'list')
                pg.fill('#fI', '1000000'); pg.wait_for_timeout(60)            # 1,000,000 M = hide everything
                hid_all = pg.locator('#list .al').count() == 0 and 'below' in pg.inner_text('#impNote')
                pg.reload(); pg.wait_for_timeout(150)
                kept = pg.input_value('#fI') == '1000000' and pg.locator('#list .al').count() == 0
                pg.click('#fIX'); pg.wait_for_timeout(60)
                ok(f'browser {w}px: By segment groups the metrics; Min impact hides, is remembered, clears',
                   0 < n_seg < n_cards and 'metric(s) up' in segs_txt and hid_all and kept and pg.locator('#list .al').count() == n_cards,
                   (n_seg, hid_all, kept))
                pg.click('#tabCoB'); pg.wait_for_timeout(60)
                first = pg.inner_text('#clist .al >> nth=0')
                pg.click('#clist .al >> nth=0'); pg.wait_for_timeout(120)
                cb_body = pg.inner_text('#mB')
                ok(f'browser {w}px: Top combinations tab, first = the hotspot, panel with every metric and the hidden broader one',
                   '50+' in first and 'Tay Ninh' in first and 'above normal' in first and 'every metric for this combination' in cb_body.lower()
                   and 'Also explains (hidden)' in cb_body and not errs and not pg.evaluate('document.documentElement.scrollWidth > window.innerWidth'),
                   (first[:150], errs[:2]))
                pg.screenshot(path=os.path.join(TMP, f'combo_{w}.png'), full_page=True)
                pg.keyboard.press('Escape'); pg.click('#tabs button[data-tab=al]')
                pg.screenshot(path=os.path.join(TMP, f'list_{w}.png'), full_page=False)
            b.close()
    except ImportError:
        R.append(('SKIP', 'browser checks', 'playwright not installed'))

fails = sum(1 for s, *_ in R if s == 'FAIL')
for s, n, e in R:
    print(f"{s}  {n}" + (f"\n      {e}" if s == 'FAIL' and e != '' else ''))
print(f"{len(R)} checks {fails} failures")
print(f"(files in {TMP})")
sys.exit(1 if fails else 0)
