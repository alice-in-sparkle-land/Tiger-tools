"""Browser tests for the Monitor Config Builder.

Run:  python html/monitor-config-builder/build.py && python html/monitor-config-builder/tests/test_page.py

The CONFIG the page writes is run for real through python/monitoring/monitor.py:
count with the fake Spark from the monitoring tests, ratio on a local Spark when PySpark is installed.
"""
import os, sys, json, re, ast, tempfile, subprocess
HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
MON = os.path.join(ROOT, '..', '..', 'python', 'monitoring')
sys.path[:0] = [MON, os.path.join(MON, 'tests')]
import monitor as mo
import segment_monitor as sgm
from fixtures import NOW, bnpl_daily, FakeSparkCounts, date_fm, replace_sql_var
from playwright.sync_api import sync_playwright

PAGE = os.path.join(ROOT, 'monitor_config_builder.html')
TMP = tempfile.mkdtemp(prefix='monitor_cfg_page_')
R = []
def ok(name, cond, extra=''):
    R.append(('PASS' if cond else 'FAIL', name, extra))

# ---- the built file is current, and its defaults are monitor.py's ----
before = open(PAGE, encoding='utf-8').read()
subprocess.run([sys.executable, os.path.join(ROOT, 'build.py')], check=True, capture_output=True)
ok('build: the committed HTML is up to date with src/', open(PAGE, encoding='utf-8').read() == before)
pd_js = json.loads(re.search(r'const PY_DEFAULTS=(\{.*?\});\n', before).group(1))
ok('defaults: the page has exactly monitor.py and segment_monitor.py DEFAULTS',
   pd_js == json.loads(json.dumps(dict(mo.DEFAULTS, segment=sgm.DEFAULTS))))
ok('offline: no http(s) references or fetch', not re.search(r'(src|href)=["\']https?:', before) and 'fetch(' not in before)

def config_of(code):
    ns = {}
    code = re.split(r'\n(?:r = )?run_(?:segment_)?monitor\(', code)[0]
    exec(code.replace('from segment_monitor import run_segment_monitor\n', '').replace('from monitor import run_monitor\n', ''), ns)
    return ns['CONFIG']

with sync_playwright() as p:
    b = p.chromium.launch()
    for w in (1280, 360):
        ctx = b.new_context(viewport={'width': w, 'height': 900}, accept_downloads=True)
        pg = ctx.new_page(); errs = []
        pg.on('pageerror', lambda e: errs.append(str(e)))
        pg.on('console', lambda m: errs.append(m.text) if m.type == 'error' else None)
        pg.goto('file://' + PAGE); pg.wait_for_timeout(200)
        wide = lambda: pg.evaluate('document.documentElement.scrollWidth > window.innerWidth')
        ok(f'{w}px: loads with no errors, no sideways scroll', not errs and not wide(), errs[:2])
        if w == 360:
            pg.click('#kind button[data-kind=count]'); pg.evaluate("document.querySelectorAll('details.grp').forEach(d=>d.open=true)")
            ok('360px: count kind, every settings group open, still no sideways scroll', not wide() and not errs)
            pg.screenshot(path=os.path.join(TMP, 'page_360.png'), full_page=True)
            continue

        # ---- ratio: default example is valid Python, and the settings flow in ----
        code = pg.inner_text('#code')
        c0 = config_of(code)
        ok('ratio: the example CONFIG is valid Python with kind ratio, no settings',
           c0['kind'] == 'ratio' and 'settings' not in c0 and code.rstrip().endswith('r = run_monitor(CONFIG)'))
        pg.fill('[data-k=title]', 'Fraud watch')
        it = pg.locator('#sources .item').nth(0)
        it.locator('[data-f=data]').fill("select *\nfrom loans_tbl_pg\nwhere note <> 'it''s \"quoted\"' or 1 = 1")
        it.locator('[data-f=seg_cols]').fill('a, b, c')
        it.locator('[data-f=amt_col]').fill('')
        pg.evaluate("document.querySelectorAll('details.grp').forEach(d=>d.open=true)")
        pg.fill('[data-s=z_th]', '2.5'); pg.locator('[data-s=z_th]').dispatch_event('change')
        pg.uncheck('[data-s=grans][data-g=monthly]')
        pg.fill('[data-s=lookback][data-g=weekly]', '12'); pg.locator('[data-s=lookback][data-g=weekly]').dispatch_event('change')
        pg.fill('[data-s=excl_share]', '0.7'); pg.locator('[data-s=excl_share]').dispatch_event('change')
        pg.fill('[data-s=min_amt]', '5,000,000'); pg.locator('[data-s=min_amt]').dispatch_event('change')   # = default -> dropped
        pg.fill('[data-s=recency_w][data-g="2"]', '0.9'); pg.locator('[data-s=recency_w][data-g="2"]').dispatch_event('change')
        pg.fill('[data-s=explore_cols]', 'a, b'); pg.locator('[data-s=explore_cols]').dispatch_event('change')
        pg.wait_for_timeout(100)
        c = config_of(pg.inner_text('#code'))
        s = c.get('settings', {})
        ok('ratio: only changed settings are written, merged dicts are full, int keys stay ints',
           s == {'grans': ['weekly'], 'lookback': {'daily': 6, 'weekly': 12, 'monthly': 36}, 'z_th': 2.5,
                 'recency_w': {1: 1.0, 2: 0.9, 3: 0.6, 4: 0.45, 5: 0.3}, 'excl_share': 0.7, 'explore_cols': ['a', 'b']}, s)
        src = c['sources'][0]
        ok('ratio: title, multi-line SQL with quotes, blank amount -> None, list columns',
           c['title'] == 'Fraud watch' and src['data'].startswith('select *\nfrom loans_tbl_pg') and "it''s \"quoted\"" in src['data']
           and src['amt_col'] is None and src['seg_cols'] == ['a', 'b', 'c'], src)
        ok('ratio: settings show "changed" and a default button', pg.locator('.set.chg').count() == 6
           and pg.locator('[data-r=z_th]').count() == 1)
        pg.click('[data-r=z_th]'); pg.wait_for_timeout(50)
        ok('ratio: "default" removes a setting', 'z_th' not in config_of(pg.inner_text('#code')).get('settings', {}))
        pg.fill('[data-s=z_th]', '2.5'); pg.locator('[data-s=z_th]').dispatch_event('change')

        # ---- the page's CONFIG runs through run_monitor (ratio, on Spark) ----
        it.locator('[data-f=data]').fill('select * from loans_tbl_pg')
        it.locator('[data-f=amt_col]').fill('loan_amount')
        pg.fill('[data-s=lookback][data-g=weekly]', ''); pg.locator('[data-s=lookback][data-g=weekly]').dispatch_event('change')
        pg.check('[data-s=grans][data-g=monthly]')
        pg.fill('[data-k=out_path]', os.path.join(TMP, 'ratio.html'))
        cr = config_of(pg.inner_text('#code'))
        try:
            from pyspark.sql import SparkSession
            from fixtures import loans
            spark = SparkSession.builder.master('local[2]').config('spark.ui.enabled', 'false') \
                .config('spark.sql.shuffle.partitions', '4').getOrCreate()
            spark.sparkContext.setLogLevel('ERROR')
            spark.createDataFrame(loans()).createOrReplaceTempView('loans_tbl_pg')
            r = mo.run_monitor(cr, spark=spark, now=NOW, log=lambda *a: None)
            html = open(r['out_path'], encoding='utf-8').read() if r['ok'] else ''
            ok('run: the page CONFIG (ratio) runs on Spark and writes the report with its title',
               r['ok'] and 'Fraud watch' in html and r['res'] is not None and len(r['res']) > 0, r.get('error'))
        except ImportError:
            R.append(('SKIP', 'run: ratio CONFIG on Spark', 'pyspark not installed'))

        # ---- validation ----
        it.locator('[data-f=name]').fill('pd|30')
        pg.click('#addSrc'); pg.locator('#sources .item').nth(1).locator('[data-f=name]').fill('pd|30')
        pg.locator('#sources .item').nth(1).locator('[data-f=seg_cols]').fill('x.a, y.a')
        pg.locator('#sources .item').nth(1).locator('[data-f=client_col]').fill('')
        e = pg.inner_text('#errs')
        ok('checks: | in id, id used twice, same column name twice, empty field',
           'must not contain |' in e and 'used twice' in e and 'same name (a)' in e and 'Client id is empty' in e, e)
        pg.click('#copy'); pg.wait_for_timeout(100)
        ok('checks: Copy refused while there are problems', 'Fix the problems' in pg.inner_text('#banner'))
        pg.locator('#sources .item').nth(1).locator('[data-a=del]').click()
        it.locator('[data-f=name]').fill('pd30')
        ok('checks: fixed -> no problems listed', pg.inner_text('#errs').strip() == '')

        # ---- export, reset, import (replace and merge) ----
        with pg.expect_download() as d:
            pg.click('.expSet')
        exp = os.path.join(TMP, 'settings.json'); d.value.save_as(exp)
        ej = json.load(open(exp))
        ok('export: JSON with the app id and the state', ej['app'] == 'tiger-monitor-config' and ej['data']['title'] == 'Fraud watch')
        pg.click('#reset'); pg.click('#sheet [data-s=reset]'); pg.wait_for_timeout(50)
        ok('reset: back to the example', config_of(pg.inner_text('#code')).get('title') is None)
        pg.set_input_files('#setIn', exp); pg.wait_for_timeout(100); pg.click('#sheet [data-s=replace]'); pg.wait_for_timeout(50)
        ok('import replace: everything back', config_of(pg.inner_text('#code')) == config_of(pg.inner_text('#code'))
           and config_of(pg.inner_text('#code')).get('settings', {}).get('z_th') == 2.5
           and config_of(pg.inner_text('#code'))['title'] == 'Fraud watch')
        other = dict(ej, data=dict(ej['data'], sources=dict(ej['data']['sources'],
                     ratio=[dict(ej['data']['sources']['ratio'][0], name='pd60')]), settings={'ratio': {'z_th': 3, 'n_recent': 4}, 'count': {}}))
        oth = os.path.join(TMP, 'other.json'); json.dump(other, open(oth, 'w'))
        pg.set_input_files('#setIn', oth); pg.wait_for_timeout(100); pg.click('#sheet [data-s=merge]'); pg.wait_for_timeout(50)
        cm = config_of(pg.inner_text('#code'))
        ok('import merge: adds the new source and unset settings, keeps mine',
           [x['name'] for x in cm['sources']] == ['pd30', 'pd60'] and cm['settings']['z_th'] == 2.5 and cm['settings']['n_recent'] == 4,
           (cm['sources'], cm.get('settings')))
        bad = os.path.join(TMP, 'bad.json'); json.dump({'app': 'tiger-fisher-backtest', 'data': {}}, open(bad, 'w'))
        pg.set_input_files('#setIn', bad); pg.wait_for_timeout(100)
        ok('import: a file from another app gets a clear message', 'different app' in pg.inner_text('#sheet'))
        pg.click('#sheet [data-s=close]')
        pg.reload(); pg.wait_for_timeout(150)
        ok('storage: settings survive a reload', [x['name'] for x in config_of(pg.inner_text('#code'))['sources']] == ['pd30', 'pd60'])

        # ---- count kind ----
        pg.click('#kind button[data-kind=count]'); pg.wait_for_timeout(50)
        ok('count: ratio-only settings hidden, Min count shown', pg.locator('[data-s=min_obs]').count() == 0
           and pg.locator('[data-s=min_cnt]').count() == 1)
        ci = pg.locator('#sources .item').nth(0)
        ci.locator('[data-f=sql]').fill('select 1 as date_value')
        ok('count: missing placeholders listed', 'does not contain var_date_name, column_name_var' in pg.inner_text('#errs'))
        ci.locator('[data-a=tpl]').click()
        ci.locator('[data-f=cols]').fill('transaction_source, product_source, transaction_status')
        ci.locator('[data-f=ts_expr]').fill("from_utc_timestamp(dtime_create_transaction, 'Asia/Ho_Chi_Minh')")
        pg.fill('[data-k=out_path]', os.path.join(TMP, 'count.html'))
        pg.select_option('#tail', 'dry'); pg.check('#imp')
        code = pg.inner_text('#code')
        cc = config_of(code.replace('from monitor import run_monitor\n', ''))
        ok('count: kind count, ts_expr replaces ts_col, import line and dry-run line',
           cc['kind'] == 'count' and 'ts_col' not in cc['sources'][0] and code.startswith('from monitor import run_monitor')
           and 'run_monitor(CONFIG, dry_run=True)' in code, cc['sources'][0])
        DAYS, DATA = bnpl_daily()
        r = mo.run_monitor(cc, spark=FakeSparkCounts(DAYS, DATA), date_fm=date_fm, replace_sql_var=replace_sql_var,
                           now=NOW, log=lambda *a: None)
        ok('run: the page CONFIG (count) runs and writes the report', r['ok'] and os.path.exists(r['out_path'])
           and len(r['res']) > 0, r.get('error'))
        # ---- segment mode ----
        pg.click('#kind button[data-kind=segment]'); pg.wait_for_timeout(60)
        ok('segment: the default form gives a valid CONFIG with run_segment_monitor',
           pg.inner_text('#errs').strip() == '' and 'run_segment_monitor(CONFIG' in pg.inner_text('#code') and pg.locator('#srcCard').is_hidden())
        pg.select_option('#tail', 'run'); pg.uncheck('#imp')
        pg.fill('[data-k=title]', 'Seg test'); pg.fill('[data-k=out_path]', os.path.join(TMP, 'segment.html'))
        pg.fill('[data-sk=data]', 'select * from seg_pg'); pg.fill('[data-sk=date_col]', 'd')
        pg.fill('[data-sk=as_of]', '2026-10-31'); pg.fill('[data-sk=amount_col]', 'amt')
        pg.fill('[data-sk=imp_col]', 'amt'); pg.fill('[data-sk=imp_where]', "status = 'approved'"); pg.fill('[data-sk=imp_label]', 'approved amount')
        pg.fill('[data-sk=segments]', 'channel, region, channel + region'); pg.fill('[data-sk=entities]', 'client_id')
        m0 = pg.locator('#segM .item').nth(0)
        m0.locator('[data-mf=flag]').fill('bad > 0'); m0.locator('[data-mf=units]').fill('rows, client_id')
        pg.locator('#segM .item').nth(1).locator('[data-mf=flag]').fill('n_appl >= 3')
        pg.locator('#segM .item').nth(2).locator('[data-mf=where]').fill("model = 'x17'")
        pg.click('#segAddM'); m3 = pg.locator('#segM .item').nth(3)
        m3.locator('[data-mf=name]').fill('amount'); m3.locator('[data-mf=type]').select_option('sum'); pg.wait_for_timeout(40)
        pg.locator('#segM .item').nth(3).locator('[data-mf=col]').fill('amt')
        pg.check('[data-sk=combo_on]'); pg.wait_for_timeout(40)
        pg.fill('[data-sk=combo_cols]', 'channel, region, model')
        pg.evaluate("document.querySelectorAll('details.grp').forEach(d=>d.open=true)")
        pg.fill('[data-s=min_impact]', '100000000'); pg.locator('[data-s=min_impact]').dispatch_event('change')
        pg.fill('[data-s=history][data-g=weekly]', '12'); pg.locator('[data-s=history][data-g=weekly]').dispatch_event('change')
        pg.wait_for_timeout(60)
        code = pg.inner_text('#code')
        sc_ = config_of(code)
        ok('segment: every part lands in CONFIG (segments with +, impact, units, sum metric, combos, settings)',
           sc_['segments'] == ['channel', 'region', ['channel', 'region']] and sc_['impact'] == {'col': 'amt', 'where': "status = 'approved'", 'label': 'approved amount'}
           and sc_['metrics'][0] == {'name': 'bad_rule', 'type': 'rate', 'flag': 'bad > 0', 'units': ['rows', 'client_id']}
           and sc_['metrics'][3] == {'name': 'amount', 'type': 'sum', 'col': 'amt'} and sc_['as_of'] == '2026-10-31'
           and sc_['combos'] == {'cols': ['channel', 'region', 'model'], 'max_depth': 3, 'recent_days': 7, 'base_days': [8, 35]}
           and sc_['settings'] == {'history': {'daily': 60, 'weekly': 12, 'monthly': 12}, 'min_impact': 100000000}, sc_)
        ok('segment: the CONFIG passes segment_monitor.check_config', bool(sgm.check_config(sc_)))
        # checks
        m3.locator('[data-mf=name]').fill('bad_rule'); pg.locator('#segAddT').click()
        pg.locator('#segT .item').nth(3).locator('[data-tf=base_from]').fill('5')
        pg.fill('[data-sk=as_of]', '31/10/2026')
        e = pg.inner_text('#errs')
        ok('segment: checks (name twice, base days, as-of format)',
           'used twice' in e and 'recent < from' in e and 'YYYY-MM-DD' in e, e)
        pg.locator('#segT .item').nth(3).locator('[data-ta=del]').click()
        pg.locator('#segM .item').nth(3).locator('[data-mf=name]').fill('amount'); pg.fill('[data-sk=as_of]', '2026-10-31')
        ok('segment: fixed -> no problems', pg.inner_text('#errs').strip() == '')
        sc_ = config_of(pg.inner_text('#code'))
        try:
            import numpy as np, pandas as pd
            spark  # noqa: from the ratio run above
            rng = np.random.default_rng(3)
            days = pd.date_range('2026-06-01', '2026-10-31'); n = len(days) * 300
            dd = pd.DataFrame({'d': np.repeat(days.date, 300), 'channel': rng.choice(['app', 'web'], n), 'region': rng.choice(['n', 's'], n),
                               'model': rng.choice(['x17', 'y5'], n), 'client_id': rng.integers(1, 3000, n).astype(str),
                               'bad': (rng.random(n) < .03).astype(int), 'n_appl': rng.poisson(1, n), 'amt': rng.lognormal(15, .5, n),
                               'status': rng.choice(['approved', 'rejected'], n, p=[.8, .2])})
            hot = (pd.to_datetime(dd['d']) > pd.Timestamp('2026-10-24')) & (dd.channel == 'web') & (dd.region == 's') & (dd.model == 'x17')
            dd.loc[hot, 'bad'] = 1
            spark.createDataFrame(dd).createOrReplaceTempView('seg_pg')
            rs = sgm.run_segment_monitor(sc_, spark=spark, log=lambda *a: None)
            ok('run: the page CONFIG (segment) runs on Spark, with alarms and the planted top combination',
               rs['ok'] and len(rs['alarms']) > 0 and rs['combos'] is not None
               and rs['combos'][rs['combos']['shown']].iloc[0]['combination'] == 'channel = web · region = s · model = x17',
               rs.get('error') or (rs['combos'][rs['combos']['shown']][['combination', 'metric']].head(3).to_dict('records') if rs['combos'] is not None else None))
        except NameError:
            R.append(('SKIP', 'run: segment CONFIG on Spark', 'pyspark not installed'))
        ok('1280px: no errors after all of it', not errs, errs[:2])
        pg.screenshot(path=os.path.join(TMP, 'page_1280.png'), full_page=True)
        ctx.close()
    b.close()

fails = sum(1 for s, *_ in R if s == 'FAIL')
for s, n, e in R:
    print(f"{s}  {n}" + (f"\n      {e}" if s == 'FAIL' and e else ''))
print(f"{len(R)} checks {fails} failures")
print(f"(files in {TMP})")
sys.exit(1 if fails else 0)
