"""Tests for monitor.py (the one run_monitor function).

Run:  python python/monitoring/tests/test_monitor.py

1. run_monitor itself: config checks, and the same report as the old files byte for byte.
2. Both older suites (test_change_monitor.py, test_risk_ratio_monitor.py) run again with their
   module swapped for monitor.py, every run going through run_monitor(CONFIG).
"""
import os, sys, types, runpy, subprocess, tempfile
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.dirname(HERE))
sys.path.insert(0, HERE)
import monitor as mo
from fixtures import NOW, bnpl_daily, FakeSparkCounts, date_fm, replace_sql_var, APP_SOURCE

R = []
def ok(name, cond, extra=''):
    R.append(('PASS' if cond else 'FAIL', name, extra))

def raises(fn, text):
    try:
        fn()
    except Exception as e:
        return text in str(e)
    return False

# ---------------- the older suites, run through run_monitor (part 2 below) ----------------
class Shim(types.ModuleType):
    """Looks like the old module; every name comes from monitor.py, and setting a name sets it in monitor.py."""
    def __init__(self, name, kind, extra):
        super().__init__(name)
        object.__setattr__(self, '_kind', kind)
        object.__setattr__(self, '_extra', extra)
    def __getattr__(self, k):
        return self._extra[k] if k in self._extra else getattr(mo, k)
    def __setattr__(self, k, v):
        setattr(mo, k, v)

def via_run_monitor(kind):
    def run(sources, out_path=None, **kw):
        runtime = {k: kw.pop(k) for k in ['spark', 'sql_var', 'replace_sql_var', 'date_fm', 'dry_run',
                                           'stop_on_error', 'now', 'log'] if k in kw}
        cfg = {'kind': kind, 'sources': sources, 'settings': kw}
        if out_path:
            cfg['out_path'] = out_path
        return mo.run_monitor(cfg, **runtime)
    return run

shims = {
    'change_monitor': Shim('change_monitor', 'count', {
        'run_change_monitor': via_run_monitor('count'), 'EXAMPLE_SOURCES': mo.COUNT_EXAMPLE_SOURCES,
        '_settings': lambda s: mo._settings('count', s), 'score': mo.count_score, 'render_html': mo.count_render_html,
        '_check_sources': mo._count_check_sources, 'DEFAULTS': mo.DEFAULTS['count']}),
    'risk_ratio_monitor': Shim('risk_ratio_monitor', 'ratio', {
        'run_risk_ratio_monitor': via_run_monitor('ratio'), 'EXAMPLE_SOURCES': mo.RATIO_EXAMPLE_SOURCES,
        '_settings': lambda s: mo._settings('ratio', s), 'score': mo.ratio_score, 'render_html': mo.ratio_render_html,
        '_check_sources': mo._ratio_check_sources, 'DEFAULTS': mo.DEFAULTS['ratio'],
        'score_block': mo.ratio_score_block}),
}

if '--suite' in sys.argv:                       # child process: run one old suite with its module swapped
    name = sys.argv[sys.argv.index('--suite') + 1]
    sys.modules[name] = shims[name]
    sys.argv = [os.path.join(HERE, f'test_{name}.py')]
    runpy.run_path(sys.argv[0], run_name='__main__')

# ---------------- 1. config checks ----------------
ok('config: kind must be count or ratio', raises(lambda: mo.run_monitor({'kind': 'x', 'sources': []}), "must be one of count, ratio"))
ok('config: unknown key named', raises(lambda: mo.run_monitor({'kind': 'count', 'sources': [], 'z': 1}), 'Unknown config key(s): z'))
ok('config: a ratio setting under kind count is refused',
   raises(lambda: mo.run_monitor({'kind': 'count', 'sources': [], 'settings': {'min_obs': 3}}), "Unknown setting(s): min_obs. Known for kind 'count'"))
ok('defaults: both kinds have z_th, n_recent, grans, title',
   all(k in mo.DEFAULTS[kd] for kd in mo.KINDS for k in ('z_th', 'n_recent', 'grans', 'title')))

# same report as change_monitor.py, byte for byte
import change_monitor as cm_old
TMP = tempfile.mkdtemp(prefix='monitor_test_')
DAYS, DATA = bnpl_daily()
SRC = [dict(cm_old.EXAMPLE_SOURCES[0], cols=['transaction_source', 'product_source', 'transaction_status']), APP_SOURCE]
a = cm_old.run_change_monitor(SRC, os.path.join(TMP, 'old.html'), spark=FakeSparkCounts(DAYS, DATA), date_fm=date_fm,
                              replace_sql_var=replace_sql_var, now=NOW, log=lambda *x: None, z_th=2.5)
b = mo.run_monitor({'kind': 'count', 'title': 'BNPL Change Monitor', 'out_path': os.path.join(TMP, 'new.html'),
                    'sources': SRC, 'settings': {'z_th': 2.5}},
                   spark=FakeSparkCounts(DAYS, DATA), date_fm=date_fm, replace_sql_var=replace_sql_var, now=NOW, log=lambda *x: None)
ok('count: same report as change_monitor.py, byte for byte',
   a['ok'] and b['ok'] and open(a['out_path'], 'rb').read() == open(b['out_path'], 'rb').read()
   and a['res'].equals(b['res']))
c = mo.run_monitor({'kind': 'count', 'title': 'My title', 'out_path': os.path.join(TMP, 't.html'), 'sources': SRC},
                   spark=FakeSparkCounts(DAYS, DATA), date_fm=date_fm, replace_sql_var=replace_sql_var, now=NOW, log=lambda *x: None)
ok('config: title goes into the report', c['ok'] and c['title'] == 'My title' and 'My title' in open(c['out_path']).read())

# ratio byte-for-byte needs Spark
try:
    from pyspark.sql import SparkSession
    import risk_ratio_monitor as rm_old
    from fixtures import loans, RISK_SOURCE
    spark = SparkSession.builder.master('local[2]').config('spark.ui.enabled', 'false') \
        .config('spark.sql.shuffle.partitions', '4').getOrCreate()
    spark.sparkContext.setLogLevel('ERROR')
    spark.createDataFrame(loans()).createOrReplaceTempView('loans_tbl_m')
    RS = dict(RISK_SOURCE, data='select * from loans_tbl_m')
    a = rm_old.run_risk_ratio_monitor([RS], os.path.join(TMP, 'rold.html'), spark=spark, now=NOW, log=lambda *x: None, excl_share=0.7)
    b = mo.run_monitor({'kind': 'ratio', 'out_path': os.path.join(TMP, 'rnew.html'), 'sources': [RS],
                        'settings': {'excl_share': 0.7}}, spark=spark, now=NOW, log=lambda *x: None)
    ok('ratio: same report as risk_ratio_monitor.py, byte for byte (Spark)',
       a['ok'] and b['ok'] and open(a['out_path'], 'rb').read() == open(b['out_path'], 'rb').read())
except ImportError:
    R.append(('SKIP', 'ratio byte-for-byte', 'pyspark not installed'))

# ---------------- 2. the older suites ----------------
for name in ['change_monitor', 'risk_ratio_monitor']:
    p = subprocess.run([sys.executable, __file__, '--suite', name], capture_output=True, text=True)
    lines = [l for l in p.stdout.splitlines() if l.startswith(('PASS', 'FAIL', 'SKIP'))]
    last = [l for l in p.stdout.splitlines() if ' checks ' in l]
    ok(f'{name} suite through run_monitor: {last[-1] if last else "no summary"}',
       p.returncode == 0 and bool(last), '\n'.join([l for l in lines if l.startswith('FAIL')][:5]) or p.stderr[-800:])

fails = sum(1 for s, *_ in R if s == 'FAIL')
for s, n, e in R:
    print(f"{s}  {n}" + (f"\n      {e}" if s == 'FAIL' and e else ''))
print(f"{len(R)} checks {fails} failures")
print(f"(files in {TMP})")
sys.exit(1 if fails else 0)
