"""Build monitor_config_builder.html from src/.  Run: python build.py
The page's defaults are read from python/monitoring/monitor.py (DEFAULTS), so they can't drift apart."""
import os, ast, json
here = os.path.dirname(os.path.abspath(__file__))
src = lambda n: open(os.path.join(here, 'src', n), encoding='utf-8').read()
mon = open(os.path.join(here, '..', '..', 'python', 'monitoring', 'monitor.py'), encoding='utf-8').read()
node = next(n for n in ast.parse(mon).body if isinstance(n, ast.Assign) and getattr(n.targets[0], 'id', '') == 'DEFAULTS')
defaults = ast.literal_eval(node.value)
js = 'const PY_DEFAULTS=' + json.dumps(defaults) + ';\n' + '\n'.join(src(n) for n in ['theme.js', 'ui.js'])
assert '</script' not in js
html = src('shell.html').replace('/*CSS*/', src('ui.css')).replace('/*JS*/', js)
open(os.path.join(here, 'monitor_config_builder.html'), 'w', encoding='utf-8').write(html)
print('built monitor_config_builder.html', len(html), 'bytes')
