/* ================= Monitor Config Builder ================= */
const APP_ID='tiger-monitor-config',SKEY='monitorcfg.state';
const $=s=>document.querySelector(s);
const esc=s=>String(s).replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const cap=s=>s.charAt(0).toUpperCase()+s.slice(1);
const clone=o=>JSON.parse(JSON.stringify(o));
const KINDS=['ratio','count'];
const PLACEHOLDERS=['var_date_name','column_name_var','date_var','column_var','timeframe_var'];
const GRANS=['daily','weekly','monthly'];

/* ---- sources: fields per kind ---- */
const SRC_FIELDS={
  ratio:[
    {k:'name',label:'Short id',ph:'pd30',req:1,help:'No | . Used in keys and the chip.'},
    {k:'label',label:'Label in the report',ph:'PD30'},
    {k:'data',label:'Data SQL (loan level, one row per loan)',type:'sql',req:1,ph:'select * from your_schema.your_loan_table'},
    {k:'date_col',label:'Period date',ph:'disbursement_date',req:1},
    {k:'def_col',label:'Default flag 0/1',ph:'f_pd30',req:1},
    {k:'obs_col',label:'Observable flag 0/1',ph:'f_pd30_obs',req:1},
    {k:'client_col',label:'Client id',ph:'client_id',req:1},
    {k:'amt_col',label:'Loan amount (blank = obs rule only)',ph:'loan_amount',none:1},
    {k:'seg_cols',label:'Segment columns (comma separated)',type:'list',req:1,ph:'channel, product, region'}],
  count:[
    {k:'name',label:'Short id',ph:'bnpl_txn',req:1,help:'No | . Used in keys and the chip.'},
    {k:'label',label:'Label in the report',ph:'BNPL transactions'},
    {k:'ts_col',label:'Timestamp column (UTC)',ph:'dtime_create_transaction',help:'Or a full expression below.'},
    {k:'ts_expr',label:'…or timestamp expression (local time)',ph:"from_utc_timestamp(t.ts, 'Asia/Ho_Chi_Minh')"},
    {k:'cols',label:'Category columns (comma separated)',type:'list',req:1,ph:'transaction_source, a.channel'},
    {k:'sql',label:'SQL template',type:'sql',req:1}]
};
const COUNT_SQL=`select
   'var_date_name'                                  as date_name
 , 'column_name_var'                                as column_name
 , date_var                                         as date_value
 , coalesce(cast(column_var as string), '(null)')   as column_value
 , count(1)                                         as cnt_all
from your_schema.your_table
where month_partition >= timeframe_var
group by 1, 2, 3, 4
`;
const EX_SRC={
  ratio:()=>({name:'pd30',label:'PD30',data:'select * from your_schema.your_loan_table',date_col:'disbursement_date',def_col:'f_pd30',
    obs_col:'f_pd30_obs',client_col:'client_id',amt_col:'loan_amount',seg_cols:'channel, product, region'}),
  count:()=>({name:'bnpl_txn',label:'BNPL transactions',ts_col:'dtime_create_transaction',ts_expr:'',cols:'transaction_source, transaction_status',sql:COUNT_SQL})
};

/* ---- settings: what each one means ---- */
const SETS=[
  {g:'Periods and history',items:[
    {k:'grans',t:'grans',l:'Granularities',h:'Periods the report is built for.'},
    {k:'lookback',t:'gmap',l:'History (months)',h:'How far back each granularity reads. A partial first period is dropped.'},
    {k:'n_recent',t:'int',l:'Recent periods scored',h:'The last N complete (or matured) periods are scored against all the periods before them.'},
    {k:'min_base',t:'int',l:'Baseline periods needed',h:'A value needs at least this many usable earlier periods to be scored.'},
    {k:'tz',t:'text',l:'Time zone',h:'Where "today" is, for cutting the incomplete current period.'}]},
  {g:'Flagging',items:[
    {k:'z_th',t:'float',l:'z threshold',h:'Spike when z > this, drop when z < −this.'},
    {k:'min_cnt',t:'int',l:'Min count',h:'A spike needs a count at least this; a drop needs a baseline at least this.'},
    {k:'recency_w',t:'lagw',l:'Recency weights (lag 1–5)',h:'Sort weight of z by how recent the period is.'}]},
  {g:'Which periods count',items:[
    {k:'min_obs',t:'int',l:'Min observed loans',h:'A period counts when observed loans ≥ this …'},
    {k:'min_amt',t:'float',l:'… or observed amount above',h:'… or the observed amount is above this. Thin periods are gaps and never flagged.'},
    {k:'min_mature',t:'float',l:'Min observable share',h:'A period is scored only when at least this share of its loans is observable (0.8 = 80%).'}]},
  {g:'Drill-down and clients',items:[
    {k:'drill',t:'bool',l:'Drill-down',h:'Split each value by every other segment column, plus the top clients.'},
    {k:'drill_top_k',t:'int',l:'Sub-segments per split',h:'Largest sub-segments shown per split.'},
    {k:'drill_min_elig',t:'float',l:'Sub-segment: usable share',h:'Shown only if usable in at least this share of periods …'},
    {k:'drill_min_recent',t:'int',l:'… and in recent periods',h:'… and in at least this many of the recent periods.'},
    {k:'top_clients',t:'int',l:'Top clients listed',h:''},
    {k:'conc_th',t:'float',l:'"Concentrated" warning at',h:'When the top 5 clients hold at least this share of defaults.'},
    {k:'excl_share',t:'float',l:'Exclude option: share',h:'Offer "Excluding N clients" when a few clients hold at least this share of defaults or observed loans …'},
    {k:'excl_max',t:'int',l:'… held by at most N clients',h:'0 turns the exclude option off.'},
    {k:'mask_client',t:'bool',l:'Hide client ids',h:'Show client ids as a short hash in the report.'}]},
  {g:'Explore tab',items:[
    {k:'explore',t:'bool',l:'Explore tab',h:'Filter by any combination of segment values.'},
    {k:'explore_cols',t:'cols',l:'Explore columns',h:'Blank = all segment columns. Fewer columns = a smaller file.'},
    {k:'explore_max_val',t:'int',l:'Values kept per column',h:'The rest go to "(other)".'},
    {k:'explore_min_loans',t:'int',l:'Min loans per combination',h:'Smaller combinations are dropped.'},
    {k:'explore_max_rows',t:'int',l:'Max rows',h:'Cap; the minimum doubles until the data fits.'}]},
  {g:'Alarm rules',items:[
    {k:'z',t:'float',l:'z threshold (calendar)',h:'Calendar alarm when z > this.'},
    {k:'q',t:'float',l:'q threshold (Fisher, rank test)',h:'Rolling / peers / combinations alarm when the Benjamini-Hochberg q ≤ this …'},
    {k:'or_min',t:'float',l:'… and odds ratio at least',h:'Fisher only: how much higher the odds must be.'},
    {k:'min_flag',t:'int',l:'Min flagged (Fisher)',h:'Recent flagged count needed.'},
    {k:'min_hits',t:'int',l:'Min hits (every test)',h:'Hits in the scored period or window: flagged rows (rate), rows (count), rows with an amount (sum / mean). Fewer: listed as "too few hits", not alarms.'},
    {k:'min_n',t:'int',l:'Min volume',h:'Recent rows (or units) needed …'},
    {k:'recent',t:'int',l:'Recent periods scored (calendar)',h:'Default for calendar timeframes.'},
    {k:'history',t:'gmap',l:'History periods (calendar)',h:'Default baseline length per granularity.'}]},
  {g:'Concentration',items:[
    {k:'conc_share',t:'float',l:'"Driven by few": share of the rise',h:'A few entities hold at least this share of the rise …'},
    {k:'conc_max',t:'int',l:'… held by at most N entities',h:'… and without them the test no longer fires.'},
    {k:'conc_min_events',t:'int',l:'Events an entity needs',h:'An entity counts toward "few" only with at least this many recent events.'},
    {k:'conc_list',t:'int',l:'Entities listed',h:'Per entity column, and kept per period for picking weeks.'},
    {k:'drill_top',t:'int',l:'Sub-segments shown per split',h:''},
    {k:'max_alarms',t:'int',l:'Alarms analysed',h:'The strongest ones get concentration and drill-down.'},
    {k:'mask_entities',t:'bool',l:'Hide entity ids',h:'Show entity ids as a short hash in the report.'}]},
  {g:'Impact and combinations',items:[
    {k:'min_impact',t:'float',l:'"Min impact" box starts at',h:'In the impact column\'s units (e.g. 100000000 = 100M). You can change it in the report.'},
    {k:'combo_min_rows',t:'int',l:'Rows a combination needs',h:'In the recent window.'},
    {k:'combo_explained',t:'float',l:'Hide a broader combination at',h:'… when a more specific one holds at least this share of its money above normal.'}]},
  {g:'Report',items:[
    {k:'top_n',t:'int',l:'Rows per section on Top changes',h:''},
    {k:'spark_n',t:'int',l:'Periods in the sparkline',h:''},
    {k:'detail_n',t:'gmap',l:'Periods in the charts',h:'Periods shown when you click a value.'}]}
];
const SET_BY_K={};SETS.forEach(g=>g.items.forEach(s=>SET_BY_K[s.k]=s));
const MODES=['ratio','count','segment'];

/* ---- state ---- */
function newState(kind){kind=kind||'ratio';return {kind,title:'',out_path:'',sources:{ratio:[EX_SRC.ratio()],count:[EX_SRC.count()]},
  settings:{ratio:{},count:{},segment:{}},seg:newSeg(),tail:'run',imp:false};}
let state=newState(),storageOk=true,pending=null,lastErr=[];
function sanitize(o){const s=newState();if(!o||typeof o!=='object')return s;
  if(MODES.includes(o.kind))s.kind=o.kind;
  s.seg=sanitizeSeg(o.seg);
  if(o.settings&&o.settings.segment&&typeof o.settings.segment==='object')Object.keys(o.settings.segment).forEach(k=>{if(k in PY_DEFAULTS.segment&&SET_BY_K[k])s.settings.segment[k]=o.settings.segment[k];});
  ['title','out_path'].forEach(k=>{if(typeof o[k]==='string')s[k]=o[k];});
  KINDS.forEach(kd=>{
    if(o.sources&&Array.isArray(o.sources[kd]))s.sources[kd]=o.sources[kd].filter(x=>x&&typeof x==='object').map(x=>{
      const r={};SRC_FIELDS[kd].forEach(f=>{r[f.k]=typeof x[f.k]==='string'?x[f.k]:'';});return r;});
    if(o.settings&&o.settings[kd]&&typeof o.settings[kd]==='object'){const d=PY_DEFAULTS[kd];
      Object.keys(o.settings[kd]).forEach(k=>{if(k in d&&SET_BY_K[k])s.settings[kd][k]=o.settings[kd][k];});}});
  if(['run','dry','none'].includes(o.tail))s.tail=o.tail;s.imp=!!o.imp;return s;}
function load(){try{const v=localStorage.getItem(SKEY);if(v)state=sanitize(JSON.parse(v));}catch(e){storageOk=false;}}
function save(){try{localStorage.setItem(SKEY,JSON.stringify(state));}catch(e){storageOk=false;banner();}}
function banner(msg,err){const b=$('#banner');if(!msg&&storageOk){b.classList.add('hidden');return;}
  b.textContent=msg||'This browser is not saving settings (private mode?). Use Export settings to keep a copy.';
  b.classList.toggle('err',!!err||!msg);b.classList.remove('hidden');if(msg){clearTimeout(banner.t);banner.t=setTimeout(()=>banner(),2600);}}

/* ---- helpers ---- */
const listOf=s=>String(s||'').split(',').map(x=>x.trim()).filter(Boolean);
const label=c=>c.split('.').pop();
const defOf=k=>PY_DEFAULTS[state.kind][k];
const has=k=>k in PY_DEFAULTS[state.kind];
const eff=k=>k in state.settings[state.kind]?state.settings[state.kind][k]:defOf(k);
const same=(a,b)=>JSON.stringify(a)===JSON.stringify(b);
function setVal(k,v){const s=state.settings[state.kind];if(v===undefined||same(v,defOf(k)))delete s[k];else s[k]=v;}

/* ---- render: kind + header ---- */
function renderKind(){document.querySelectorAll('#kind button').forEach(b=>b.classList.toggle('on',b.dataset.kind===state.kind));
  const sg=state.kind==='segment';
  $('#srcCard').hidden=sg;$('#segForm').hidden=!sg;
  $('#setNo').textContent=sg?'7':'3';
  $('#tail').options[0].textContent=sg?'r = run_segment_monitor(CONFIG)':'r = run_monitor(CONFIG)';
  $('#tail').options[1].textContent=sg?'run_segment_monitor(CONFIG, dry_run=True)':'run_monitor(CONFIG, dry_run=True)';
  $('#impTxt').textContent=sg?'from segment_monitor import run_segment_monitor':'from monitor import run_monitor';
  $('#pasteHint').innerHTML=sg?'Paste it into the script that has <code>segment_monitor.py</code>. Try <code>dry_run=True</code> first: it prints the windows, the plan and the SQL, and runs nothing.'
    :'Paste it into the script that has <code>monitor.py</code>. Try <code>dry_run=True</code> first: it prints the plan and the SQL and runs nothing.';
  $('[data-k="title"]').value=state.title;$('[data-k="title"]').placeholder=sg?'Segment monitor':defOf('title');
  $('[data-k="out_path"]').value=state.out_path;$('[data-k="out_path"]').placeholder='/dbfs/FileStore/'+(sg?'segment':state.kind==='ratio'?'risk_ratio':'change')+'_monitor.html';
  if(sg)return;
  $('#srcHint').innerHTML=state.kind==='ratio'
    ?'Loan-level data, one row per loan. The monitor aggregates it in Spark: <code>ratio = sum(def) / sum(obs)</code>, and by distinct clients.'
    :'A SQL template run once per granularity × column. It must contain <code>'+PLACEHOLDERS.join('</code>, <code>')+'</code> and return <code>date_name, column_name, date_value, column_value, cnt_all</code>.';}

/* ---- render: sources ---- */
function renderSources(){if(state.kind==='segment'){renderSeg();return;}const L=state.sources[state.kind];
  $('#sources').innerHTML=L.map((s,i)=>'<div class="item" data-i="'+i+'"><div class="ihead"><b>Source '+(i+1)+'</b><span style="flex:1"></span>'+
    (state.kind==='count'?'<button class="x" data-a="tpl">Insert template</button>':'')+
    '<button class="x" data-a="dup">Copy</button><button class="x" data-a="del"'+(L.length<2?' disabled':'')+'>Remove</button></div><div class="grid" style="margin-top:6px">'+
    SRC_FIELDS[state.kind].map(f=>{const v=s[f.k]||'';
      const inp=f.type==='sql'?'<textarea class="in" data-f="'+f.k+'" spellcheck="false" placeholder="'+esc(f.ph||'')+'">'+esc(v)+'</textarea>'
        :'<input class="in" data-f="'+f.k+'" value="'+esc(v)+'" placeholder="'+esc(f.ph||'')+'" autocapitalize="off" spellcheck="false">';
      const tags=f.type==='list'&&listOf(v).length?'<div class="tags">'+listOf(v).map(c=>'<span class="tag">'+esc(c)+'</span>').join('')+'</div>':'';
      return '<label'+(f.type==='sql'?' style="grid-column:1/-1"':'')+'>'+esc(f.label)+(f.req?'':' <span class="muted">(optional)</span>')+inp+tags+'<div class="err" data-e="'+i+'.'+f.k+'"></div></label>';}).join('')+
    '</div></div>').join('');}

/* ---- render: settings ---- */
function setInput(s){const k=s.k,v=eff(k),d=defOf(k),chg=k in state.settings[state.kind];
  let h='';
  if(s.t==='bool')h='<label class="chip"><input type="checkbox" data-s="'+k+'"'+(v?' checked':'')+'> '+(v?'on':'off')+'</label>';
  else if(s.t==='grans')h=GRANS.map(g=>'<label class="chip"><input type="checkbox" data-s="'+k+'" data-g="'+g+'"'+(v.includes(g)?' checked':'')+'> '+g+'</label>').join('');
  else if(s.t==='gmap')h=Object.keys(d).map(g=>'<span class="gl">'+g+'</span><input class="in sm" data-s="'+k+'" data-g="'+g+'" inputmode="numeric" placeholder="'+d[g]+'" value="'+(chg&&v[g]!==d[g]?v[g]:'')+'">').join('');
  else if(s.t==='lagw')h=Object.keys(d).map(g=>'<span class="gl">'+g+'</span><input class="in sm" data-s="'+k+'" data-g="'+g+'" inputmode="decimal" placeholder="'+d[g]+'" value="'+(chg&&v[g]!==d[g]?v[g]:'')+'">').join('');
  else if(s.t==='cols')h='<input class="in wide" data-s="'+k+'" placeholder="all segment columns" value="'+esc(v?v.join(', '):'')+'">';
  else h='<input class="in'+(s.t==='text'?' wide':'')+'" data-s="'+k+'" '+(s.t==='text'?'':'inputmode="'+(s.t==='int'?'numeric':'decimal')+'" ')+'placeholder="'+esc(String(d))+'" value="'+(chg?esc(String(v)):'')+'">';
  return '<div class="set'+(chg?' chg':'')+'"><div class="sl">'+esc(s.l)+' <code>'+k+'</code></div><div class="sv">'+h+
    (chg?'<button class="x" data-r="'+k+'" title="Back to the default">default</button>':'')+'</div>'+(s.h?'<div class="sh">'+esc(s.h)+'</div>':'')+'<div class="err sh" data-e="set.'+k+'"></div></div>';}
function renderSettings(){const open=new Set([...document.querySelectorAll('details.grp[open]')].map(d=>d.dataset.g));
  const groups=SETS.map(g=>({g:g.g,items:g.items.filter(s=>has(s.k))})).filter(g=>g.items.length);
  $('#settings').innerHTML=groups.map((g,i)=>{const n=g.items.filter(s=>s.k in state.settings[state.kind]).length;
    return '<details class="grp" data-g="'+esc(g.g)+'"'+(open.has(g.g)||(!open.size&&i===0)?' open':'')+'><summary><span>'+esc(g.g)+(n?' <span class="dot">'+n+' changed</span>':'')+'</span></summary><div class="grpb">'+g.items.map(setInput).join('')+'</div></details>';}).join('');
  const n=Object.keys(state.settings[state.kind]).length;$('#setCount').textContent=n?'('+n+' changed)':'';}

/* ---- validation ---- */
function validate(){const sg=state.kind==='segment',V=sg?validateSeg():{errs:[],field:{}};
  const errs=V.errs,field=V.field,L=sg?[]:state.sources[state.kind],names={};
  const add=(key,msg)=>{field[key]=msg;errs.push(msg);};
  L.forEach((s,i)=>{const N='Source '+(i+1);
    SRC_FIELDS[state.kind].forEach(f=>{if(f.req&&!String(s[f.k]||'').trim())add(i+'.'+f.k,N+': '+f.label.replace(/ \(.*/,'')+' is empty.');});
    const nm=(s.name||'').trim();
    if(nm.includes('|'))add(i+'.name',N+': the id must not contain |.');
    if(nm&&names[nm])add(i+'.name',N+': the id "'+nm+'" is used twice.');names[nm]=1;
    if(state.kind==='count'){
      if(!(s.ts_col||'').trim()&&!(s.ts_expr||'').trim())add(i+'.ts_col',N+': give a timestamp column or an expression.');
      const miss=PLACEHOLDERS.filter(p=>(s.sql||'').trim()&&!(s.sql||'').includes(p));
      if(miss.length)add(i+'.sql',N+': the SQL does not contain '+miss.join(', ')+'.');}
    else{const lab=listOf(s.seg_cols).map(label),dup=lab.filter((c,j)=>lab.indexOf(c)!==j);
      if(dup.length)add(i+'.seg_cols',N+': two segment columns end with the same name ('+[...new Set(dup)].join(', ')+').');}});
  const S=state.settings[state.kind];
  Object.keys(S).forEach(k=>{const s=SET_BY_K[k],v=S[k];
    const bad=m=>add('set.'+k,s.l+': '+m);
    if(s.t==='int'&&!(Number.isInteger(v)&&v>=0))bad('a whole number ≥ 0.');
    if(s.t==='float'&&!(typeof v==='number'&&isFinite(v)&&v>=0))bad('a number ≥ 0.');
    if(s.t==='grans'&&!v.length)bad('tick at least one.');
    if((s.t==='gmap'||s.t==='lagw')&&Object.values(v).some(x=>!(typeof x==='number'&&isFinite(x)&&x>=0)))bad('numbers ≥ 0 only.');
    if(s.t==='text'&&!String(v).trim())bad('empty.');});
  if(state.kind==='ratio'&&S.explore_cols){const seg=new Set(L.flatMap(s=>listOf(s.seg_cols).map(label)));
    const out=S.explore_cols.filter(c=>!seg.has(label(c)));if(out.length)add('set.explore_cols','Explore columns not in any source\'s segment columns: '+out.join(', ')+'.');}
  return {errs,field};}

/* ---- Python output ---- */
function pyStr(s){s=String(s);
  if(s.includes('\n')){const body=s.replace(/\\/g,'\\\\').replace(/"""/g,'\\"\\"\\"');return '"""'+body+(body.endsWith('"')?'\\\n':'')+'"""';}
  return "'"+s.replace(/\\/g,'\\\\').replace(/'/g,"\\'")+"'";}
function py(v,ind,intKeys){const pad=' '.repeat(ind),pad2=' '.repeat(ind+4);
  if(v===null||v===undefined)return 'None';
  if(v===true)return 'True';if(v===false)return 'False';
  if(typeof v==='number'){if(Number.isInteger(v)&&Math.abs(v)>=100000)return String(v).replace(/\B(?=(\d{3})+(?!\d))/g,'_');return String(v);}
  if(typeof v==='string')return pyStr(v);
  if(Array.isArray(v))return '['+v.map(x=>py(x,ind)).join(', ')+']';
  const ks=Object.keys(v);if(!ks.length)return '{}';
  const flat=ks.every(k=>typeof v[k]!=='object'||v[k]===null||(Array.isArray(v[k])&&v[k].every(x=>typeof x!=='object'||x===null)));
  const key=k=>intKeys&&/^\d+$/.test(k)?k:pyStr(k);
  if(flat&&ks.length<=6)return '{'+ks.map(k=>key(k)+': '+py(v[k],ind)).join(', ')+'}';
  return '{\n'+ks.map(k=>pad2+key(k)+': '+py(v[k],ind+4)+',').join('\n')+'\n'+pad+'}';}
function configObj(){const kd=state.kind,o={kind:kd};
  if(state.title.trim())o.title=state.title.trim();
  if(state.out_path.trim())o.out_path=state.out_path.trim();
  o.sources=state.sources[kd].map(s=>{const r={};SRC_FIELDS[kd].forEach(f=>{let v=String(s[f.k]||'').trim();
    if(f.type==='sql'){v=String(s[f.k]||'').replace(/\s+$/,'');if(v.includes('\n'))v+='\n';}
    if(f.type==='list'){r[f.k]=listOf(v);return;}
    if(!v){if(f.none)r[f.k]=null;return;}
    r[f.k]=v;});
    if(kd==='count'&&r.ts_expr)delete r.ts_col;return r;});
  const S=state.settings[kd],out={};
  SETS.forEach(g=>g.items.forEach(s=>{if(s.k in S)out[s.k]=s.t==='gmap'||s.t==='lagw'?Object.assign({},defOf(s.k),S[s.k]):S[s.k];}));
  if(Object.keys(out).length)o.settings=out;return o;}
function generate(){if(state.kind==='segment')return generateSeg();const o=configObj();let t='CONFIG = {\n';
  Object.keys(o).forEach(k=>{
    if(k==='sources')t+="    'sources': [\n"+o.sources.map(s=>'        {\n'+Object.keys(s).map(f=>"            "+pyStr(f)+': '+py(s[f],12)+',').join('\n')+'\n        },').join('\n')+'\n    ],\n';
    else if(k==='settings')t+="    'settings': {\n"+Object.keys(o.settings).map(s=>'        '+pyStr(s)+': '+py(o.settings[s],8,SET_BY_K[s].t==='lagw')+',').join('\n')+'\n    },\n';
    else t+='    '+pyStr(k)+': '+py(o[k],4)+',\n';});
  t+='}\n';
  const head=state.imp?'from monitor import run_monitor\n\n':'';
  const tail=state.tail==='run'?'\nr = run_monitor(CONFIG)\n':state.tail==='dry'?'\nrun_monitor(CONFIG, dry_run=True)   # prints the plan and the SQL, runs nothing\n':'';
  return head+t+tail;}

/* ---- render: output ---- */
function renderOut(){const v=validate();lastErr=v.errs;
  document.querySelectorAll('[data-e]').forEach(e=>{e.textContent=v.field[e.dataset.e]||'';});
  document.querySelectorAll('[data-f]').forEach(inp=>{const i=inp.closest('.item').dataset.i;inp.classList.toggle('bad',!!v.field[i+'.'+inp.dataset.f]);});
  document.querySelectorAll('[data-mf]').forEach(inp=>{const i=inp.closest('.item').dataset.mi;inp.classList.toggle('bad',!!v.field['m'+i+'.'+inp.dataset.mf]);});
  $('#errs').innerHTML=v.errs.length?'<div class="errs"><b>Fix before copying:</b><ul>'+v.errs.map(e=>'<li>'+esc(e)+'</li>').join('')+'</ul></div>':'';
  $('#code').textContent=generate();$('#tail').value=state.tail;$('#imp').checked=state.imp;}
function all(){renderKind();renderSources();renderSettings();renderOut();}

/* ---- import / export ---- */
function stamp(){const d=new Date(),z=n=>String(n).padStart(2,'0');return d.getFullYear()+z(d.getMonth()+1)+z(d.getDate())+'-'+z(d.getHours())+z(d.getMinutes());}
function download(name,text,type){const a=document.createElement('a');a.href=URL.createObjectURL(new Blob([text],{type}));a.download=name;document.body.appendChild(a);a.click();setTimeout(()=>{URL.revokeObjectURL(a.href);a.remove();},800);}
function exportSettings(){download('monitor-config-settings-'+stamp()+'.json',JSON.stringify({app:APP_ID,v:1,exported:new Date().toISOString(),data:state},null,2),'application/json');}
function sheet(h){$('#sheetc').innerHTML=h;$('#sheet').classList.remove('hidden');}
function closeSheet(){$('#sheet').classList.add('hidden');pending=null;}
async function importFile(file){
  let o;try{o=JSON.parse(await file.text());}catch(e){return sheet('<h3>Import settings</h3><p>This file is not valid JSON.</p><div class="row-end"><button data-s="close">Close</button></div>');}
  if(!o||o.app!==APP_ID||!o.data)return sheet('<h3>Import settings</h3><p>'+(o&&o.app?'This file is from a different app ('+esc(String(o.app).slice(0,40))+').':'This is not a Monitor Config Builder settings file.')+'</p><div class="row-end"><button data-s="close">Close</button></div>');
  pending=sanitize(o.data);
  const n=KINDS.map(k=>pending.sources[k].length+' '+k).join(' and ')+' source(s), and '+pending.seg.metrics.length+' segment-monitor metric(s)';
  sheet('<h3>Import settings</h3><p>The file has '+n+'.</p><ul class="muted" style="font-size:13px;padding-left:18px"><li><b>Merge</b> keeps what you have, and adds the file’s sources and metrics (new names only) and the settings you haven’t changed.</li><li><b>Replace</b> takes everything from the file.</li></ul><div class="row-end"><button data-s="close">Cancel</button><button data-s="merge">Merge</button><button class="primary" data-s="replace">Replace</button></div>');}
function merge(p){KINDS.forEach(kd=>{const have=new Set(state.sources[kd].map(s=>s.name));
  p.sources[kd].forEach(s=>{if(!have.has(s.name))state.sources[kd].push(s);});});
  MODES.forEach(kd=>Object.keys(p.settings[kd]).forEach(k=>{if(!(k in state.settings[kd]))state.settings[kd][k]=p.settings[kd][k];}));
  const hm=new Set(state.seg.metrics.map(m=>m.name));p.seg.metrics.forEach(m=>{if(!hm.has(m.name))state.seg.metrics.push(m);});
  if(!state.title)state.title=p.title;if(!state.out_path)state.out_path=p.out_path;}

/* ---- events ---- */
function parseNum(s,t){s=String(s).trim().replace(/[_\s,]/g,'');if(s==='')return undefined;const n=Number(s);return t==='int'&&Number.isInteger(n)?n:(isFinite(n)?n:NaN);}
function onSet(t){const k=t.dataset.s,s=SET_BY_K[k],d=defOf(k);
  if(s.t==='bool')setVal(k,t.checked);
  else if(s.t==='grans'){const v=GRANS.filter(g=>document.querySelector('[data-s="grans"][data-g="'+g+'"]').checked);setVal(k,v);}
  else if(s.t==='gmap'||s.t==='lagw'){const v={};Object.keys(d).forEach(g=>{const x=parseNum(document.querySelector('[data-s="'+k+'"][data-g="'+g+'"]').value,s.t==='gmap'?'int':'float');v[g]=x===undefined?d[g]:x;});setVal(k,v);}
  else if(s.t==='cols'){const v=listOf(t.value);setVal(k,v.length?v:null);}
  else if(s.t==='text'){const v=t.value;setVal(k,v.trim()===''?undefined:v);}
  else{const x=parseNum(t.value,s.t);setVal(k,x);}}
function init(){
  load();applyTheme();
  document.addEventListener('input',e=>{const t=e.target;
    if(t.dataset.k){state[t.dataset.k]=t.value;save();renderOut();return;}
    if(t.dataset.f){const i=+t.closest('.item').dataset.i;state.sources[state.kind][i][t.dataset.f]=t.value;save();
      if(t.tagName==='INPUT'&&SRC_FIELDS[state.kind].find(f=>f.k===t.dataset.f).type==='list'){const lab=t.closest('label');let tg=lab.querySelector('.tags');
        const L=listOf(t.value);if(!tg){tg=document.createElement('div');tg.className='tags';t.after(tg);}tg.innerHTML=L.map(c=>'<span class="tag">'+esc(c)+'</span>').join('');}
      renderOut();return;}
    if(t.dataset.s&&t.type!=='checkbox'){onSet(t);save();renderOut();const row=t.closest('.set'),k=t.dataset.s;row.classList.toggle('chg',k in state.settings[state.kind]);}});
  document.addEventListener('change',e=>{const t=e.target;
    if(t.dataset.s&&t.type==='checkbox'){onSet(t);save();renderSettings();renderOut();}
    if(t.dataset.s&&t.type!=='checkbox'){renderSettings();renderOut();}
    if(t.id==='tail'){state.tail=t.value;save();renderOut();}
    if(t.id==='imp'){state.imp=t.checked;save();renderOut();}
    if(t.classList.contains('themeSel')){try{localStorage.setItem(TKEY,t.value);}catch(err){}applyTheme(t.value);}});
  document.addEventListener('click',e=>{const b=e.target.closest('button');if(!b)return;
    if(b.dataset.kind){state.kind=b.dataset.kind;save();all();return;}
    if(b.dataset.r){delete state.settings[state.kind][b.dataset.r];save();renderSettings();renderOut();return;}
    const it=b.closest('.item');if(it&&b.dataset.a){const i=+it.dataset.i,L=state.sources[state.kind];
      if(b.dataset.a==='del'&&L.length>1)L.splice(i,1);
      if(b.dataset.a==='dup'){const c=clone(L[i]);c.name=(c.name||'source')+'_2';L.splice(i+1,0,c);}
      if(b.dataset.a==='tpl')L[i].sql=COUNT_SQL;
      save();renderSources();renderOut();}
    if(b.classList.contains('impSet'))$('#setIn').click();
    if(b.classList.contains('expSet'))exportSettings();});
  $('#addSrc').onclick=()=>{const L=state.sources[state.kind],s=EX_SRC[state.kind]();s.name=s.name+'_'+(L.length+1);L.push(s);save();renderSources();renderOut();};
  $('#setIn').onchange=e=>{const f=e.target.files[0];e.target.value='';if(f)importFile(f);};
  $('#reset').onclick=()=>sheet('<h3>Reset</h3><p>Go back to the example settings? Your current settings are lost unless you export them first.</p><div class="row-end"><button data-s="close">Cancel</button><button class="primary" data-s="reset">Reset</button></div>');
  $('#copy').onclick=async()=>{if(lastErr.length)return banner('Fix the problems listed above first.',true);
    try{await navigator.clipboard.writeText(generate());banner('Copied.');}catch(e){const r=document.createRange();r.selectNodeContents($('#code'));const s=getSelection();s.removeAllRanges();s.addRange(r);banner('Selected: press Ctrl+C to copy.');}};
  $('#sheet').addEventListener('click',e=>{const b=e.target.closest('[data-s]');if(e.target.id==='sheet'||(b&&b.dataset.s==='close'))return closeSheet();if(!b)return;
    if(b.dataset.s==='reset'){state=newState();save();closeSheet();all();banner('Settings reset.');}
    if(pending&&b.dataset.s==='replace'){state=pending;save();closeSheet();all();banner('Settings replaced.');}
    if(pending&&b.dataset.s==='merge'){merge(pending);save();closeSheet();all();banner('Settings merged.');}});
  try{localStorage.setItem('monitorcfg.__t','1');localStorage.removeItem('monitorcfg.__t');}catch(e){storageOk=false;banner();}
  all();}
init();
