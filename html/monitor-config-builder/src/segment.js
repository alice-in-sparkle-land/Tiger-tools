/* ================= Segment monitor mode (segment_monitor.py) ================= */
const SEG_TYPES=['rate','count','sum','mean'];
const SEG_TF_TYPES=['calendar','rolling','peers'];
const SEG_MF={                      // fields per metric type
  rate:[['flag','Flag (0/1 column or SQL condition)','n_bad_rules > 0',1],['base','Base (optional; blank = all rows)','f_pd30_obs'],
        ['where','Only rows where (optional)',"status = 'approved'"],['units','Count by (comma separated)','rows, client_id'],
        ['min_mature','Min observable share (optional, e.g. 0.8)','']],
  count:[['where','Only rows where (optional)',"model = 'iphone17_orange'"],['units','Count by','rows']],
  sum:[['col','Amount column','approved_amount',1],['where','Only rows where (optional)','']],
  mean:[['col','Amount column','approved_amount',1],['where','Only rows where (optional)','']]
};
function newSeg(){return {data:'select * from your_schema.your_txn_table',date_col:'txn_date',as_of:'',amount_col:'',
  imp_col:'',imp_where:'',imp_label:'',segments:'channel, region, product',entities:'client_id, seller_id',
  metrics:[{name:'bad_rule',type:'rate',flag:'n_bad_rules > 0'},{name:'repeat',type:'rate',flag:'n_appl_30d >= 3'},{name:'volume',type:'count'}],
  tfs:[{type:'calendar',gran:'weekly'},{type:'rolling',recent_days:'7',base_from:'8',base_to:'35'},{type:'peers',recent_days:'7'}],
  combo_on:false,combo_cols:'',combo_depth:'3',combo_recent:'7',combo_from:'8',combo_to:'35',combo_top:''};}
function sanitizeSeg(o){const s=newSeg();if(!o||typeof o!=='object')return s;
  Object.keys(s).forEach(k=>{if(k==='metrics'||k==='tfs')return;if(k==='combo_on'){s[k]=!!o[k];return;}if(typeof o[k]==='string')s[k]=o[k];});
  const str=x=>{const r={};Object.keys(x||{}).forEach(k=>{if(typeof x[k]==='string')r[k]=x[k];});return r;};
  if(Array.isArray(o.metrics))s.metrics=o.metrics.filter(x=>x&&typeof x==='object').map(str).map(m=>SEG_TYPES.includes(m.type)?m:Object.assign(m,{type:'rate'}));
  if(Array.isArray(o.tfs))s.tfs=o.tfs.filter(x=>x&&typeof x==='object').map(str).map(t=>SEG_TF_TYPES.includes(t.type)?t:Object.assign(t,{type:'calendar'}));
  return s;}
const segSpecs=s=>listOf(s).map(x=>x.split('+').map(c=>c.trim()).filter(Boolean));
const segName=cols=>cols.map(label).join('+');
const tfName=t=>t.type==='calendar'?(t.gran||'weekly'):t.type==='rolling'?`${t.recent_days}d vs ${t.base_from}-${t.base_to}d`:`peers ${t.recent_days}d`;
const intOf=s=>{s=String(s==null?'':s).trim();if(s==='')return undefined;const n=Number(s);return Number.isInteger(n)?n:NaN;};
const numOf=s=>{s=String(s==null?'':s).trim().replace(/[_,\s]/g,'');if(s==='')return undefined;const n=Number(s);return isFinite(n)?n:NaN;};

function renderSeg(){const S=state.seg;
  const inp=(k,ph,wide)=>`<input class="in" data-sk="${k}" value="${esc(S[k]||'')}" placeholder="${esc(ph)}" autocapitalize="off" spellcheck="false"${wide?' style="grid-column:1/-1"':''}>`;
  const L=(lab,k,ph,opt)=>`<label>${esc(lab)}${opt?' <span class="muted">(optional)</span>':''}${inp(k,ph)}<div class="err" data-e="seg.${k}"></div></label>`;
  let h=`<section class="card"><h2>2. Data</h2><div class="grid">
    <label style="grid-column:1/-1">Data SQL (one row per transaction / application / loan)<textarea class="in" data-sk="data" spellcheck="false">${esc(S.data)}</textarea><div class="err" data-e="seg.data"></div></label>
    ${L('Date column','date_col','txn_date')}${L('As of (YYYY-MM-DD; blank = today)','as_of','2026-10-31',1)}
    ${L('Amount column (for the "or amount above" volume gate)','amount_col','txn_amount',1)}</div>
    <h3 style="margin:12px 0 4px">Impact <span class="muted">(optional): the money the report's "Min impact" box and the combinations' ranking use</span></h3><div class="grid">
    ${L('Money column','imp_col','approved_amount',1)}${L('Only rows where','imp_where',"status = 'approved'",1)}${L('Label in the report','imp_label','approved amount',1)}</div></section>`;
  h+=`<section class="card"><h2>3. Segments and entities</h2><div class="grid">
    <label style="grid-column:1/-1">Segments (comma separated; join with + for a combination, e.g. <code>shop + region</code>)${inp('segments','channel, region, shop + region')}<div class="tags">${segSpecs(S.segments).map(c=>`<span class="tag">${esc(c.join(' + '))}</span>`).join('')}</div><div class="err" data-e="seg.segments"></div></label>
    <label style="grid-column:1/-1">Entities checked for concentration <span class="muted">(optional)</span>${inp('entities','client_id, seller_id, device_id')}<div class="err" data-e="seg.entities"></div></label></div></section>`;
  h+=`<section class="card"><h2>4. Metrics <span class="muted">(what to measure; only increases are flagged)</span></h2><div id="segM">`+S.metrics.map((m,i)=>`<div class="item" data-mi="${i}"><div class="ihead"><b>Metric ${i+1}</b><span style="flex:1"></span><button class="x" data-ma="dup">Copy</button><button class="x" data-ma="del"${S.metrics.length<2?' disabled':''}>Remove</button></div>
    <div class="grid" style="margin-top:6px"><label>Name<input class="in" data-mf="name" value="${esc(m.name||'')}" placeholder="bad_rule"><div class="err" data-e="m${i}.name"></div></label>
    <label>Type<select class="in" data-mf="type">${SEG_TYPES.map(t=>`<option${t===m.type?' selected':''}>${t}</option>`).join('')}</select></label>`+
    SEG_MF[m.type].map(([k,lab,ph,req])=>`<label>${esc(lab)}${req?'':''}<input class="in" data-mf="${k}" value="${esc(m[k]||'')}" placeholder="${esc(ph)}" autocapitalize="off" spellcheck="false"><div class="err" data-e="m${i}.${k}"></div></label>`).join('')+
    `</div></div>`).join('')+`</div><button id="segAddM" class="wide">+ Add metric</button>
    <p class="hint"><b>rate</b> = flagged / base, e.g. share of applications hitting a bad rule; <b>count</b> = volume and share of its column, e.g. applications for the hot product; <b>sum</b> / <b>mean</b> = an amount.</p></section>`;
  h+=`<section class="card"><h2>5. Timeframes</h2><div id="segT">`+S.tfs.map((t,i)=>`<div class="item" data-ti="${i}"><div class="ihead"><b>${esc(tfName(t))}</b><span style="flex:1"></span><button class="x" data-ta="del"${S.tfs.length<2?' disabled':''}>Remove</button></div>
    <div class="grid" style="margin-top:6px"><label>Type<select class="in" data-tf="type">${SEG_TF_TYPES.map(x=>`<option${x===t.type?' selected':''}>${x}</option>`).join('')}</select></label>`+
    (t.type==='calendar'?`<label>Granularity<select class="in" data-tf="gran">${GRANS.map(g=>`<option${g===(t.gran||'weekly')?' selected':''}>${g}</option>`).join('')}</select></label>
      <label>Recent periods scored <span class="muted">(blank = ${PY_DEFAULTS.segment.recent})</span><input class="in" data-tf="recent" value="${esc(t.recent||'')}" inputmode="numeric"></label>
      <label>History periods <span class="muted">(blank = ${PY_DEFAULTS.segment.history[t.gran||'weekly']})</span><input class="in" data-tf="history" value="${esc(t.history||'')}" inputmode="numeric"></label>`
     :`<label>Recent days<input class="in" data-tf="recent_days" value="${esc(t.recent_days||'')}" inputmode="numeric"></label>`+
      (t.type==='rolling'?`<label>Base from day<input class="in" data-tf="base_from" value="${esc(t.base_from||'')}" inputmode="numeric"></label><label>… to day<input class="in" data-tf="base_to" value="${esc(t.base_to||'')}" inputmode="numeric"></label>`:''))+
    `<div class="err" data-e="t${i}" style="grid-column:1/-1"></div></div></div>`).join('')+`</div><button id="segAddT" class="wide">+ Add timeframe</button>
    <p class="hint"><b>calendar</b>: z-score of the last complete periods against the segment's own history. <b>rolling</b>: last N days against earlier days (day 1 = as of), Fisher. <b>peers</b>: the segment against the rest of its column, Fisher.</p></section>`;
  h+=`<section class="card"><h2>6. Top-impact combinations <label class="chip" style="font-weight:400"><input type="checkbox" data-sk="combo_on"${S.combo_on?' checked':''}> on</label></h2>`+
    (S.combo_on?`<div class="grid"><label style="grid-column:1/-1">Columns to combine${inp('combo_cols','age_band, province, model, shop')}<div class="err" data-e="seg.combo_cols"></div></label>
      ${L('Up to how many columns at once (1-4)','combo_depth','3')}${L('Recent days','combo_recent','7')}${L('Base from day','combo_from','8')}${L('… to day','combo_to','35')}${L('Combinations shown','combo_top','50',1)}</div>
      <p class="hint">Every combination is tested on the rate and count metrics; the significant ones are ranked by money above normal (set Impact above).</p>`
     :'<p class="hint">Off. Turn on to search every combination of chosen columns (e.g. age 50+ × Tây Ninh × iPhone 17 orange) for the most money above normal.</p>')+`</section>`;
  $('#segForm').innerHTML=h;}

function validateSeg(){const S=state.seg,errs=[],field={};
  const add=(k,m)=>{field[k]=m;errs.push(m);};
  if(!S.data.trim())add('seg.data','Data SQL is empty.');
  if(!S.date_col.trim())add('seg.date_col','Date column is empty.');
  if(S.as_of.trim()&&!/^\d{4}-\d{2}-\d{2}$/.test(S.as_of.trim()))add('seg.as_of','As of must be YYYY-MM-DD or blank.');
  if((S.imp_where.trim()||S.imp_label.trim())&&!S.imp_col.trim())add('seg.imp_col','Impact: give the money column.');
  const sp=segSpecs(S.segments);if(!sp.length)add('seg.segments','Give at least one segment column.');
  const nm=sp.map(segName),dup=nm.filter((x,i)=>nm.indexOf(x)!==i);if(dup.length)add('seg.segments','Segments listed twice: '+[...new Set(dup)].join(', ')+'.');
  const names={};
  S.metrics.forEach((m,i)=>{const N='Metric '+(i+1);
    if(!(m.name||'').trim())add(`m${i}.name`,N+': the name is empty.');
    else if(m.name.includes('|'))add(`m${i}.name`,N+': the name must not contain |.');
    else if(names[m.name.trim()])add(`m${i}.name`,N+': the name "'+m.name.trim()+'" is used twice.');
    names[(m.name||'').trim()]=1;
    if(m.type==='rate'&&!(m.flag||'').trim())add(`m${i}.flag`,N+': a rate needs a flag.');
    if((m.type==='sum'||m.type==='mean')&&!(m.col||'').trim())add(`m${i}.col`,N+': give the amount column.');
    const mm=numOf(m.min_mature);if(m.type==='rate'&&mm!==undefined&&!(mm>0&&mm<=1))add(`m${i}.min_mature`,N+': min observable share is between 0 and 1.');
    const u=listOf(m.units);if(u.length&&new Set(u).size!==u.length)add(`m${i}.units`,N+': a unit is listed twice.');});
  if(!S.metrics.length)errs.push('Add at least one metric.');
  const tn={};
  S.tfs.forEach((t,i)=>{const N='Timeframe '+(i+1);
    if(t.type==='calendar'){['recent','history'].forEach(k=>{const v=intOf(t[k]);if(v!==undefined&&!(v>=1))add(`t${i}`,N+': '+k+' must be a whole number ≥ 1.');});}
    else{const r=intOf(t.recent_days);if(!(r>=1))add(`t${i}`,N+': recent days must be a whole number ≥ 1.');
      if(t.type==='rolling'){const a=intOf(t.base_from),b=intOf(t.base_to);if(!(r<a&&a<=b))add(`t${i}`,N+': base days must satisfy recent < from ≤ to, e.g. 7 and 8 to 35.');}}
    const n=tfName(t);if(tn[n])add(`t${i}`,N+': "'+n+'" is listed twice.');tn[n]=1;});
  if(!S.tfs.length)errs.push('Add at least one timeframe.');
  if(S.combo_on){const c=listOf(S.combo_cols);if(!c.length)add('seg.combo_cols','Combinations: list the columns to combine.');
    if(new Set(c).size!==c.length)add('seg.combo_cols','Combinations: a column is listed twice.');
    const d=intOf(S.combo_depth);if(!(d>=1&&d<=4))add('seg.combo_depth','Combinations: up to 1-4 columns at once.');
    const r=intOf(S.combo_recent),a=intOf(S.combo_from),b=intOf(S.combo_to);if(!(r>=1&&r<a&&a<=b))add('seg.combo_recent','Combinations: recent < base from ≤ base to, e.g. 7 and 8 to 35.');
    const tp=intOf(S.combo_top);if(tp!==undefined&&!(tp>=1))add('seg.combo_top','Combinations shown: a whole number ≥ 1.');}
  if('min_amt' in state.settings.segment&&state.settings.segment.min_amt!=null&&!S.amount_col.trim())errs.push('Setting "… or amount above" needs the amount column (2. Data).');
  return {errs,field};}

function configSeg(){const S=state.seg,o={};
  if(state.title.trim())o.title=state.title.trim();
  if(state.out_path.trim())o.out_path=state.out_path.trim();
  o.data=S.data.replace(/\s+$/,'');if(o.data.includes('\n'))o.data+='\n';
  o.date_col=S.date_col.trim();o.as_of=S.as_of.trim()||null;
  o.segments=segSpecs(S.segments).map(c=>c.length>1?c:c[0]);
  const ents=listOf(S.entities);if(ents.length)o.entities=ents;
  if(S.amount_col.trim())o.amount_col=S.amount_col.trim();
  if(S.imp_col.trim()){o.impact={col:S.imp_col.trim()};if(S.imp_where.trim())o.impact.where=S.imp_where.trim();if(S.imp_label.trim())o.impact.label=S.imp_label.trim();}
  o.metrics=S.metrics.map(m=>{const r={name:(m.name||'').trim(),type:m.type};
    SEG_MF[m.type].forEach(([k])=>{const v=String(m[k]||'').trim();if(!v)return;
      if(k==='units'){const u=listOf(v);if(!(u.length===1&&u[0]==='rows'))r.units=u;return;}
      if(k==='min_mature'){r.min_mature=numOf(v);return;}r[k]=v;});return r;});
  o.timeframes=S.tfs.map(t=>{if(t.type==='calendar'){const r={type:'calendar',gran:t.gran||'weekly'};const a=intOf(t.recent),b=intOf(t.history);if(a!==undefined)r.recent=a;if(b!==undefined)r.history=b;return r;}
    const r={type:t.type,recent_days:intOf(t.recent_days)};if(t.type==='rolling')r.base_days=[intOf(t.base_from),intOf(t.base_to)];return r;});
  if(S.combo_on){o.combos={cols:listOf(S.combo_cols),max_depth:intOf(S.combo_depth),recent_days:intOf(S.combo_recent),base_days:[intOf(S.combo_from),intOf(S.combo_to)]};
    const tp=intOf(S.combo_top);if(tp!==undefined)o.combos.top=tp;}
  const SS=state.settings.segment,out={};
  SETS.forEach(g=>g.items.forEach(s=>{if(s.k in SS&&s.k in PY_DEFAULTS.segment)out[s.k]=s.t==='gmap'||s.t==='lagw'?Object.assign({},PY_DEFAULTS.segment[s.k],SS[s.k]):SS[s.k];}));
  if(Object.keys(out).length)o.settings=out;
  return o;}
function generateSeg(){const o=configSeg();let t='CONFIG = {\n';
  Object.keys(o).forEach(k=>{
    if(k==='metrics'||k==='timeframes')t+='    '+pyStr(k)+': [\n'+o[k].map(x=>'        '+py(x,8)+',').join('\n')+'\n    ],\n';
    else if(k==='settings')t+="    'settings': {\n"+Object.keys(o.settings).map(s=>'        '+pyStr(s)+': '+py(o.settings[s],8,SET_BY_K[s].t==='lagw')+',').join('\n')+'\n    },\n';
    else t+='    '+pyStr(k)+': '+py(o[k],4)+',\n';});
  t+='}\n';
  const head=state.imp?'from segment_monitor import run_segment_monitor\n\n':'';
  const tail=state.tail==='run'?'\nr = run_segment_monitor(CONFIG)\n':state.tail==='dry'?'\nrun_segment_monitor(CONFIG, dry_run=True)   # prints the windows, the plan and the SQL, runs nothing\n':'';
  return head+t+tail;}

// events of the segment form
document.addEventListener('input',e=>{const t=e.target;if(state.kind!=='segment')return;
  if(t.dataset.sk&&t.type!=='checkbox'){state.seg[t.dataset.sk]=t.value;save();
    if(t.dataset.sk==='segments'){const tg=t.parentNode.querySelector('.tags');if(tg)tg.innerHTML=segSpecs(t.value).map(c=>`<span class="tag">${esc(c.join(' + '))}</span>`).join('');}
    renderOut();return;}
  if(t.dataset.mf&&t.tagName!=='SELECT'){state.seg.metrics[+t.closest('.item').dataset.mi][t.dataset.mf]=t.value;save();renderOut();return;}
  if(t.dataset.tf&&t.tagName!=='SELECT'){state.seg.tfs[+t.closest('.item').dataset.ti][t.dataset.tf]=t.value;save();
    const hd=t.closest('.item').querySelector('.ihead b');if(hd)hd.textContent=tfName(state.seg.tfs[+t.closest('.item').dataset.ti]);renderOut();}});
document.addEventListener('change',e=>{const t=e.target;if(state.kind!=='segment')return;
  if(t.dataset.sk==='combo_on'){state.seg.combo_on=t.checked;save();renderSeg();renderOut();return;}
  if(t.dataset.mf==='type'){state.seg.metrics[+t.closest('.item').dataset.mi].type=t.value;save();renderSeg();renderOut();return;}
  if(t.dataset.tf&&t.tagName==='SELECT'){const T=state.seg.tfs[+t.closest('.item').dataset.ti];T[t.dataset.tf]=t.value;
    if(t.dataset.tf==='type'){if(t.value!=='calendar'){T.recent_days=T.recent_days||'7';if(t.value==='rolling'){T.base_from=T.base_from||'8';T.base_to=T.base_to||'35';}}else T.gran=T.gran||'weekly';}
    save();renderSeg();renderOut();}});
document.addEventListener('click',e=>{const b=e.target.closest('button');if(!b||state.kind!=='segment')return;
  const S=state.seg;
  if(b.id==='segAddM'){S.metrics.push({name:'metric_'+(S.metrics.length+1),type:'rate',flag:''});save();renderSeg();renderOut();return;}
  if(b.id==='segAddT'){S.tfs.push({type:'rolling',recent_days:'14',base_from:'15',base_to:'60'});save();renderSeg();renderOut();return;}
  const mi=b.closest('[data-mi]');if(mi&&b.dataset.ma){const i=+mi.dataset.mi;
    if(b.dataset.ma==='del'&&S.metrics.length>1)S.metrics.splice(i,1);
    if(b.dataset.ma==='dup'){const c=clone(S.metrics[i]);c.name=(c.name||'metric')+'_2';S.metrics.splice(i+1,0,c);}
    save();renderSeg();renderOut();return;}
  const ti=b.closest('[data-ti]');if(ti&&b.dataset.ta==='del'&&S.tfs.length>1){S.tfs.splice(+ti.dataset.ti,1);save();renderSeg();renderOut();}});
