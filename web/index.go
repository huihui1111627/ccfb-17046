package web

// indexHTML is the single-page dashboard. It polls the JSON API and renders:
//   - a grid of every node, colored by the selected observer's view of it;
//   - per-node state counters, message rates and flap markers;
//   - a traffic chart (messages per logical second);
//   - the membership-change log with propagation timing.
const indexHTML = `<!DOCTYPE html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>MemberNet · 去中心化成员视图</title>
<style>
  :root {
    --bg:#0e1116; --panel:#171c24; --line:#262d3a; --text:#d7dde7;
    --muted:#8a94a6; --alive:#3fb96b; --suspect:#e8b34b; --dead:#e0564b;
    --flap:#b07cf0; --unknown:#5a6373; --accent:#4aa3ff;
  }
  * { box-sizing:border-box; }
  body { margin:0; background:var(--bg); color:var(--text);
    font:13px/1.5 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,"PingFang SC","Microsoft YaHei",sans-serif; }
  header { padding:12px 18px; border-bottom:1px solid var(--line);
    display:flex; align-items:center; gap:18px; flex-wrap:wrap; }
  header h1 { font-size:16px; margin:0; font-weight:600; }
  .stat { display:flex; flex-direction:column; }
  .stat b { font-size:16px; }
  .stat span { color:var(--muted); font-size:11px; }
  main { display:grid; grid-template-columns:1fr 380px; gap:14px; padding:14px 18px; }
  .panel { background:var(--panel); border:1px solid var(--line); border-radius:10px; padding:14px; }
  .panel h2 { font-size:13px; margin:0 0 10px; color:var(--muted); font-weight:600;
    text-transform:uppercase; letter-spacing:.05em; }
  .toolbar { display:flex; gap:10px; align-items:center; margin-bottom:12px; flex-wrap:wrap; }
  select,button { background:#10151d; color:var(--text); border:1px solid var(--line);
    border-radius:7px; padding:6px 10px; font-size:12px; }
  button { cursor:pointer; }
  button:hover { border-color:var(--accent); }
  .grid { display:grid; grid-template-columns:repeat(auto-fill,minmax(34px,1fr)); gap:6px; }
  .cell { aspect-ratio:1; border-radius:7px; display:flex; align-items:center; justify-content:center;
    font-size:9px; color:#0b0e13; font-weight:700; cursor:pointer; position:relative;
    border:1px solid rgba(0,0,0,.3); transition:transform .08s; }
  .cell:hover { transform:scale(1.12); z-index:2; }
  .cell.alive { background:var(--alive); }
  .cell.suspect { background:var(--suspect); }
  .cell.dead { background:var(--dead); }
  .cell.unknown { background:var(--unknown); color:#cdd3dd; }
  .cell.offline { background:#202632; color:#566; border-style:dashed; }
  .cell .flap-dot { position:absolute; top:2px; right:2px; width:7px; height:7px;
    border-radius:50%; background:var(--flap); box-shadow:0 0 6px var(--flap); }
  .legend { display:flex; gap:14px; margin-top:12px; flex-wrap:wrap; color:var(--muted); font-size:11px; }
  .legend i { display:inline-block; width:11px; height:11px; border-radius:3px; margin-right:5px;
    vertical-align:-1px; }
  table { width:100%; border-collapse:collapse; font-size:12px; }
  th,td { text-align:left; padding:5px 6px; border-bottom:1px solid var(--line); }
  th { color:var(--muted); font-weight:500; }
  .pill { padding:1px 7px; border-radius:10px; font-size:11px; font-weight:600; }
  .pill.alive { background:rgba(63,185,107,.18); color:var(--alive); }
  .pill.suspect { background:rgba(232,179,75,.18); color:var(--suspect); }
  .pill.dead { background:rgba(224,86,75,.18); color:var(--dead); }
  .pill.flap { background:rgba(176,124,240,.18); color:var(--flap); }
  .scroll { max-height:240px; overflow:auto; }
  canvas { width:100%; height:140px; }
  .detail { font-size:12px; }
  .detail .row { display:flex; justify-content:space-between; padding:4px 0; border-bottom:1px solid var(--line); }
  .detail .row span:first-child { color:var(--muted); }
  .muted { color:var(--muted); }
  @media (max-width:980px){ main{ grid-template-columns:1fr; } }
</style>
</head>
<body>
<header>
  <h1>MemberNet 成员视图</h1>
  <div class="stat"><b id="clock">–</b><span>模拟时间</span></div>
  <div class="stat"><b id="cnt-alive">–</b><span>存活进程</span></div>
  <div class="stat"><b id="cnt-suspect">–</b><span>怀疑中</span></div>
  <div class="stat"><b id="cnt-dead">–</b><span>判死</span></div>
  <div class="stat"><b id="cnt-flap">–</b><span>抖动站</span></div>
  <div class="stat"><b id="cnt-fp">0</b><span>误判(健康站判死)</span></div>
  <div class="stat"><b id="cnt-msg">–</b><span>消息/秒(全网)</span></div>
</header>
<main>
  <section class="panel">
    <div class="toolbar">
      <label class="muted">观察者视角
        <select id="observer"></select>
      </label>
      <button id="refresh">暂停刷新</button>
      <span class="muted">点击方块查看该成员在所选观察者眼中的详情</span>
    </div>
    <div class="grid" id="grid"></div>
    <div class="legend">
      <span><i style="background:var(--alive)"></i>存活</span>
      <span><i style="background:var(--suspect)"></i>怀疑</span>
      <span><i style="background:var(--dead)"></i>判死</span>
      <span><i style="background:var(--unknown)"></i>未知</span>
      <span><i style="background:#202632;border:1px dashed #566"></i>进程已停</span>
      <span><i style="background:var(--flap)"></i>抖动标记(紫点)</span>
    </div>
    <h2 style="margin-top:18px">全网每秒收发消息</h2>
    <canvas id="chart" width="900" height="140"></canvas>
  </section>

  <aside>
    <div class="panel" style="margin-bottom:14px">
      <h2 id="detail-title">成员详情</h2>
      <div class="detail" id="detail"><span class="muted">选择一个节点…</span></div>
    </div>
    <div class="panel" style="margin-bottom:14px">
      <h2>状态变化全网传播时延</h2>
      <div class="scroll">
        <table id="prop-table">
          <thead><tr><th>成员</th><th>状态</th><th>首次(秒)</th><th>传遍耗时</th></tr></thead>
          <tbody></tbody>
        </table>
      </div>
    </div>
    <div class="panel" style="margin-bottom:14px">
      <h2>观察者节点指标</h2>
      <div class="scroll">
        <table id="node-table">
          <thead><tr><th>节点</th><th>状态</th><th>发/s</th><th>收/s</th><th>澄清</th></tr></thead>
          <tbody></tbody>
        </table>
      </div>
    </div>
    <div class="panel">
      <h2>状态变化日志</h2>
      <div class="scroll">
        <table id="change-table">
          <thead><tr><th>时间</th><th>成员</th><th>变化</th><th>观察者</th></tr></thead>
          <tbody></tbody>
        </table>
      </div>
    </div>
  </aside>
</main>

<script>
const $ = id => document.getElementById(id);
let state = null, traffic = [], changes = [], selected = null, paused = false;
let prevCounters = {}, prevClockMs = 0;

async function getJSON(u){ const r = await fetch(u); return r.json(); }

function stateClass(s){ return ({alive:'alive',suspect:'suspect',dead:'dead',unknown:'unknown'})[s] || 'unknown'; }

async function poll(){
  if(paused) return;
  const [st, tr, ch, prop] = await Promise.all([
    getJSON('/api/state'), getJSON('/api/traffic'),
    getJSON('/api/changes'), getJSON('/api/propagation')
  ]);
  state = st; traffic = tr; changes = ch;
  renderObserverSelect();
  renderHeader();
  renderGrid();
  renderNodeTable();
  renderChanges();
  renderPropagation(prop);
  drawChart();
  if(selected) renderDetail(selected);
}

function renderPropagation(prop){
  const tb = $('prop-table').querySelector('tbody');
  tb.innerHTML = prop.slice(0, 25).map(p =>
    '<tr><td>'+p.member+'</td><td><span class="pill '+stateClass(p.state)+'">'+p.state+
    '</span></td><td>'+(p.firstMs/1000).toFixed(1)+'s</td><td><b>'+
    (p.spreadMs/1000).toFixed(2)+'s</b></td></tr>').join('');
}

function renderObserverSelect(){
  const sel = $('observer');
  const ids = Object.keys(state.Nodes).sort();
  if(sel.options.length !== ids.length){
    sel.innerHTML = ids.map(id => '<option>'+id+'</option>').join('');
  }
}

function renderHeader(){
  $('clock').textContent = (state.ElapsedMs/1000).toFixed(1) + 's';
  let alive=0, suspect=0, dead=0, flap=0;
  const observer = $('observer').value;
  const view = state.Nodes[observer];
  if(view){
    for(const m of view.Members){
      if(m.state==='alive') alive++;
      else if(m.state==='suspect') suspect++;
      else if(m.state==='dead') dead++;
      if(m.flapping) flap++;
    }
  }
  $('cnt-alive').textContent = alive;
  $('cnt-suspect').textContent = suspect;
  $('cnt-dead').textContent = dead;
  $('cnt-flap').textContent = flap;
  // false judgements: process alive but observer (same partition) marks dead
  let fp = 0;
  for(const [ob, nv] of Object.entries(state.Nodes)){
    for(const m of nv.Members){
      if(m.state==='dead' && state.Alive[m.id]) fp++;
    }
  }
  $('cnt-fp').textContent = fp;
  const last = traffic[traffic.length-1];
  $('cnt-msg').textContent = last ? (last.sent + last.recv) : '–';
}

function renderGrid(){
  const observer = $('observer').value;
  const view = state.Nodes[observer];
  const grid = $('grid');
  grid.innerHTML = '';
  if(!view) return;
  const byId = {};
  for(const m of view.Members) byId[m.id] = m;
  Object.keys(state.Nodes).sort().forEach(id => {
    const m = byId[id];
    const running = state.Alive[id];
    const cls = m ? stateClass(m.state) : 'unknown';
    const cell = document.createElement('div');
    cell.className = 'cell ' + (running ? cls : 'offline');
    cell.title = id + (m ? ' · '+m.state : ' · 未知') + (m&&m.flapping?' · 抖动':'');
    cell.textContent = id.replace(/^n0*/,'') || id;
    if(m && m.flapping){ const d=document.createElement('span'); d.className='flap-dot'; cell.appendChild(d); }
    cell.onclick = () => { selected = id; renderDetail(id); };
    grid.appendChild(cell);
  });
}

function renderDetail(id){
  const observer = $('observer').value;
  const view = state.Nodes[observer];
  const m = view && view.Members.find(x => x.id === id);
  $('detail-title').textContent = '成员详情 · ' + id;
  if(!m){ $('detail').innerHTML = '<span class="muted">观察者视图中无此成员</span>'; return; }
  const rows = [
    ['进程状态', state.Alive[id] ? '运行中' : '已停止'],
    ['观察者判定', '<span class="pill '+stateClass(m.state)+'">'+m.state+'</span>'],
    ['Incarnation', m.incarnation],
    ['抖动标记', m.flapping ? '<span class="pill flap">flapping</span>' : '否'],
    ['连续探测失败', m.probeFailures],
    ['怀疑截止', m.suspectUntil ? new Date(m.suspectUntil).toLocaleTimeString() : '–'],
  ];
  $('detail').innerHTML = rows.map(function(r){
    return '<div class="row"><span>'+r[0]+'</span><b>'+r[1]+'</b></div>';
  }).join('');
}

function renderNodeTable(){
  const tb = $('node-table').querySelector('tbody');
  const nowMs = state.ElapsedMs;
  const dt = Math.max((nowMs - prevClockMs)/1000, 0.001);
  const ids = Object.keys(state.Nodes).sort();
  tb.innerHTML = ids.map(id => {
    const v = state.Nodes[id];
    const prev = prevCounters[id] || {sent:0, recv:0};
    const sps = ((v.counters.sent - prev.sent)/dt).toFixed(1);
    const rps = ((v.counters.recv - prev.recv)/dt).toFixed(1);
    const running = state.Alive[id];
    const runPill = running ? '<span class="pill alive">on</span>'
                            : '<span class="pill dead">off</span>';
    return '<tr><td>'+id+'</td><td>'+runPill+'</td><td>'+sps+
           '</td><td>'+rps+'</td><td>'+v.counters.refutations+'</td></tr>';
  }).join('');
  prevCounters = {};
  for(const id of ids) prevCounters[id] = {...state.Nodes[id].counters};
  prevClockMs = nowMs;
}

function renderChanges(){
  const tb = $('change-table').querySelector('tbody');
  tb.innerHTML = changes.slice(-40).reverse().map(c =>
    '<tr><td>'+(c.atMs/1000).toFixed(1)+'s</td><td>'+c.member+
    '</td><td>'+c.old+'→'+c.new+'</td><td class="muted">'+c.observer+'</td></tr>').join('');
}

function drawChart(){
  const cv = $('chart'), ctx = cv.getContext('2d');
  ctx.clearRect(0,0,cv.width,cv.height);
  if(!traffic.length) return;
  const data = traffic.slice(-60);
  const max = Math.max(5, ...data.map(d => d.sent + d.recv));
  const w = cv.width, h = cv.height, pad = 6;
  ctx.strokeStyle = '#262d3a'; ctx.beginPath();
  ctx.moveTo(0,h-pad); ctx.lineTo(w,h-pad); ctx.stroke();
  const line = (key, color) => {
    ctx.strokeStyle = color; ctx.lineWidth = 2; ctx.beginPath();
    data.forEach((d,i) => {
      const x = pad + i*(w-2*pad)/Math.max(data.length-1,1);
      const y = h-pad - d[key]*(h-2*pad)/max;
      i ? ctx.lineTo(x,y) : ctx.moveTo(x,y);
    });
    ctx.stroke();
  };
  line('sent','#4aa3ff'); line('recv','#3fb96b');
  ctx.fillStyle='#8a94a6'; ctx.font='11px sans-serif';
  ctx.fillText('蓝=发送  绿=接收  峰值 '+max+' 条/秒', pad, 14);
}

$('refresh').onclick = () => {
  paused = !paused;
  $('refresh').textContent = paused ? '继续刷新' : '暂停刷新';
};
$('observer').onchange = () => { if(selected) renderDetail(selected); renderGrid(); renderHeader(); };
poll();
setInterval(poll, 500);
</script>
</body>
</html>`
