'use strict';

const $ = id => document.getElementById(id);
const labels = {origin:'源节点', east:'东部节点', central:'中部节点', west:'西部节点'};
const methodNames = {http:'HTTP', scp:'SCP', 'origin-only':'仅源节点', fixed:'固定调度', adaptive:'自适应'};
const nf = new Intl.NumberFormat('zh-CN');
const timeFormat = new Intl.DateTimeFormat('zh-CN', {hour:'2-digit',minute:'2-digit',second:'2-digit',hourCycle:'h23'});
const state = {view:null, chosen:'', rows:null, previous:new Map(), activity:new Map(), task:'', busy:false};
const motion = !matchMedia('(prefers-reduced-motion: reduce)').matches;
const html = value => String(value).replace(/[&<>"']/g, ch => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'})[ch]);
const access = new URLSearchParams(location.hash.slice(1)).get('access');
let accessKey = access;
try {
  if (access) sessionStorage.setItem('yatcomnet-access', access);
  else accessKey = sessionStorage.getItem('yatcomnet-access');
} catch {
  // Keep the key in memory when session storage is unavailable.
}
if (access) history.replaceState(null,'',location.pathname + location.search);

function bytes(count) {
  if (count >= 2**30) return (count / 2**30).toFixed(1) + ' GiB';
  if (count >= 2**20) return (count / 2**20).toFixed(count % 2**20 ? 1 : 0) + ' MiB';
  if (count >= 1024) return Math.round(count / 1024) + ' KiB';
  return count + ' B';
}
function fact(label, value, note) {
  return `<div class="fact"><span>${label}</span><strong>${value}</strong><small>${note}</small></div>`;
}
function notice(text) {
  $('notice').textContent = text;
  $('notice').hidden = !text;
}
function health(ok, text) {
  $('health-dot').className = ok ? 'ok' : 'error';
  $('health').textContent = text;
}
function updateActivity(v) {
  if (v.task?.id !== state.task) {
    state.task = v.task?.id;
    state.previous.clear();
    state.activity.clear();
  }
  const now = performance.now();
  const next = new Map();
  for (const peer of v.peers) {
    for (const [source, value] of Object.entries(peer.sources || {})) {
      const key = `${source}>${peer.name}`;
      next.set(key, value);
      if (value > (state.previous.get(key) || 0)) state.activity.set(key, now + 2100);
    }
  }
  state.previous = next;
  for (const [key, until] of state.activity) if (until <= now) state.activity.delete(key);
}
function render(v) {
  updateActivity(v);
  state.view = v;
  const {demo, task, peers} = v;
  const online = new Map(peers.map(peer => [peer.name, peer]));
  const nodes = demo?.nodes || peers.map(peer => peer.name);
  const current = demo?.phase;
  const complete = current === 'complete';
  const active = current === 'running' || current === 'preparing';
  const verified = demo?.verified || [];
  const sourceBytes = peers.find(peer => peer.name === 'origin')?.uploaded_bytes || 0;
  const totalDownloaded = peers.reduce((sum, peer) => sum + peer.downloaded_bytes, 0);
  const assisted = peers.reduce((sum, peer) => sum + Object.entries(peer.sources || {}).reduce(
    (subtotal,[source, amount]) => subtotal + (source === 'origin' ? 0 : amount), 0), 0);
  $('environment').textContent = demo ? '本机四节点 · 实时演示' : '私有 Tracker · 实时监控';
  $('hero-detail').textContent = demo ? '从真实的分块传输观察接收端如何参与分发。' : '查看任务、在线节点和实际分块传输。';
  $('hero-action').hidden = !demo;
  $('start').disabled = active;
  $('start').firstChild.textContent = complete || current === 'error' ? '重新演示 ' : active ? '演示进行中 ' : '启动演示 ';
  $('action-note').textContent = complete ? '已校验 3 个接收文件' : '在当前机器启动 1 个源与 3 个接收端';
  $('topology-state').textContent = complete ? '全部校验通过' : active ? '传输进行中' : task ? '监控中' : '等待任务';
  $('facts').innerHTML =
    fact('在线节点', nf.format(peers.length), demo ? '1 个源 · 3 个接收端' : 'Tracker 近期收到心跳') +
    fact('已接收', bytes(totalDownloaded), '各节点已校验的接收量') +
    (demo ? fact('源节点上传', bytes(sourceBytes), '应用层发送字节') : fact('节点上传', bytes(peers.reduce((sum,p)=>sum+p.uploaded_bytes,0)), '在线节点发送量合计')) +
    (demo ? fact('接收端互传', bytes(assisted), '按接收端上报的来源汇总') : fact('任务清单', nf.format(v.tasks.length), 'Tracker 已登记任务'));
  const pick = $('task-pick');
  pick.hidden = !!demo || v.tasks.length < 2;
  const select = $('task-select');
  const options = v.tasks.map(item => `<option value="${html(item.id)}">${html(item.name)} · ${html(item.id.slice(0,6))}</option>`).join('');
  if (select.dataset.options !== options) {
    select.innerHTML = options;
    select.dataset.options = options;
  }
  if (task) {
    select.value = task.id;
    if (state.chosen) state.chosen = task.id;
  }
  $('task-name').hidden = !pick.hidden;
  $('task-name').querySelector('strong').textContent = task?.name || (demo ? 'research-dataset.bin' : '等待任务');
  $('task-meta').innerHTML = task ? `<span>${bytes(task.size)}</span><span>${nf.format(task.pieces)} 个校验块</span><span>${html(task.id.slice(0,12))}</span>`
    : demo ? `<span>${bytes(demo.size)}</span><span>准备就绪</span>` : '';
  $('nodes-caption').textContent = demo ? '蓝色为已校验块，绿色标记源节点' : '以 Tracker 上报的已校验块为准';
  $('peer-list').innerHTML = nodes.map(name => {
    const p = online.get(name);
    const percentage = !p ? 0 : task?.size ? Math.min(100,Math.round(p.verified_bytes/task.size*100)) : 100;
    const blocks = p?.coverage?.length ? p.coverage : Array(24).fill(0);
    const role = demo ? labels[name] : '';
    const status = verified.includes(name) ? '整文件校验通过' : !p ? '等待接入' : name === 'origin' && demo ? '源节点在线' : '↑ ' + bytes(p.uploaded_bytes);
    return `<div class="peer ${demo && name === 'origin' ? 'origin' : ''}"><div class="peer-title"><span>${html(name)}<label>${html(role)}</label></span><span>${p ? percentage + '%' : '—'}</span></div>
      <div class="blocks" aria-label="分块覆盖率 ${percentage}%">${blocks.map(n=>`<i class="${n === 100 ? 'full' : n > 0 ? 'half' : ''}"></i>`).join('')}</div>
      <div class="peer-info"><span>${p ? bytes(p.verified_bytes) + ' 已验证' : '—'}</span><span>${status}</span></div></div>`;
  }).join('') || '<p class="empty">当前没有在线节点</p>';
  $('event-caption').textContent = demo ? '发布、接收与整文件校验' : '当前任务的接收来源汇总';
  const events = demo?.events;
  const edges = [...state.previous].sort((a,b) => b[1]-a[1]).slice(0,6);
  $('events').innerHTML = demo ? (events?.slice(-5).reverse().map(e => `<div class="event"><time>${timeFormat.format(new Date(e.time))}</time><span>${html(e.message)}</span></div>`).join('') || '<p class="empty">启动演示后记录真实节点事件</p>')
    : edges.map(([link,n]) => `<div class="event"><span>${html(link.replace('>',' → '))}</span><strong>${bytes(n)}</strong></div>`).join('') || '<p class="empty">暂无来源记录</p>';
  $('checksum').textContent = task?.sha256 || '发布后显示校验摘要';
  $('copy-hash').hidden = !task?.sha256;
  notice(current === 'error' ? demo.error : '');
  health(true, demo ? '演示服务在线' : 'Tracker 已连接');
}
async function refresh() {
  if (state.busy) return;
  state.busy = true;
  try {
    const query = state.chosen ? '?task=' + encodeURIComponent(state.chosen) : '';
    const headers = accessKey ? {Authorization:'Bearer ' + accessKey} : {};
    const res = await fetch('/api/view' + query,{headers});
    const view = await res.json();
    if (!res.ok) throw Error(view.error || 'Tracker 请求失败');
    render(view);
  } catch (error) {
    health(false,'连接异常');
    notice(error.message);
  } finally {
    state.busy = false;
  }
}
$('start').addEventListener('click', async () => {
  $('start').disabled = true;
  try {
    const response = await fetch('/api/demo/start', {method:'POST', headers:{'X-YatComNet-Demo':'1'}});
    if (!response.ok && response.status !== 409) throw Error('演示启动失败');
    await refresh();
  } catch (error) {
    notice(error.message);
    $('start').disabled = false;
  }
});
$('task-select').addEventListener('change', event => {state.chosen = event.target.value; refresh()});
$('copy-hash').addEventListener('click', async () => {
  try {
    await navigator.clipboard.writeText(state.view.task.sha256);
    $('copy-hash').textContent = '已复制';
    setTimeout(() => {$('copy-hash').textContent = '复制'},1100);
  } catch {
    notice('无法访问剪贴板，可以直接选中摘要复制。');
  }
});

const canvas = $('map');
const ctx = canvas.getContext('2d');
let dimensions = {w:0,h:0};
new ResizeObserver(() => {
  const {width, height} = canvas.getBoundingClientRect();
  if (!width || !height) return;
  const ratio = Math.min(devicePixelRatio || 1,2);
  canvas.width = Math.round(width*ratio);
  canvas.height = Math.round(height*ratio);
  ctx.setTransform(ratio,0,0,ratio,0,0);
  dimensions = {w:width, h:height};
}).observe(canvas);
function stroke(a,b,color,width=1,dashed=false) {
  ctx.beginPath(); ctx.moveTo(a.x,a.y); ctx.lineTo(b.x,b.y);
  ctx.setLineDash(dashed ? [4,7] : []); ctx.strokeStyle=color; ctx.lineWidth=width; ctx.stroke(); ctx.setLineDash([]);
}
function circle(point,radius,fill,line=null) {
  ctx.beginPath(); ctx.arc(point.x,point.y,radius,0,Math.PI*2);
  if (fill) {ctx.fillStyle=fill;ctx.fill()}
  if (line) {ctx.strokeStyle=line;ctx.lineWidth=1;ctx.stroke()}
}
function mapFrame(now) {
  requestAnimationFrame(mapFrame);
  const {w,h} = dimensions;
  if (!w || $('live').hidden) return;
  ctx.clearRect(0,0,w,h);
  const glow = ctx.createRadialGradient(w*.52,h*.44,12,w*.52,h*.44,w*.62);
  glow.addColorStop(0,'#183e5c'); glow.addColorStop(1,'#0b2137');
  ctx.fillStyle=glow;ctx.fillRect(0,0,w,h);
  ctx.fillStyle='#7ea8ca24';
  for (let x=14;x<w;x+=18) for (let y=14;y<h;y+=18) ctx.fillRect(x,y,1.1,1.1);
  const v = state.view;
  const names = v?.demo?.nodes || v?.peers.map(p=>p.name) || [];
  const online = new Map(v?.peers.map(p=>[p.name,p]) || []);
  const tracker = {x:w*.5, y:h*.25};
  const points = new Map();
  const shown = names.slice(0,16);
  shown.forEach((name,i)=>{
    const angle = Math.PI * ((i+1)/(shown.length+1));
    const x = w*.5-Math.cos(angle)*w*.48;
    const y = h*.47+Math.sin(angle)*h*.28;
    points.set(name,{x,y});
    stroke(tracker,{x,y},online.has(name) ? '#6a9bb888' : '#4c6f8d69',1,true);
  });
  for (const [key, value] of state.previous) {
    const [source,target] = key.split('>');
    const a=points.get(source),b=points.get(target);
    if (!a || !b) continue;
    const hot = (state.activity.get(key)||0) > now;
    const color = source === 'origin' ? '#5faafa' : '#57dbca';
    stroke(a,b,hot ? color : color+'81',hot?2:1.3);
    if (hot && motion) {
      const t = (now/1600 + Math.min(value%8192,4096)/8192)%1;
      circle({x:a.x+(b.x-a.x)*t,y:a.y+(b.y-a.y)*t},3,color);
    }
  }
  ctx.lineWidth = 1.2;
  ctx.fillStyle='#193d59'; ctx.strokeStyle='#74b4d594';
  ctx.beginPath();ctx.roundRect(tracker.x-45,tracker.y-16,90,32,8);ctx.fill();ctx.stroke();
  ctx.font='600 12px Inter, "Noto Sans CJK SC", sans-serif';ctx.textAlign='center';ctx.textBaseline='middle';
  ctx.fillStyle='#d6ebfa';ctx.fillText('Tracker',tracker.x,tracker.y);
  for(const [name,p] of points){
    const peer=online.get(name);
    const isOrigin = name==='origin' && v.demo;
    const color = !peer ? '#587991' : isOrigin ? '#71e2ce' : '#71b6ff';
    const r = shown.length>8 ? 9 : isOrigin ? 19 : 16;
    circle(p,r+6,color+'20',color+'50');
    circle(p,r,'#112e47',color);
    ctx.fillStyle=color;ctx.fillRect(p.x-3,p.y-3,6,6);
    if(shown.length<=8) {
      ctx.fillStyle=peer ? '#e1f0ff' : '#9ab4c7';
      ctx.font='600 11px Inter, "Noto Sans CJK SC", sans-serif';
      ctx.fillText(name.length>13 ? name.slice(0,11)+'…' : name,p.x,p.y+r+13);
    }
  }
  if(names.length>shown.length) {
    ctx.fillStyle='#a6c3d8';ctx.font='11px "Noto Sans CJK SC", sans-serif';ctx.textAlign='right';
    ctx.fillText('+'+(names.length-shown.length)+' 个节点',w-14,16);
  }
}
requestAnimationFrame(mapFrame);

function drawCharts() {
  if (!state.rows.length) {
    $('charts').textContent = '启动控制台时使用 -benchmark 指定实验生成的 summary.csv。';
    return;
  }
  const nodes=Number($('filter-nodes').value),rtt=Number($('filter-rtt').value);
  const group = Object.keys(methodNames).map(mode => state.rows.find(r => r.nodes===nodes && r.rtt_ms===rtt && r.mode===mode)).filter(Boolean);
  const maxTime = Math.max(...group.map(r=>r.seconds),1);
  const chart = (title, name, format, limit) => `<section class="chart"><h3>${title}</h3>${group.map(row=>`<div class="bar-row"><span>${methodNames[row.mode]}</span><div class="track"><span class="fill ${row.mode}" style="width:${Math.min(100, 100*row[name]/limit).toFixed(2)}%"></span></div><strong>${format(row[name])}</strong></div>`).join('')}</section>`;
  $('charts').innerHTML = group.length ? chart('整轮完成时间', 'seconds', n=>n.toFixed(2)+' s', maxTime)
    + chart('源端有效载荷占比', 'source_fraction', n=>(n*100).toFixed(1)+'%', 1)
    : '<p class="empty">该条件无记录</p>';
}
function setBenchmarkFilter(id, field, suffix) {
  const select = $(id);
  const values = [...new Set(state.rows.map(row => row[field]))].sort((a, b) => a - b);
  select.replaceChildren(...values.map(value => new Option(value + suffix, value)));
  select.disabled = values.length === 0;
}
async function loadCharts() {
  if (state.rows) {drawCharts();return}
  $('charts').textContent='正在载入实测记录…';
  try {
    const response=await fetch('/api/benchmark');
    if(!response.ok) throw Error('实测记录读取失败');
    state.rows=await response.json();
    setBenchmarkFilter('filter-nodes', 'nodes', '');
    setBenchmarkFilter('filter-rtt', 'rtt_ms', ' ms');
    drawCharts();
  } catch (error) {
    $('charts').textContent=error.message;
  }
}
for (const id of ['filter-nodes','filter-rtt']) $(id).addEventListener('change',loadCharts);
document.querySelectorAll('nav button').forEach(button=>button.addEventListener('click',()=>{
  const page=button.dataset.page;
  for (const id of ['live','bench']) $(id).hidden=id!==page;
  document.querySelectorAll('nav button').forEach(item=>item.removeAttribute('aria-current'));
  button.setAttribute('aria-current','page');
  if (page==='bench') loadCharts();
}));
refresh();
setInterval(refresh,620);
