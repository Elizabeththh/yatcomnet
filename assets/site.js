'use strict';

const experiments = [...YATCOMNET_EXPERIMENTS, ...YATCOMNET_LARGE_EXPERIMENTS];
const byId = (id) => document.getElementById(id);
const modeLabels = {
  http: 'HTTP', 'http-range': 'HTTP Range', scp: 'SCP', 'origin-only': '仅源端',
  fixed: '固定分块', 'fixed-4': '固定 4 块', 'fixed-16': '固定 16 块',
  adaptive: '自适应', libtorrent: '私有 BitTorrent', kubo: '私有 Kubo',
  'ycn+kubo': 'YatComNet + Kubo',
};
const labels = {
  nodes: '接收端数', receiver_count: '接收端数', mode: '方案', repeats: '轮数',
  repeat_count: '轮数', runs: '轮数', verified_runs: '通过校验轮数', trial: '轮次',
  rtt_ms: '往返延迟 (ms)', scenario: '条件', loss_pct: '丢包率 (%)',
  rate_mbit: '出口 (Mbit/s)', slow_mbit: '慢端出口 (Mbit/s)',
  source_rate_mbit: '源端出口 (Mbit/s)', size_mib: '文件大小 (MiB)', size_bytes: '文件大小 (B)',
  makespan_median_s: '整轮耗时中位数 (s)', makespan_seconds_median: '整轮耗时中位数 (s)',
  makespan_seconds: '整轮耗时 (s)', makespan_min_s: '整轮耗时最小值 (s)',
  makespan_max_s: '整轮耗时最大值 (s)', makespan_seconds_min: '整轮耗时最小值 (s)',
  makespan_seconds_max: '整轮耗时最大值 (s)', first_seconds_median: '首端完成中位数 (s)',
  first_seconds_min: '首端完成最小值 (s)', first_seconds_max: '首端完成最大值 (s)',
  agg_throughput_median_mbit_s: '聚合吞吐中位数 (Mbit/s)',
  agg_mbit_s_median: '聚合吞吐中位数 (Mbit/s)', aggregate_payload_mbit_s: '聚合吞吐 (Mbit/s)',
  source_payload_pct_median: '源端占比中位数 (%)', source_pct_median: '源端占比中位数 (%)',
  source_payload_fraction: '源端占比 (0–1)', source_payload_fraction_median: '源端占比中位数 (0–1)',
  median_source_payload_fraction: '源端占比中位数 (0–1)',
  source_payload_median_mib: '源端有效载荷中位数 (MiB)', source_payload_bytes: '源端有效载荷 (B)',
  median_source_payload_bytes: '源端有效载荷中位数 (B)', source_mib: '源端有效载荷 (MiB)',
  peer_payload_median_mib: '接收端供块中位数 (MiB)', peer_mib: '接收端供块 (MiB)',
  median_peer_payload_bytes: '接收端供块中位数 (B)', source_tx_mib_median: '源端网卡发送量中位数 (MiB)',
  source_interface_tx_median_mib: '源端网卡发送量中位数 (MiB)',
  receiver_peer_payload_median_mib: '接收端供块中位数 (MiB)',
  median_slowest_receiver_seconds: '最慢接收端耗时中位数 (s)',
  profile: '快/慢端带宽档 (Mbit/s)', sweep: '扫描参数', param: '参数值',
  http_median_s: 'HTTP 中位数 (s)', adaptive_median_s: '自适应中位数 (s)', speedup: '相对 HTTP 加速比',
  adaptive_agg_mbit_s: '自适应聚合吞吐 (Mbit/s)', adaptive_source_pct: '自适应源端占比 (%)',
  experiment: '实验', pct: '变更或冗余比例 (%)', http_s: 'HTTP (s)', adaptive_s: '自适应 (s)',
  traffic_saved_pct: '节省流量 (%)', http_metric: 'HTTP 结果', adaptive_metric: '自适应结果',
  retained_mib_median: '重启前保留量中位数 (MiB)', resumed_payload_mib_median: '重启后下载量中位数 (MiB)',
  coverage_fraction_median: '下线前覆盖率中位数 (0–1)', verified_fraction_median: '交付比例中位数 (0–1)',
  verified_receivers: '通过校验接收端数', full_peers_at_cut: '下线前已持齐节点数',
  check: '检查项', category: '类别', expected: '预期行为', passed: '通过',
  completed_receivers: '完成名次', completion_median_s: '该名次完成中位数 (s)',
  batch_pieces: '每批块数', batch_events: '完成批次数',
  size_gib: '单文件大小 (GiB)', dataset_seed: '数据种子', sha256: 'SHA-256',
  source_ready_median_s: '源端准备中位数 (s)', prepared_median_s: '含源端准备中位数 (s)',
  source_ready_seconds: '源端准备 (s)', prepared_seconds: '含源端准备 (s)',
  controller_elapsed_seconds: '控制端观测交付时间 (s)', peer_payload_bytes: '接收端互传 (B)',
  peer_payload_median_gib: '接收端互传中位数 (GiB)', verified_payload_gib: '累计验证交付 (GiB)',
  source_tx_bytes: '源端网卡发送 (B)',
};

const element = (tag, text, className) => {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  return node;
};

function datasetRecords(id) {
  const { columns, rows } = experiments.find((dataset) => dataset.id === id);
  return rows.map((row) => Object.fromEntries(columns.map((key, i) => [key, row[i]])));
}

function comparisonBars(samples, maxValue, format) {
  return samples.map(({ mode, value }) => {
    const bar = element('span', undefined, 'bar');
    bar.style.width = (100 * value / maxValue) + '%';
    bar.dataset.mode = mode;
    const track = element('span', undefined, 'bar-track');
    track.setAttribute('aria-hidden', 'true');
    track.append(bar);
    const line = element('div', undefined, 'bar-row');
    line.append(element('span', modeLabels[mode]), track, element('strong', format(value)));
    return line;
  });
}

const scaleRows = datasetRecords('scale');
const nodes = byId('nodes');
const counts = [...new Set(scaleRows.map((row) => row.nodes))];
nodes.replaceChildren(...counts.map((count) => new Option(count + ' 端', count)));
nodes.value = counts.at(-1);

const metricConfig = {
  time: { field: 'makespan_median_s', unit: 's', display: '秒', caption: '最后一个接收端完成的时间中位数' },
  source: { field: 'source_payload_pct_median', unit: '%', display: '%', caption: '源端有效载荷占所有接收端所需有效载荷的比例' },
};
let metric = 'time';
function renderComparison() {
  const setting = metricConfig[metric];
  const samples = scaleRows.filter((row) => row.nodes === nodes.value)
    .map((row) => ({ mode: row.mode, value: Number(row[setting.field]) }));
  const maxValue = metric === 'source' ? 100 : Math.max(...samples.map(({ value }) => value));
  byId('chart-unit').textContent = setting.display;
  byId('chart-caption').textContent = setting.caption;
  byId('comparison').replaceChildren(...comparisonBars(samples, maxValue, (value) => value.toFixed(2) + ' ' + setting.unit));
}
nodes.addEventListener('change', renderComparison);
for (const key of Object.keys(metricConfig)) {
  byId(key).addEventListener('click', () => {
    metric = key;
    for (const choice of Object.keys(metricConfig)) byId(choice).setAttribute('aria-pressed', String(choice === key));
    renderComparison();
  });
}
renderComparison();

const largeRows = datasetRecords('large-lan-summary');
const largeSize = byId('large-size');
const largeButtons = [...document.querySelectorAll('[data-large-metric]')];
const largeMetrics = {
  time: { field: 'makespan_median_s', unit: '分钟', caption: '最慢接收端交付与独立校验时间的中位数' },
  prepared: { field: 'prepared_median_s', unit: '分钟', caption: '逐轮将源端准备和交付时间相加，再取中位数' },
  source: { field: 'source_payload_pct_median', unit: '%', caption: '源端有效载荷占所有已验证交付有效载荷的比例' },
};
let largeMetric = 'time';
function renderLargeComparison() {
  const setting = largeMetrics[largeMetric];
  const percent = largeMetric === 'source';
  const samples = largeRows.filter((row) => row.size_gib === largeSize.value)
    .map((row) => ({ mode: row.mode, value: Number(row[setting.field]) / (percent ? 1 : 60) }));
  const axisMax = percent ? 100 : Math.max(...samples.map(({ value }) => value));
  byId('large-unit').textContent = setting.unit;
  byId('large-caption').textContent = setting.caption;
  const format = (value) => value.toFixed(percent ? 2 : 1) + (percent ? '%' : ' min');
  byId('large-comparison').replaceChildren(...comparisonBars(samples, axisMax, format));
}
largeSize.addEventListener('change', renderLargeComparison);
for (const button of largeButtons) {
  button.addEventListener('click', () => {
    largeMetric = button.dataset.largeMetric;
    for (const choice of largeButtons) choice.setAttribute('aria-pressed', String(choice === button));
    renderLargeComparison();
  });
}
renderLargeComparison();

const verifiedFiles = largeRows.reduce((total, row) => total + Number(row.verified_receivers), 0);
const deliveredGib = largeRows.reduce((total, row) => total + Number(row.verified_payload_gib), 0);
const adaptive16 = largeRows.find((row) => row.size_gib === '16' && row.mode === 'adaptive');
const http16 = largeRows.find((row) => row.size_gib === '16' && row.mode === 'http');
const adaptive64 = largeRows.find((row) => row.size_gib === '64' && row.mode === 'adaptive');
const http64 = largeRows.find((row) => row.size_gib === '64' && row.mode === 'http');
const origin64 = largeRows.find((row) => row.size_gib === '64' && row.mode === 'origin-only');
const toMinutes = (seconds) => (Number(seconds) / 60).toFixed(1) + ' 分钟';
byId('large-coverage').textContent = `${verifiedFiles} 份接收文件均通过 SHA-256 校验，多方案、多轮累计交付 ${deliveredGib.toLocaleString('zh-CN')} GiB（${(deliveredGib / 1024).toFixed(3)} TiB）。最大单文件为 64 GiB。`;
byId('large-peer-analysis').textContent = `自适应在 16 GiB 和 64 GiB 下的源端占比中位数分别为 ${Number(adaptive16.source_payload_pct_median).toFixed(2)}% 和 ${Number(adaptive64.source_payload_pct_median).toFixed(2)}%。16 GiB 交付中位数为自适应 ${toMinutes(adaptive16.makespan_median_s)}、HTTP ${toMinutes(http16.makespan_median_s)}。64 GiB 则为自适应 ${toMinutes(adaptive64.makespan_median_s)}、HTTP ${toMinutes(http64.makespan_median_s)}、仅源端 ${toMinutes(origin64.makespan_median_s)}。64 GiB 的接收端互传量中位数为 ${Number(adaptive64.peer_payload_median_gib).toFixed(2)} GiB。`;
byId('large-prepare-analysis').textContent = `64 GiB 自适应的源端准备中位数为 ${toMinutes(adaptive64.source_ready_median_s)}。计入源端准备后，自适应和 HTTP 分别用时 ${toMinutes(adaptive64.prepared_median_s)}和 ${toMinutes(http64.prepared_median_s)}。`;

const netemRows = datasetRecords('large-netem');
const netemHttp = netemRows.find((row) => row.mode === 'http');
const netemAdaptive = netemRows.find((row) => row.mode === 'adaptive');
byId('large-netem').textContent = `另有一组 1 GiB 单机 NetEm 对照。10 个接收端、50 ms RTT、100 Mbit/s 源端出口及 0.02% 单向丢包下，HTTP 和自适应各执行一次，到最慢接收端产出文件分别用时 ${Number(netemHttp.makespan_seconds).toFixed(1)} 秒和 ${Number(netemAdaptive.makespan_seconds).toFixed(1)} 秒。20 份文件随后通过独立 SHA-256 校验。`;

const groupNames = [...new Set(experiments.map((dataset) => dataset.group))];
const categories = byId('categories');
const datasets = byId('datasets');
const pageLength = 8;
let current = experiments[0];
let page = 0;
let downloadUrl;

function renderTable() {
  const start = page * pageLength;
  const headings = element('tr');
  for (const key of current.columns) {
    const heading = element('th', labels[key] || key);
    heading.scope = 'col';
    headings.append(heading);
  }
  byId('table-head').replaceChildren(headings);
  const rows = current.rows.slice(start, start + pageLength);
  byId('table-body').replaceChildren(...rows.map((row) => {
    const tr = element('tr');
    row.forEach((value, i) => {
      const key = current.columns[i];
      const display = key === 'mode' ? (modeLabels[value] || value) :
        key === 'passed' ? (value === 'True' ? '通过' : '未通过') : value;
      tr.append(element('td', display || '—'));
    });
    return tr;
  }));
  byId('table-count').textContent = (start + 1) + '–' + (start + rows.length) + ' / ' + current.rows.length + ' 条';
  byId('previous').disabled = page === 0;
  byId('next').disabled = start + rows.length >= current.rows.length;
}
function showDataset(dataset) {
  current = dataset;
  page = 0;
  byId('dataset-note').textContent = dataset.note;
  byId('table-caption').textContent = dataset.title;
  const csv = [dataset.columns, ...dataset.rows]
    .map((row) => row.map((cell) => '"' + cell.replaceAll('"', '""') + '"').join(',')).join('\r\n');
  if (downloadUrl) URL.revokeObjectURL(downloadUrl);
  downloadUrl = URL.createObjectURL(new Blob(['\uFEFF', csv, '\r\n'], { type: 'text/csv;charset=utf-8' }));
  byId('download').href = downloadUrl;
  byId('download').download = 'yatcomnet-' + dataset.id + '.csv';
  renderTable();
}
function selectGroup(group) {
  const members = experiments.filter((dataset) => dataset.group === group);
  for (const button of categories.children) button.setAttribute('aria-pressed', String(button.textContent === group));
  datasets.replaceChildren(...members.map((dataset) => new Option(dataset.title, dataset.id)));
  showDataset(members[0]);
}
for (const group of groupNames) {
  const button = element('button', group);
  button.type = 'button';
  button.addEventListener('click', () => selectGroup(group));
  categories.append(button);
}
datasets.addEventListener('change', () => showDataset(experiments.find(({ id }) => id === datasets.value)));
byId('previous').addEventListener('click', () => { page -= 1; renderTable(); });
byId('next').addEventListener('click', () => { page += 1; renderTable(); });
selectGroup(groupNames[0]);

byId('copy').addEventListener('click', async () => {
  try {
    await navigator.clipboard.writeText(byId('commands').textContent);
    byId('copy').textContent = '已复制';
  } catch {
    const range = document.createRange();
    range.selectNodeContents(byId('commands'));
    window.getSelection().removeAllRanges();
    window.getSelection().addRange(range);
    byId('copy').textContent = '已选中命令';
  }
});

function drawTopology(canvas) {
  const ctx = canvas.getContext('2d');
  if (!ctx) return;
  const points = {
    source: [149, 262], tracker: [372, 85],
    a: [536, 158], b: [570, 327], c: [413, 431], d: [390, 266],
  };
  const links = [
    ['source','a','hot'], ['source','d','hot'], ['source','c','hot'],
    ['a','b','peer'], ['a','d','peer'], ['b','c','peer'], ['d','b','peer'], ['c','d','peer'],
    ['tracker','a','control'], ['tracker','source','control'], ['tracker','d','control'],
  ];
  const colors = { hot: '#ffa98d', peer: '#bda4ff', control: '#947fa8' };
  const draw = (time) => {
    ctx.clearRect(0, 0, canvas.width, canvas.height);
    for (const [i, [from, to, type]] of links.entries()) {
      const [ax, ay] = points[from];
      const [bx, by] = points[to];
      ctx.beginPath();
      ctx.setLineDash(type === 'control' ? [5, 7] : []);
      ctx.strokeStyle = colors[type] + (type === 'control' ? '9c' : '7d');
      ctx.lineWidth = type === 'control' ? 1.5 : 2.5;
      ctx.moveTo(ax, ay);
      ctx.lineTo(bx, by);
      ctx.stroke();
      ctx.setLineDash([]);
      if (type !== 'control') {
        const position = (time / (1800 + i * 130) + i * .192) % 1;
        ctx.fillStyle = colors[type];
        ctx.shadowColor = colors[type];
        ctx.shadowBlur = 15;
        ctx.beginPath();
        ctx.arc(ax + (bx - ax) * position, ay + (by - ay) * position, 4, 0, 2 * Math.PI);
        ctx.fill();
        ctx.shadowBlur = 0;
      }
    }
    for (const [key, [x, y]] of Object.entries(points)) {
      const origin = key === 'source';
      const tracker = key === 'tracker';
      const tint = origin ? colors.hot : tracker ? colors.control : colors.peer;
      const size = origin ? 37 : 27;
      ctx.fillStyle = tint + '21';
      ctx.beginPath();
      ctx.arc(x, y, size * 1.23, 0, 2 * Math.PI);
      ctx.fill();
      ctx.strokeStyle = tint + '9e';
      ctx.fillStyle = origin ? '#5d373b' : '#392852';
      ctx.lineWidth = 1.8;
      ctx.beginPath();
      ctx.roundRect(x - size / 2, y - size / 2, size, size, 7);
      ctx.fill();
      ctx.stroke();
      ctx.fillStyle = tint;
      ctx.fillRect(x - 3.5, y - 3.5, 7, 7);
      ctx.font = '600 19px system-ui';
      ctx.textAlign = 'center';
      ctx.fillStyle = '#eadbf5';
      ctx.fillText(origin ? '源端' : tracker ? 'Tracker' : '接收端 ' + key.toUpperCase(), x, y + size / 2 + 25);
    }
  };
  draw(0);
  const reducedMotion = matchMedia('(prefers-reduced-motion: reduce)');
  let active = false;
  let frame = 0;
  let previous = 0;
  const tick = (time) => {
    if (time - previous > 36) {
      draw(time);
      previous = time;
    }
    if (active && !reducedMotion.matches) frame = requestAnimationFrame(tick);
  };
  const update = () => {
    cancelAnimationFrame(frame);
    if (active && !reducedMotion.matches) frame = requestAnimationFrame(tick);
    else draw(0);
  };
  reducedMotion.addEventListener('change', update);
  const observer = new IntersectionObserver(([entry]) => { active = entry.isIntersecting; update(); });
  observer.observe(canvas);
}
drawTopology(byId('network'));
