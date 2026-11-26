import { SessionEngine, AGGREGATES } from '../engine.js';

/* ---------------- 预置场景 ---------------- */

const SCENARIOS = [
  {
    id: 'late-merge',
    name: '场景 1：迟到事件桥接两个窗口（撤回 → 合并）',
    desc: '两个独立会话先后触发并对外发出。随后一条迟到事件正好落在两者之间，把它们连成一个会话：引擎依次撤回两个旧输出，再发布合并后的新值。allowedLateness=100 保证状态尚未清理。',
    config: { gap: 4, allowedLateness: 100, aggregate: 'SUM', partitions: ['p1'] },
    steps: [
      { type: 'event', key: 'A', partition: 'p1', eventTime: 0, value: 10, note: '窗口 W1 [0,4)' },
      { type: 'event', key: 'A', partition: 'p1', eventTime: 6, value: 20, note: '间隔 > gap，新建 W2 [6,10)' },
      { type: 'watermark', partition: 'p1', watermark: 10, note: '两个窗口都满足 end<=wm，先后 UPSERT' },
      { type: 'event', key: 'A', partition: 'p1', eventTime: 4, value: 99, note: '迟到事件区间 [4,8) 同时相接 W1、W2 → 合并' },
      { type: 'watermark', partition: 'p1', watermark: 110, note: '越过 end+AL=110，合并窗口清理（保留结果表行）' },
    ],
  },
  {
    id: 'partition-skew',
    name: '场景 2：两个分区水位不同（慢分区保护状态）',
    desc: '快分区水位冲到 200，但慢分区只到 3：全局水位取最小值 3，快分区的窗口 [0,5) 既不触发也不清理。等慢分区追上 5 才触发/清理。之后慢分区的迟到事件仍能与未清理窗口合并。',
    config: { gap: 5, allowedLateness: 10, aggregate: 'SUM', partitions: ['fast', 'slow'] },
    steps: [
      { type: 'event', key: 'A', partition: 'fast', eventTime: 0, value: 10, note: '快分区事件 W1 [0,5)' },
      { type: 'event', key: 'A', partition: 'fast', eventTime: 7, value: 20, note: 'W2 [7,12)' },
      { type: 'watermark', partition: 'fast', watermark: 200, note: '快分区水位 200，但慢分区未上报 → 全局仍 -∞' },
      { type: 'watermark', partition: 'slow', watermark: 3, note: '全局水位 = min(200,3) = 3，W1 还不能触发' },
      { type: 'watermark', partition: 'slow', watermark: 5, note: '全局水位 5：W1 触发（W2 未到期）' },
      { type: 'event', key: 'A', partition: 'slow', eventTime: 5, value: 30, note: '迟到事件 [5,10) 相接 W1 与 W2 → 合并，撤回 W1 旧值' },
      { type: 'watermark', partition: 'slow', watermark: 30, note: '慢分区追上，合并窗口触发；注意 fast 水位早已无意义' },
    ],
  },
  {
    id: 'purge-drop',
    name: '场景 3：宽限期结束后清理，再迟到即丢弃',
    desc: 'allowedLateness=0：窗口在 end 越过水位的同一 tick 触发并清理。之后到达的相关事件无法重建状态，被显式标记 DROPPED 而不是静默吞掉；结果表保留清理前的最后输出。',
    config: { gap: 3, allowedLateness: 0, aggregate: 'SUM', partitions: ['p1'] },
    steps: [
      { type: 'event', key: 'A', partition: 'p1', eventTime: 0, value: 10, note: 'W1 [0,3)' },
      { type: 'event', key: 'A', partition: 'p1', eventTime: 5, value: 20, note: 'W2 [5,8)' },
      { type: 'watermark', partition: 'p1', watermark: 8, note: '两窗口触发并立即 PURGE（AL=0）' },
      { type: 'event', key: 'A', partition: 'p1', eventTime: 3, value: 99, note: '本可桥接 W1/W2，但状态已清理 → DROPPED' },
      { type: 'event', key: 'A', partition: 'p1', eventTime: 20, value: 7, note: '远离已清理区间，允许新建 W3 [20,23)' },
    ],
  },
];

/* ---------------- DOM 与引擎状态 ---------------- */

const $ = (id) => document.getElementById(id);
let engine = null;
let scenarioQueue = [];
let scenarioIndex = 0;
let autoTimer = null;
let lastRenderedSeq = 0;

const aggSelect = $('cfg-agg');
for (const [key, spec] of Object.entries(AGGREGATES)) {
  const opt = document.createElement('option');
  opt.value = key;
  opt.textContent = spec.label;
  aggSelect.appendChild(opt);
}

const scenarioSelect = $('scenario-select');
SCENARIOS.forEach((s, i) => {
  const opt = document.createElement('option');
  opt.value = s.id;
  opt.textContent = s.name;
  scenarioSelect.appendChild(opt);
});

function createEngine() {
  const raw = $('cfg-partitions').value
    .split(',')
    .map((s) => s.trim())
    .filter(Boolean);
  engine = new SessionEngine({
    gap: Number($('cfg-gap').value),
    allowedLateness: Number($('cfg-al').value),
    aggregate: $('cfg-agg').value,
    partitions: raw.length ? raw : undefined,
  });
  lastRenderedSeq = 0;
  renderAll(true);
}

/* ---------------- 输入处理 ---------------- */

function sendEvent() {
  const event = {
    key: $('ev-key').value.trim(),
    partition: $('ev-partition').value.trim(),
    eventTime: Number($('ev-time').value),
    value: Number($('ev-value').value),
  };
  if (!event.key || !event.partition) return alert('key 与分区不能为空');
  try {
    engine.applyEvent(event);
  } catch (err) {
    return alert(err.message);
  }
  syncPartitionField();
  // 事件时间输入框自动 +1，方便连续录入
  $('ev-time').value = event.eventTime + 1;
  renderAll();
}

function sendWatermark() {
  const partition = $('wm-partition').value.trim();
  const watermark = Number($('wm-value').value);
  if (!partition) return alert('分区不能为空');
  try {
    engine.advanceWatermark(partition, watermark);
  } catch (err) {
    return alert(err.message);
  }
  syncPartitionField();
  $('wm-value').value = watermark + 1;
  renderAll();
}

/** 引擎动态发现新分区后，同步到顶部"输入分区"配置框 */
function syncPartitionField() {
  const known = [...engine.knownPartitions].sort();
  $('cfg-partitions').value = known.join(', ');
}

function loadScenario() {
  const sc = SCENARIOS.find((s) => s.id === scenarioSelect.value);
  $('cfg-gap').value = sc.config.gap;
  $('cfg-al').value = sc.config.allowedLateness;
  $('cfg-agg').value = sc.config.aggregate;
  $('scenario-desc').textContent = sc.desc;
  stopAuto();
  createEngine();
  scenarioQueue = sc.steps.map((s) => ({ ...s }));
  scenarioIndex = 0;
  updateScenarioProgress();
}

function stepNext() {
  if (scenarioQueue.length === 0) return;
  const s = scenarioQueue[scenarioIndex];
  if (!s) return;
  if (s.type === 'event') {
    engine.applyEvent({ key: s.key, partition: s.partition, eventTime: s.eventTime, value: s.value });
    // 同步到手动输入框，方便看完脚本后继续手动操作
    $('ev-key').value = s.key;
    $('ev-partition').value = s.partition;
    $('ev-time').value = s.eventTime;
    $('ev-value').value = s.value;
  } else {
    engine.advanceWatermark(s.partition, s.watermark);
    $('wm-partition').value = s.partition;
    $('wm-value').value = s.watermark;
  }
  scenarioIndex += 1;
  updateScenarioProgress();
  renderAll();
}

function updateScenarioProgress() {
  $('scenario-progress').textContent =
    scenarioQueue.length === 0 ? '' : `进度 ${scenarioIndex}/${scenarioQueue.length}`;
  $('btn-step-next').disabled = scenarioIndex >= scenarioQueue.length;
}

function toggleAuto() {
  if (autoTimer) return stopAuto();
  $('btn-auto').textContent = '暂停播放';
  autoTimer = setInterval(() => {
    if (scenarioIndex >= scenarioQueue.length) return stopAuto();
    stepNext();
  }, 1400);
}
function stopAuto() {
  if (autoTimer) clearInterval(autoTimer);
  autoTimer = null;
  $('btn-auto').textContent = '自动播放';
}

/* ---------------- 渲染 ---------------- */

function renderAll(resetFlash = false) {
  const snap = engine.snapshot();
  if (resetFlash) lastRenderedSeq = 0;
  renderStats(snap);
  renderPartitions(snap);
  renderTimeline(snap);
  renderWindows(snap);
  renderChangelog(snap);
  renderResultTable(snap);
  lastRenderedSeq = snap.seq;
}

function renderStats(snap) {
  $('stat-step').textContent = snap.step;
  $('stat-wm').textContent = snap.currentWatermark === -Infinity ? '-∞' : snap.currentWatermark;
  $('stat-seq').textContent = snap.seq;
}

function renderPartitions(snap) {
  const host = $('partition-view');
  const entries = Object.entries(snap.partitionWatermarks);
  if (entries.length === 0) {
    host.className = 'partition-view empty';
    host.textContent = '尚无分区上报水位';
    return;
  }
  host.className = 'partition-view';
  const maxWm = Math.max(...entries.map(([, v]) => (v === -Infinity ? 0 : v)), 1);
  host.innerHTML = entries
    .sort((a, b) => String(a[0]).localeCompare(String(b[0])))
    .map(([p, wm]) => {
      const shown = wm === -Infinity ? -Infinity : wm;
      const pct = wm === -Infinity ? 0 : Math.max(4, (wm / maxWm) * 100);
      const slow = wm !== -Infinity && wm < snap.currentWatermark + 0.001 && wm <= maxWm * 0.6;
      return `
        <div class="partition-row">
          <span class="partition-name">${escapeHtml(p)}</span>
          <div class="partition-bar-track">
            <div class="partition-bar ${slow ? 'slow' : ''}" style="width:${pct}%"></div>
          </div>
          <span class="partition-val">${shown === -Infinity ? '-∞' : shown}</span>
        </div>`;
    })
    .join('');
}

function timelineBounds(snap) {
  let min = Infinity;
  let max = -Infinity;
  for (const wins of Object.values(snap.windowsByKey)) {
    for (const w of wins) {
      min = Math.min(min, w.start);
      max = Math.max(max, w.end);
    }
  }
  if (snap.currentWatermark !== -Infinity) max = Math.max(max, snap.currentWatermark);
  if (!isFinite(min)) { min = 0; max = 10; }
  if (max - min < 8) max = min + 8;
  const pad = (max - min) * 0.08;
  return { min: min - pad, max: max + pad };
}

function renderTimeline(snap) {
  const host = $('timeline');
  const keys = Object.keys(snap.windowsByKey).sort();
  if (keys.length === 0) {
    host.className = 'timeline empty';
    host.textContent = '暂无窗口';
    return;
  }
  host.className = 'timeline';
  const { min, max } = timelineBounds(snap);
  const span = max - min;
  const pct = (t) => ((t - min) / span) * 100;

  host.innerHTML = keys
    .map((key) => {
      const wins = snap.windowsByKey[key];
      const bars = wins
        .map((w) => {
          const left = pct(w.start);
          const width = Math.max(1.2, pct(w.end) - pct(w.start));
          const statusClass = w.status.toLowerCase();
          const label = `#${w.id} [${w.start},${w.end})=${w.value}`;
          return `<div class="tl-window ${statusClass}" style="left:${left}%;width:${width}%" title="${escapeHtml(label)}">${escapeHtml(label)}</div>`;
        })
        .join('');
      const wmLine =
        snap.currentWatermark !== -Infinity &&
        snap.currentWatermark >= min &&
        snap.currentWatermark <= max
          ? `<div class="tl-wm-line" style="left:${pct(snap.currentWatermark)}%" data-label="WM ${snap.currentWatermark}"></div>`
          : '';
      return `
        <div class="tl-row">
          <span class="tl-key">${escapeHtml(key)}</span>
          <div class="tl-track">${bars}${wmLine}</div>
        </div>`;
    })
    .join('');
}

function renderWindows(snap) {
  const host = $('windows-view');
  const keys = Object.keys(snap.windowsByKey).sort();
  if (keys.length === 0) {
    host.className = 'windows-view empty';
    host.textContent = '暂无窗口';
    return;
  }
  host.className = 'windows-view';
  host.innerHTML = keys
    .map((key) =>
      snap.windowsByKey[key]
        .map((w) => {
          const mergeInfo = w.mergedFrom.length
            ? `<span class="wc-meta"> · 合并自 ${w.mergedFrom.map((id) => `#${id}`).join('+')}</span>`
            : '';
          const firedInfo =
            w.status === 'ACTIVE'
              ? ''
              : `<span class="wc-meta"> · 触发水位 ${w.firedAtWatermark}</span>`;
          return `
            <div class="window-card ${w.status.toLowerCase()}">
              <div class="wc-head">
                <span><span class="wc-id">#${w.id}</span> 窗口 [${w.start}, ${w.end}) · ${w.eventCount} 条事件</span>
                <span class="badge ${w.status.toLowerCase()}">${w.status}</span>
              </div>
              <div>
                <strong>${w.aggregate}</strong> = ${fmt(w.value)}
                ${firedInfo}${mergeInfo}
              </div>
            </div>`;
        })
        .join(''),
    )
    .join('');
}

function renderChangelog(snap) {
  const host = $('changelog-view');
  const enabled = new Set(
    [...document.querySelectorAll('.filters input')].filter((c) => c.checked).map((c) => c.dataset.filter),
  );
  const entries = snap.changelog.filter((e) => enabled.has(e.kind));
  if (entries.length === 0) {
    host.className = 'changelog-view empty';
    host.textContent = '尚无输出 —— 从左侧发送第一条事件或水位';
    return;
  }
  host.className = 'changelog-view';
  host.innerHTML = entries
    .map((e) => {
      const isNew = e.seq > lastRenderedSeq;
      return `
        <div class="cl-entry ${isNew ? 'cl-new' : ''}">
          <div class="cl-head">
            <span class="cl-seq">#${e.seq}</span>
            <span class="cl-step">step ${e.step}</span>
            <span class="cl-kind ${e.kind}">${e.kind}</span>
            ${escapeHtml(e.reason ? `[${reasonLabel(e.reason)}]` : '')}
          </div>
          <div class="cl-body">${formatEntry(e)}</div>
        </div>`;
    })
    .join('');
  host.scrollTop = host.scrollHeight;
}

function formatEntry(e) {
  switch (e.kind) {
    case 'EVENT':
      return `输入事件 key=<strong>${escapeHtml(e.key)}</strong> 分区=<strong>${escapeHtml(e.partition)}</strong> t=${e.eventTime} value=<strong>${fmt(e.value)}</strong>`;
    case 'WATERMARK':
      return `分区 <strong>${escapeHtml(e.partition)}</strong> 水位 → ${e.partitionWatermark}；全局水位 <span class="cl-diff-del">${wm(e.globalWatermarkBefore)}</span> → <span class="cl-diff-add">${wm(e.globalWatermarkAfter)}</span>`;
    case 'UPSERT':
      return `窗口 <strong>#${e.windowId}</strong> (key=${escapeHtml(e.key)}) 发布/更新值 ${valueBlock(e.after)}`;
    case 'RETRACT':
      return `撤回窗口 <strong>#${e.windowId}</strong> (key=${escapeHtml(e.key)}) 的旧值 ${valueBlock(e.before)} <span class="cl-diff-del">✗ 删除该行</span>`;
    case 'PURGE':
      return `窗口 <strong>#${e.windowId}</strong> (key=${escapeHtml(e.key)}) 状态清理：${escapeHtml(e.detail ?? '')}；结果表保留最后值 ${valueBlock(e.before)}`;
    case 'DROPPED':
      return `<span class="cl-diff-del">丢弃</span> key=${escapeHtml(e.key)} t=${e.eventTime}：${escapeHtml(e.detail)}`;
    case 'INFO':
      return escapeHtml(e.detail ?? '');
    default:
      return '';
  }
}

function valueBlock(v) {
  if (!v) return '<span class="cl-diff-del">null</span>';
  return `<span class="cl-diff-add">[${v.start}, ${v.end}) ${v.aggregate}=${fmt(v.value)}</span>`;
}
function reasonLabel(r) {
  const map = {
    WATERMARK: '水位到期',
    MERGE: '会话合并',
    LATE_UPDATE: '迟到更新',
    AFTER_PURGE: '清理后迟到',
    ALLOWED_LATENESS_EXPIRED: '宽限期结束',
    WINDOW_CREATED: '新建窗口',
    WINDOW_EXTENDED: '窗口延伸',
    WATERMARK_REGRESSION: '水位回退',
  };
  return map[r] ?? r;
}
function wm(v) { return v === -Infinity ? '-∞' : v; }
function fmt(v) { return v === null || v === undefined ? 'null' : String(v); }
function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, (c) =>
    ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

function renderResultTable(snap) {
  const tbody = $('result-table').querySelector('tbody');
  const prevIds = new Set([...tbody.querySelectorAll('tr')].map((tr) => tr.dataset.wid));
  const rows = snap.resultTable;
  tbody.innerHTML = rows
    .map((r) => {
      const status = snap.windowsByKey[r.key].find((w) => w.id === r.windowId)?.status ?? '';
      const flash = !prevIds.has(String(r.windowId)) ? 'row-flash' : '';
      return `
        <tr class="${status === 'PURGED' ? 'row-purged' : ''} ${flash}" data-wid="${r.windowId}">
          <td>#${r.windowId}</td>
          <td>${escapeHtml(r.key)}</td>
          <td>[${r.start}, ${r.end})</td>
          <td>${r.aggregate}</td>
          <td><strong>${fmt(r.value)}</strong></td>
          <td><span class="badge ${status.toLowerCase()}">${status}</span></td>
        </tr>`;
    })
    .join('');
}

/* ---------------- 事件绑定 ---------------- */

$('btn-send-event').addEventListener('click', sendEvent);
$('btn-send-wm').addEventListener('click', sendWatermark);
$('btn-apply-config').addEventListener('click', () => { stopAuto(); createEngine(); });
$('btn-reset').addEventListener('click', () => { stopAuto(); scenarioQueue = []; scenarioIndex = 0; updateScenarioProgress(); createEngine(); });
$('scenario-select').addEventListener('change', loadScenario);
$('btn-scenario-load').addEventListener('click', loadScenario);
$('btn-step-next').addEventListener('click', stepNext);
$('btn-auto').addEventListener('click', toggleAuto);
document.querySelectorAll('.filters input').forEach((c) => c.addEventListener('change', () => renderChangelog(engine.snapshot())));

// 初始化
loadScenario();
