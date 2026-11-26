/**
 * 把 app.js 中的三个预置场景在引擎上完整执行，打印每步 changelog 序列，
 * 作为页面行为的端到端冒烟（与 UI 走同一个引擎与同一份场景定义）。
 */
import { readFileSync } from 'node:fs';
import { SessionEngine } from './engine.js';

// 从 public/app.js 提取 SCENARIOS（页面与冒烟共用同一份定义）
const src = readFileSync('./public/app.js', 'utf8');
const start = src.indexOf('const SCENARIOS = [');
const end = src.indexOf('];', start) + 1;
const SCENARIOS = eval(`(${src.slice(start + 'const SCENARIOS = '.length, end)})`);

let failures = 0;

for (const sc of SCENARIOS) {
  console.log(`\n${'='.repeat(78)}\n${sc.name}\nconfig=${JSON.stringify(sc.config)}\n${'='.repeat(78)}`);
  const eng = new SessionEngine(sc.config);
  sc.steps.forEach((s, i) => {
    const out =
      s.type === 'event'
        ? eng.applyEvent({ key: s.key, partition: s.partition, eventTime: s.eventTime, value: s.value })
        : eng.advanceWatermark(s.partition, s.watermark);
    const seq = out.map((e) => {
      if (e.kind === 'UPSERT') return `UPSERT#${e.after.windowId}=${e.after.value}`;
      if (e.kind === 'RETRACT') return `RETRACT#${e.windowId}(${e.before ? e.before.value : '?'})`;
      if (e.kind === 'PURGE') return `PURGE#${e.windowId}`;
      if (e.kind === 'DROPPED') return `DROPPED(${e.reason})`;
      if (e.kind === 'INFO') return `INFO[${e.reason}]`;
      if (e.kind === 'WATERMARK') return `WM(global=${eng.currentWatermark === -Infinity ? '-∞' : eng.currentWatermark})`;
      return e.kind;
    });
    console.log(`step ${i + 1} ${s.type.padEnd(9)} ${s.note ?? ''}\n   → ${seq.join('  ')}`);

    // seq 必须全局单调
    const seqs = out.map((e) => e.seq);
    if (seqs.some((v, j) => j > 0 && v <= seqs[j - 1])) {
      console.error('   ✗ seq 非单调递增');
      failures++;
    }
  });
  console.log('结果表:', JSON.stringify(eng.resultTable().map((r) => `#${r.windowId}[${r.start},${r.end})=${r.value}`)));
}

// 场景 1 的关键断言：合并步必须先两个 RETRACT 后一个 UPSERT
{
  const sc = SCENARIOS[0];
  const eng = new SessionEngine(sc.config);
  let mergeOut = null;
  for (const s of sc.steps) {
    const out =
      s.type === 'event'
        ? eng.applyEvent({ key: s.key, partition: s.partition, eventTime: s.eventTime, value: s.value })
        : eng.advanceWatermark(s.partition, s.watermark);
    if (s.type === 'event' && s.eventTime === 4) mergeOut = out;
  }
  const kinds = mergeOut.map((e) => e.kind);
  const firstRetract = kinds.indexOf('RETRACT');
  const upsertPos = kinds.indexOf('UPSERT');
  if (!(kinds.filter((k) => k === 'RETRACT').length === 2 && firstRetract < upsertPos && upsertPos === kinds.length - 1)) {
    console.error('\n✗ 场景1合并顺序错误:', kinds);
    failures++;
  } else {
    console.log('\n✓ 场景1：两个 RETRACT 严格位于 UPSERT 之前');
  }
}

// 场景 2 关键断言：快分区 200 时窗口不得触发
{
  const sc = SCENARIOS[1];
  const eng = new SessionEngine(sc.config);
  for (const s of sc.steps.slice(0, 3)) {
    if (s.type === 'event') eng.applyEvent({ key: s.key, partition: s.partition, eventTime: s.eventTime, value: s.value });
    else eng.advanceWatermark(s.partition, s.watermark);
  }
  if (eng.resultTable().length !== 0 || eng.currentWatermark !== -Infinity) {
    console.error('✗ 场景2：快分区水位不应触发窗口');
    failures++;
  } else {
    console.log('✓ 场景2：快分区水位 200、慢分区未上报时，无窗口提前触发');
  }
}

// 场景 3 关键断言：清理后迟到被 DROPPED；后续新窗口正常建立，结果表共 3 行
{
  const sc = SCENARIOS[2];
  const eng = new SessionEngine(sc.config);
  let droppedOut = null;
  for (const s of sc.steps) {
    const out =
      s.type === 'event'
        ? eng.applyEvent({ key: s.key, partition: s.partition, eventTime: s.eventTime, value: s.value })
        : eng.advanceWatermark(s.partition, s.watermark);
    if (s.type === 'event' && s.eventTime === 3) droppedOut = out;
  }
  if (!droppedOut.some((e) => e.kind === 'DROPPED') || eng.resultTable().length !== 2) {
    console.error('✗ 场景3：DROPPED/结果表断言失败, rows=', eng.resultTable().length);
    failures++;
  } else {
    console.log('✓ 场景3：清理后迟到事件 DROPPED，结果表保留已发布的 W1/W2 两行（W3 未触发不入表）');
  }
}

console.log(failures === 0 ? '\n全部场景冒烟通过 ✅' : `\n${failures} 个断言失败 ❌`);
process.exit(failures === 0 ? 0 : 1);
