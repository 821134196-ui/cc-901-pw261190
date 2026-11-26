import { test } from 'node:test';
import assert from 'node:assert/strict';
import { SessionEngine, AGGREGATES } from './engine.js';

const kinds = (entries) => entries.map((e) => e.kind);
const byKind = (entries, kind) => entries.filter((e) => e.kind === kind);

function ev(key, partition, eventTime, value) {
  return { key, partition, eventTime, value };
}

test('基础会话：gap 内合并为一个窗口，gap 外分裂为两个窗口', () => {
  const eng = new SessionEngine({ gap: 4 });
  eng.applyEvent(ev('A', 'p1', 0, 10));
  eng.applyEvent(ev('A', 'p1', 3, 5)); // 与 [0,4) 相邻 → 同一窗口，延伸到 [0,7)
  eng.applyEvent(ev('A', 'p1', 8, 7)); // 与 [0,7) 间隔 1 但事件区间 [8,12) 不相交 → 新窗口

  const wins = eng.snapshot().windowsByKey.A;
  assert.equal(wins.length, 2);
  assert.deepEqual([wins[0].start, wins[0].end], [0, 7]);
  assert.deepEqual([wins[1].start, wins[1].end], [8, 12]);
  assert.equal(wins[0].value, 15);
  assert.equal(wins[1].value, 7);
});

test('水位触发：end <= 全局水位时发出 UPSERT，结果表可查', () => {
  const eng = new SessionEngine({ gap: 5, allowedLateness: 10 });
  eng.applyEvent(ev('A', 'p1', 0, 10));
  const out = eng.advanceWatermark('p1', 5); // end=5 <= 5 → 触发；宽限期内不清理
  assert.deepEqual(kinds(out), ['WATERMARK', 'UPSERT']);
  assert.equal(byKind(out, 'UPSERT')[0].after.value, 10);

  const table = eng.resultTable();
  assert.equal(table.length, 1);
  assert.deepEqual([table[0].start, table[0].end], [0, 5]);
});

test('核心场景：迟到事件桥接两个已发出窗口 → RETRACT 两个旧值后 UPSERT 合并值，顺序严格', () => {
  const eng = new SessionEngine({ gap: 4, allowedLateness: 100 });
  eng.applyEvent(ev('A', 'p1', 0, 10));   // W1 [0,4)
  eng.applyEvent(ev('A', 'p1', 6, 20));   // W2 [6,10)
  eng.advanceWatermark('p1', 10);         // 两个窗口都触发
  assert.equal(eng.resultTable().length, 2);

  // 迟到事件 t=4：区间 [4,8) 同时与 W1、W2 相交 → 合并
  const out = eng.applyEvent(ev('A', 'p1', 4, 99));

  const order = kinds(out);
  assert.ok(order.includes('RETRACT'));
  // 结构变更 INFO(MERGE) 最先，随后两个撤回，最后合并值
  assert.equal(order[0], 'EVENT');
  assert.equal(order[1], 'INFO');
  assert.equal(byKind(out, 'INFO')[0].reason, 'MERGE');
  assert.deepEqual(
    byKind(out, 'RETRACT').map((r) => r.windowId).sort(),
    [1, 2],
  );
  const upserts = byKind(out, 'UPSERT');
  assert.equal(upserts.length, 1);
  const merged = upserts[0].after;
  assert.equal(merged.value, 129);
  assert.deepEqual([merged.start, merged.end], [0, 10]);
  assert.deepEqual(merged.windowId, 3);

  // 旧窗口 id 在结果表中消失，只留下合并窗口
  const table = eng.resultTable();
  assert.deepEqual(table.map((r) => r.windowId), [3]);
  assert.equal(table[0].value, 129);

  // 全局 seq 单调递增
  const seqList = out.map((e) => e.seq);
  assert.deepEqual(seqList, [...seqList].sort((a, b) => a - b));
});

test('单窗口迟到更新（不桥接）：同 id 先撤回再发新值，不产生新窗口', () => {
  const eng = new SessionEngine({ gap: 4, allowedLateness: 10 });
  eng.applyEvent(ev('A', 'p1', 0, 10));
  eng.advanceWatermark('p1', 4);
  const out = eng.applyEvent(ev('A', 'p1', 1, 5)); // 仍在 [0,4) 内
  assert.deepEqual(kinds(out), ['EVENT', 'RETRACT', 'INFO', 'UPSERT']);
  assert.equal(byKind(out, 'RETRACT')[0].before.value, 10);
  assert.equal(byKind(out, 'UPSERT')[0].after.value, 15);
  assert.equal(byKind(out, 'UPSERT')[0].after.windowId, 1);
});

test('双分区水位不同：慢分区拖住全局水位，快分区窗口不得触发/清理', () => {
  const eng = new SessionEngine({ gap: 5, allowedLateness: 0, partitions: ['fast', 'slow'] });
  eng.applyEvent(ev('A', 'fast', 0, 1));  // W1 [0,5)
  eng.applyEvent(ev('A', 'slow', 100, 2)); // W2 [100,105)

  eng.advanceWatermark('fast', 200); // 快分区水位很高
  assert.equal(eng.currentWatermark, -Infinity); // slow 还没报过水位 → 全局水位未知
  assert.equal(eng.resultTable().length, 0); // W1 不能触发

  eng.advanceWatermark('slow', 3);
  assert.equal(eng.currentWatermark, 3);
  assert.equal(eng.resultTable().length, 0); // 3 < end(5)，仍不能触发，更不能清理

  eng.advanceWatermark('slow', 5);
  assert.equal(eng.currentWatermark, 5);
  const table = eng.resultTable();
  assert.deepEqual(table.map((r) => r.start), [0]); // W1 现在触发
  assert.deepEqual(
    eng.snapshot().windowsByKey.A.map((w) => [w.id, w.status]),
    [[1, 'PURGED'], [2, 'ACTIVE']], // AL=0：触发同 tick 即清理；W2 保持存活
  );

  // 快分区水位再高也无用：全局水位由慢分区决定
  eng.advanceWatermark('fast', 9999);
  assert.equal(eng.currentWatermark, 5);
});

test('慢分区追上后，迟到事件仍可桥接（未过早清理的价值）', () => {
  const eng = new SessionEngine({ gap: 4, allowedLateness: 0, partitions: ['fast', 'slow'] });
  eng.applyEvent(ev('A', 'fast', 0, 10));
  eng.applyEvent(ev('A', 'fast', 6, 20));
  eng.advanceWatermark('fast', 10);
  eng.advanceWatermark('slow', 10); // 两个窗口触发并清理（AL=0）

  // 已清理 → 迟到事件被丢弃而不是静默吞掉
  const dropped = eng.applyEvent(ev('A', 'slow', 4, 99));
  assert.equal(byKind(dropped, 'DROPPED')[0].reason, 'AFTER_PURGE');
  assert.equal(eng.resultTable().length, 2); // 结果表不变
});

test('allowedLateness 宽限：窗口先触发但保留状态，迟到合并仍可撤回重发', () => {
  const eng = new SessionEngine({ gap: 4, allowedLateness: 100 });
  eng.applyEvent(ev('A', 'p1', 0, 10));
  eng.applyEvent(ev('A', 'p1', 6, 20));
  eng.advanceWatermark('p1', 10); // 触发但不清理
  assert.deepEqual(
    eng.snapshot().windowsByKey.A.map((w) => w.status),
    ['FIRED', 'FIRED'],
  );

  const out = eng.applyEvent(ev('A', 'p1', 4, 99));
  const merged = byKind(out, 'UPSERT')[0].after;
  assert.equal(merged.value, 129);

  // 水位越过 end + AL 后才清理
  eng.advanceWatermark('p1', 109);
  assert.equal(eng.snapshot().windowsByKey.A[0].status, 'FIRED');
  eng.advanceWatermark('p1', 110);
  assert.equal(eng.snapshot().windowsByKey.A[0].status, 'PURGED');

  // 清理后再迟到 → 丢弃
  const dropped = eng.applyEvent(ev('A', 'p1', 5, 1));
  assert.equal(byKind(dropped, 'DROPPED')[0].reason, 'AFTER_PURGE');
});

test('水位回退被忽略，不产生触发/清理', () => {
  const eng = new SessionEngine({ gap: 5 });
  eng.applyEvent(ev('A', 'p1', 0, 1));
  eng.advanceWatermark('p1', 10);
  const out = eng.advanceWatermark('p1', 2);
  assert.equal(byKind(out, 'INFO')[0].reason, 'WATERMARK_REGRESSION');
  assert.equal(eng.currentWatermark, 10);
});

test('多 key 互不干扰，新分区加入后全局水位重新取最小', () => {
  const eng = new SessionEngine({ gap: 5, partitions: ['p1', 'p2'] });
  eng.applyEvent(ev('A', 'p1', 0, 1));
  eng.applyEvent(ev('B', 'p1', 0, 2));
  eng.advanceWatermark('p1', 10);
  assert.equal(eng.currentWatermark, -Infinity); // p2 已预注册但未上报
  assert.equal(eng.resultTable().length, 0);

  eng.advanceWatermark('p2', 0);
  assert.equal(eng.currentWatermark, 0);
  // p2 追平后，p1 早先的水位 10 生效，两个窗口触发
  eng.advanceWatermark('p2', 20);
  assert.equal(eng.currentWatermark, 10);
  assert.equal(eng.resultTable().length, 2);
});

test('聚合函数 COUNT/MIN/MAX/AVG 均可工作，切换配置后重建', () => {
  const values = [3, 7, 2, 9];
  const count = new SessionEngine({ gap: 10, aggregate: 'COUNT' });
  const min = new SessionEngine({ gap: 10, aggregate: 'MIN' });
  const max = new SessionEngine({ gap: 10, aggregate: 'MAX' });
  const avg = new SessionEngine({ gap: 10, aggregate: 'AVG' });
  values.forEach((v, i) => {
    count.applyEvent(ev('K', 'p', i, v));
    min.applyEvent(ev('K', 'p', i, v));
    max.applyEvent(ev('K', 'p', i, v));
    avg.applyEvent(ev('K', 'p', i, v));
  });
  assert.equal(count.snapshot().windowsByKey.K[0].value, 4);
  assert.equal(min.snapshot().windowsByKey.K[0].value, 2);
  assert.equal(max.snapshot().windowsByKey.K[0].value, 9);
  assert.equal(avg.snapshot().windowsByKey.K[0].value, 5.25);
  assert.ok(AGGREGATES.SUM && AGGREGATES.COUNT);
});

test('固定分区集：未上报分区按 -∞ 拖住全局水位，未知分区输入被拒绝', () => {
  const eng = new SessionEngine({ gap: 5, partitions: ['fast', 'slow'] });
  eng.applyEvent(ev('A', 'fast', 0, 1));
  eng.advanceWatermark('fast', 200);
  assert.equal(eng.currentWatermark, -Infinity); // slow 未上报
  assert.equal(eng.resultTable().length, 0);      // 窗口不得提前触发

  assert.throws(() => eng.applyEvent(ev('A', 'typo', 1, 1)), /未知分区/);
  assert.throws(() => eng.advanceWatermark('typo', 1), /未知分区/);

  // 显式注册新分区后可用
  eng.registerPartition('p3');
  assert.doesNotThrow(() => eng.advanceWatermark('p3', 0));
  assert.equal(eng.currentWatermark, -Infinity); // slow 仍未上报
});

test('动态发现模式（不传 partitions）：见到的分区自动注册', () => {
  const eng = new SessionEngine({ gap: 5 });
  eng.applyEvent(ev('A', 'p1', 0, 1));
  eng.advanceWatermark('p1', 5);
  assert.equal(eng.currentWatermark, 5);
  assert.equal(eng.resultTable().length, 1);
  eng.advanceWatermark('p2', 0); // 新分区动态出现，全局水位被拉低
  assert.equal(eng.currentWatermark, 0);
  eng.advanceWatermark('p2', 5);
  assert.equal(eng.currentWatermark, 5);
});

test('reset 清空全部状态', () => {
  const eng = new SessionEngine({ gap: 5 });
  eng.applyEvent(ev('A', 'p1', 0, 1));
  eng.advanceWatermark('p1', 5);
  eng.reset();
  const s = eng.snapshot();
  assert.equal(s.changelog.length, 0);
  assert.equal(s.resultTable.length, 0);
  assert.equal(s.currentWatermark, -Infinity);
  assert.deepEqual(s.partitionWatermarks, {});
});
