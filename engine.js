/**
 * 内存流执行器：会话窗口（Session Window）+ 事件时间 + 水位
 *
 * 语义要点：
 * 1. 每个输入分区独立维护水位，算子全局水位 = 所有已出现分区水位的最小值。
 *    因此慢分区会阻止快分区的窗口触发与清理（不能过早清理）。
 * 2. 会话窗口按 key 维护，区间为 [start, end) 半开区间，间隔 gap 内的事件属于同一会话。
 * 3. 迟到事件可能同时落入两个（或多个）已有窗口 → 合并：
 *    - 已发出（FIRED）的旧窗口先产生 RETRACT（撤回旧值），再产生合并后的 UPSERT；
 *    - 未发出（ACTIVE）的窗口只在结构上被并入，不产生输出。
 * 4. 窗口在 end <= 全局水位 时触发；end + allowedLateness <= 全局水位 时清理。
 *    清理后再到达且落入该区间的事件被丢弃（DROPPED），状态已不可恢复。
 * 5. 所有变更写入 append-only changelog，每条带全局单调序号 seq，可严格核对输出顺序。
 */

export const AGGREGATES = {
  SUM: {
    label: 'SUM（求和）',
    fold: (acc, ev) => acc + (Number(ev.value) || 0),
    init: () => 0,
  },
  COUNT: {
    label: 'COUNT（计数）',
    fold: (acc) => acc + 1,
    init: () => 0,
  },
  MIN: {
    label: 'MIN（最小值）',
    fold: (acc, ev) => (acc === null || ev.value < acc ? ev.value : acc),
    init: () => null,
  },
  MAX: {
    label: 'MAX（最大值）',
    fold: (acc, ev) => (acc === null || ev.value > acc ? ev.value : acc),
    init: () => null,
  },
  AVG: {
    label: 'AVG（平均值）',
    fold: (acc, ev) => {
      const sum = acc.sum + (Number(ev.value) || 0);
      return { sum, count: acc.count + 1, value: sum / (acc.count + 1) };
    },
    init: () => ({ sum: 0, count: 0, value: null }),
    unwrap: (acc) => acc.value,
  },
};

const kindRank = {
  EVENT: 0,
  WATERMARK: 1,
  UPSERT: 2,
  RETRACT: 3,
  PURGE: 4,
  DROPPED: 5,
  INFO: 6,
};

export class SessionEngine {
  /**
   * @param {object} opts
   * @param {number} opts.gap              会话间隔（事件时间单位）
   * @param {number} [opts.allowedLateness=0] 允许迟到时间
   * @param {keyof typeof AGGREGATES} [opts.aggregate='SUM']
   * @param {(string|number)[]} [opts.partitions] 输入分区集合。
   *        与 Flink 一致：分区在算子创建时固定，未上报水位的分区按 -∞ 参与全局水位取 min；
   *        不传则退化为"见到哪个分区算哪个"（单分区演示用）。
   */
  constructor({ gap, allowedLateness = 0, aggregate = 'SUM', partitions } = {}) {
    if (!(gap > 0)) throw new Error('gap 必须为正数');
    if (allowedLateness < 0) throw new Error('allowedLateness 不能为负数');
    if (!AGGREGATES[aggregate]) throw new Error(`未知聚合: ${aggregate}`);
    this.config = { gap, allowedLateness, aggregate };
    this.declaredPartitions = new Set(
      partitions ? partitions.map((p) => String(p)) : null,
    );
    this.fixedPartitions = this.declaredPartitions.size > 0;
    this.reset();
  }

  reset() {
    this.windowsByKey = new Map(); // key -> Window[]（含 PURGED，用于迟到丢弃判定）
    this.watermarks = new Map();   // partition -> 水位（已收到的最大水位值）
    // 固定模式：动态发现的分区随 reset 清空，声明的分区保留并重新置为 -∞
    this.knownPartitions = new Set(this.declaredPartitions);
    // 预注册分区：未上报前按 -∞ 参与全局水位
    for (const p of this.knownPartitions) this.watermarks.set(p, -Infinity);
    this.currentWatermark = -Infinity;
    this.changelog = [];
    this.seq = 0;       // changelog 全局序号
    this.step = 0;      // 输入步数（事件或水位推进）
    this.nextWindowId = 1;
  }

  setAllowedLateness(allowedLateness) {
    if (allowedLateness < 0) throw new Error('allowedLateness 不能为负数');
    this.config.allowedLateness = allowedLateness;
  }

  /** 显式注册一个输入分区（未上报水位前按 -∞ 拖住全局水位） */
  registerPartition(partition) {
    const p = String(partition);
    this.knownPartitions.add(p);
    if (!this.watermarks.has(p)) this.watermarks.set(p, -Infinity);
  }

  #ensurePartition(partition) {
    const p = String(partition);
    if (!this.fixedPartitions) {
      // 动态发现模式：见到哪个分区注册哪个
      this.knownPartitions.add(p);
      if (!this.watermarks.has(p)) this.watermarks.set(p, -Infinity);
      return;
    }
    if (!this.knownPartitions.has(p)) {
      throw new Error(`未知分区 "${p}"；固定分区集为 [${[...this.knownPartitions].join(', ')}]，请先 registerPartition`);
    }
    if (!this.watermarks.has(p)) this.watermarks.set(p, -Infinity);
  }

  #agg() {
    return AGGREGATES[this.config.aggregate];
  }

  #push(entries, entry) {
    entries.push({ seq: ++this.seq, step: this.step, ...entry });
  }

  #computeAggregate(events) {
    const spec = this.#agg();
    let acc = spec.init();
    for (const ev of events) acc = spec.fold(acc, ev);
    return spec.unwrap ? spec.unwrap(acc) : acc;
  }

  #newWindow(key, firstEvent) {
    const w = {
      id: this.nextWindowId++,
      key,
      start: firstEvent.eventTime,
      end: firstEvent.eventTime + this.config.gap,
      events: [firstEvent],
      status: 'ACTIVE', // ACTIVE | FIRED | PURGED
      firedAtWatermark: null,
      lastEmitted: null, // 最近一次对外发出的值（用于撤回）
      mergedFrom: [],    // 合并来源窗口 id（结构溯源）
    };
    w.aggregate = this.#computeAggregate(w.events);
    return w;
  }

  #valueOf(w) {
    return {
      windowId: w.id,
      key: w.key,
      start: w.start,
      end: w.end,
      aggregate: this.config.aggregate,
      value: w.aggregate,
    };
  }

  #windowsOf(key) {
    if (!this.windowsByKey.has(key)) this.windowsByKey.set(key, []);
    return this.windowsByKey.get(key);
  }

  /**
   * 输入一条数据事件。
   * @param {{key:string, partition:(string|number), eventTime:number, value:*}} event
   * @returns {object[]} 本次调用产生的 changelog 条目
   */
  applyEvent(event) {
    const { key, partition, eventTime, value } = event ?? {};
    if (key === undefined || key === null) throw new Error('事件缺少 key');
    if (partition === undefined || partition === null) throw new Error('事件缺少 partition');
    if (typeof eventTime !== 'number' || Number.isNaN(eventTime)) throw new Error('eventTime 必须是数字');

    this.step += 1;
    this.#ensurePartition(partition);
    const entries = [];
    this.#push(entries, { kind: 'EVENT', partition, key, eventTime, value });

    const windows = this.#windowsOf(key);

    // 1) 事件会话区间与已清理窗口相交或相接 → 相关事件已随状态删除，无法正确处理，丢弃
    const evStart0 = eventTime;
    const evEnd0 = eventTime + this.config.gap;
    const purgedHit = windows.find(
      (w) => w.status === 'PURGED' && evStart0 <= w.end && w.start <= evEnd0,
    );
    if (purgedHit) {
      this.#push(entries, {
        kind: 'DROPPED',
        reason: 'AFTER_PURGE',
        partition,
        key,
        eventTime,
        value,
        windowId: purgedHit.id,
        detail: `事件时间 ${eventTime} 的会话区间与已清理窗口 #${purgedHit.id} [${purgedHit.start}, ${purgedHit.end}) 相接，状态已删除`,
      });
      this.changelog.push(...entries);
      return entries;
    }

    const ev = { eventTime, value, partition, seq: this.seq };
    const evStart = eventTime;
    const evEnd = eventTime + this.config.gap;

    // 2) 找与事件会话区间 [t, t+gap) 相交或相接的存活窗口（间隔 == gap 也算同会话）
    const overlaps = windows.filter(
      (w) => w.status !== 'PURGED' && evStart <= w.end && w.start <= evEnd,
    );

    if (overlaps.length === 0) {
      // 全新独立会话
      const w = this.#newWindow(key, ev);
      windows.push(w);
      windows.sort((a, b) => a.start - b.start || a.id - b.id);
      this.#push(entries, {
        kind: 'INFO',
        reason: 'WINDOW_CREATED',
        windowId: w.id,
        key,
        detail: `新建会话 #${w.id} [${w.start}, ${w.end})`,
      });
    } else if (overlaps.length === 1) {
      // 单个窗口：延伸（事件可能落在窗口左侧，把 start 往左推），窗口 id 不变
      const w = overlaps[0];
      const wasFired = w.status === 'FIRED';
      if (wasFired) {
        this.#push(entries, {
          kind: 'RETRACT',
          reason: 'LATE_UPDATE',
          ...this.#retractBody(w),
        });
      }
      w.events.push(ev);
      w.events.sort((a, b) => a.eventTime - b.eventTime || a.seq - b.seq);
      w.start = Math.min(w.start, eventTime);
      w.end = Math.max(w.end, evEnd);
      w.aggregate = this.#computeAggregate(w.events);
      this.#push(entries, {
        kind: 'INFO',
        reason: wasFired ? 'LATE_UPDATE' : 'WINDOW_EXTENDED',
        windowId: w.id,
        key,
        detail: wasFired
          ? `迟到事件更新已发出窗口 #${w.id}，新区间 [${w.start}, ${w.end})`
          : `会话 #${w.id} 延伸至 [${w.start}, ${w.end})`,
      });
      if (wasFired) {
        this.#push(entries, { kind: 'UPSERT', reason: 'LATE_UPDATE', ...this.#upsertBody(w) });
      }
    } else {
      // 3) 迟到事件把多个窗口连成一个 —— 核心合并路径
      const merged = this.#mergeWindows(windows, overlaps, key, ev);
      this.#push(entries, {
        kind: 'INFO',
        reason: 'MERGE',
        windowId: merged.id,
        key,
        mergedFrom: merged.mergedFrom,
        detail: `窗口 ${merged.mergedFrom.map((id) => `#${id}`).join(' + ')} 合并为 #${merged.id}，区间 [${merged.start}, ${merged.end})`,
      });
      // 先撤回所有已发出的旧窗口（按窗口起点排序，保证顺序确定）
      for (const old of overlaps.filter((w) => w.status === 'FIRED').sort((a, b) => a.start - b.start)) {
        this.#push(entries, { kind: 'RETRACT', reason: 'MERGE', ...this.#retractBody(old) });
      }
      if (merged.status === 'FIRED') {
        this.#push(entries, { kind: 'UPSERT', reason: 'MERGE', ...this.#upsertBody(merged) });
      }
    }

    this.changelog.push(...entries);
    return entries;
  }

  #mergeWindows(windows, overlaps, key, ev) {
    const allEvents = overlaps.flatMap((w) => w.events);
    allEvents.push(ev);
    allEvents.sort((a, b) => a.eventTime - b.eventTime || a.seq - b.seq);

    const anyFired = overlaps.some((w) => w.status === 'FIRED');
    const merged = {
      id: this.nextWindowId++,
      key,
      start: Math.min(eventMin(overlaps), ev.eventTime),
      end: Math.max(eventMaxEnd(overlaps), ev.eventTime + this.config.gap),
      events: allEvents,
      status: anyFired ? 'FIRED' : 'ACTIVE',
      firedAtWatermark: anyFired
        ? Math.max(...overlaps.map((w) => w.firedAtWatermark ?? -Infinity))
        : null,
      lastEmitted: null,
      mergedFrom: overlaps.map((w) => w.id).sort((a, b) => a - b),
    };
    merged.aggregate = this.#computeAggregate(merged.events);

    for (const w of overlaps) {
      const idx = windows.indexOf(w);
      windows.splice(idx, 1);
    }
    windows.push(merged);
    windows.sort((a, b) => a.start - b.start || a.id - b.id);
    return merged;
  }

  #retractBody(w) {
    return {
      windowId: w.id,
      key: w.key,
      before: w.lastEmitted,
      after: null,
    };
  }

  #upsertBody(w) {
    const value = this.#valueOf(w);
    w.lastEmitted = value;
    return {
      windowId: w.id,
      key: w.key,
      before: null, // 调用方如需 before 可从 lastEmitted 历史获取；撤回条目已承载旧值
      after: value,
    };
  }

  /**
   * 推进某分区的水位。
   * @param {string|number} partition
   * @param {number} watermark
   * @returns {object[]} 本次调用产生的 changelog 条目
   */
  advanceWatermark(partition, watermark) {
    if (partition === undefined || partition === null) throw new Error('缺少 partition');
    if (typeof watermark !== 'number' || Number.isNaN(watermark)) throw new Error('水位必须是数字');

    this.step += 1;
    const entries = [];
    this.#ensurePartition(partition);
    const prev = this.watermarks.get(partition) ?? -Infinity;
    this.watermarks.set(partition, Math.max(prev, watermark));

    const oldGlobal = this.currentWatermark;
    const newGlobal = Math.min(...this.watermarks.values());

    this.#push(entries, {
      kind: 'WATERMARK',
      partition,
      requested: watermark,
      partitionWatermark: this.watermarks.get(partition),
      globalWatermarkBefore: oldGlobal,
      globalWatermarkAfter: newGlobal,
    });

    if (watermark < prev) {
      this.#push(entries, {
        kind: 'INFO',
        reason: 'WATERMARK_REGRESSION',
        partition,
        detail: `分区 ${partition} 水位回退（${watermark} < ${prev}），已忽略`,
      });
    }

    this.currentWatermark = newGlobal;
    if (newGlobal > oldGlobal) {
      this.#fireAndPurge(entries, newGlobal);
    }
    this.changelog.push(...entries);
    return entries;
  }

  #fireAndPurge(entries, wm) {
    const { gap, allowedLateness } = this.config;
    for (const key of [...this.windowsByKey.keys()].sort()) {
      const windows = this.windowsByKey.get(key);
      // 先触发，后清理（同一 tick 内新触发的窗口不会立刻被清理，除非 AL=0 且 end<=wm）
      for (const w of windows.filter((w) => w.status === 'ACTIVE').sort((a, b) => a.start - b.start)) {
        if (w.end <= wm) {
          w.status = 'FIRED';
          w.firedAtWatermark = wm;
          this.#push(entries, { kind: 'UPSERT', reason: 'WATERMARK', ...this.#upsertBody(w) });
        }
      }
      for (const w of windows.filter((w) => w.status === 'FIRED').sort((a, b) => a.start - b.start)) {
        if (w.end + allowedLateness <= wm) {
          w.status = 'PURGED';
          this.#push(entries, {
            kind: 'PURGE',
            reason: allowedLateness === 0 ? 'WATERMARK' : 'ALLOWED_LATENESS_EXPIRED',
            windowId: w.id,
            key,
            before: w.lastEmitted,
            after: null,
            detail: `窗口 #${w.id} 清理：end(${w.end}) + allowedLateness(${allowedLateness}) <= 水位(${wm})`,
          });
        }
      }
    }
  }

  /**
   * 当前对外可见结果表。
   * FIRED 与 PURGED 的窗口都保留其最后输出：清理只删除可更新状态，不撤回已发布的值；
   * 真正的撤回只发生在迟到合并 / 单窗口迟到更新时。
   */
  resultTable() {
    const rows = [];
    for (const windows of this.windowsByKey.values()) {
      for (const w of windows) {
        if (w.status === 'FIRED' || w.status === 'PURGED') rows.push(w.lastEmitted);
      }
    }
    return rows.sort((a, b) => a.key.localeCompare(b.key) || a.start - b.start || a.windowId - b.windowId);
  }

  /** 完整快照，供页面渲染 */
  snapshot() {
    const keys = {};
    for (const [key, windows] of this.windowsByKey) {
      keys[key] = windows.map((w) => ({
        id: w.id,
        key: w.key,
        start: w.start,
        end: w.end,
        status: w.status,
        firedAtWatermark: w.firedAtWatermark,
        aggregate: w.aggregate,
        value: this.#valueOf(w).value,
        eventCount: w.events.length,
        mergedFrom: w.mergedFrom,
        lastEmitted: w.lastEmitted,
      }));
    }
    return {
      config: { ...this.config },
      step: this.step,
      seq: this.seq,
      currentWatermark: this.currentWatermark,
      partitionWatermarks: Object.fromEntries(this.watermarks),
      resultTable: this.resultTable(),
      windowsByKey: keys,
      changelog: this.changelog,
    };
  }
}

function eventMin(windows) {
  return Math.min(...windows.map((w) => w.start));
}
function eventMaxEnd(windows) {
  return Math.max(...windows.map((w) => w.end));
}
