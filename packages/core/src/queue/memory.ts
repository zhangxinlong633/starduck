import {
  PRI_MAX_BATCH,
  PRI_MAX_IDLE,
  PRI_MIN_BATCH,
  PRI_MIN_IDLE,
  PRI_MIN_INTERACT,
  RQ_TS_POL_MODULO,
  batchQueueIndex,
  normalizeTsOff,
  interactPri,
  slicePriority,
  tickInsertOffset,
  type TdqOffsets,
} from "../coord/ule.js";
import type { JobRecord } from "../model.js";

export type QueueKind = "wakeup" | "slice";

export type QueueItem = {
  id: string;
  job: JobRecord;
  etag: string;
  kind: QueueKind;
  readyAt: number;
  priority?: number;
  label?: string | null;
};

export type QueuePolicy = "ule/rt" | "ule/ts" | "ule/idle";

export function policyOf(kind: QueueKind): QueuePolicy {
  return kind === "slice" ? "ule/ts" : "ule/rt";
}

export interface RunQueue {
  labels?: string[] | null;
  push(item: QueueItem, now: number): Promise<void>;
  pop(now: number): Promise<QueueItem | null>;
  nack(item: QueueItem): Promise<void>;
  ack(id: string): Promise<void>;
  extend(id: string, readyAt: number): Promise<void>;
}

/**
 * 一台机器内存里的 ULE 运行队列。
 * 队头在这里弹出。租约未到期的任务放在一旁，到点再按唤醒放回交互队列。
 */
export class MemoryRunQueue {
  labels: string[] | null = null;
  private rt = new Map<number, QueueItem[]>();
  private ts = new Map<number, QueueItem[]>();
  private idle = new Map<number, QueueItem[]>();
  private sleep: QueueItem[] = [];
  private leased = new Map<string, QueueItem>();
  private tdq: TdqOffsets = { tsOff: 0, tsDeqOff: 0 };
  private chain: Promise<unknown> = Promise.resolve();

  push(item: QueueItem, now: number): Promise<void> {
    return this.exclusive(() => {
      this.forget(item.id);
      this.leased.delete(item.id);
      if (item.readyAt > now) {
        this.sleep.push(item);
        this.sleep.sort((a, b) => a.readyAt - b.readyAt);
        return;
      }
      this.place(item);
    });
  }

  pop(now: number, policy?: QueuePolicy, labels: string[] | null = this.labels): Promise<QueueItem | null> {
    return this.exclusive(() => {
      this.promote(now);
      const item = this.choose(now, policy, labels);
      if (!item) return null;
      this.detach(item.id);
      const leased: QueueItem = { ...item, readyAt: now + item.job.visibilityTimeoutSec * 1000 };
      this.leased.set(item.id, leased);
      return item;
    });
  }

  nack(item: QueueItem): Promise<void> {
    return this.exclusive(() => {
      this.leased.delete(item.id);
      this.forget(item.id);
      const next = { ...item, readyAt: 0 };
      this.place(next);
    });
  }

  ack(id: string): Promise<void> {
    return this.exclusive(() => {
      this.leased.delete(id);
      this.forget(id);
    });
  }

  extend(id: string, readyAt: number): Promise<void> {
    return this.exclusive(() => {
      const item = this.leased.get(id);
      if (!item) return;
      this.leased.set(id, { ...item, readyAt });
    });
  }

  /** 从别的持有方接过来：已领走的按原租约到期时间放回租约表，其余照常入队。 */
  adopt(item: QueueItem, held: boolean, now: number): Promise<void> {
    if (!held) return this.push(item, now);
    return this.exclusive(() => {
      this.forget(item.id);
      this.leased.set(item.id, item);
    });
  }

  /** 运行队列、尚未到期的等待，以及已经领走但还没确认的任务。 */
  entries(): Promise<Array<QueueItem & { held: boolean }>> {
    return this.exclusive(() => {
      const out: Array<QueueItem & { held: boolean }> = [];
      for (const bands of [this.rt, this.ts, this.idle]) {
        for (const rows of bands.values()) {
          for (const item of rows) out.push({ ...item, held: false });
        }
      }
      for (const item of this.sleep) out.push({ ...item, held: false });
      for (const item of this.leased.values()) out.push({ ...item, held: true });
      return out;
    });
  }

  private promote(now: number): void {
    const due = this.sleep.filter((item) => item.readyAt <= now);
    this.sleep = this.sleep.filter((item) => item.readyAt > now);
    for (const item of due) {
      if (this.leased.has(item.id)) {
        this.leased.delete(item.id);
      }
      this.place({ ...item, kind: "wakeup", readyAt: now });
    }
    for (const item of this.leased.values()) {
      if (item.readyAt <= now) {
        this.leased.delete(item.id);
        this.place({ ...item, kind: "wakeup", readyAt: now });
      }
    }
  }

  private choose(now: number, policy: QueuePolicy | undefined, labels: string[] | null): QueueItem | null {
    if (!policy || policy === "ule/rt") {
      const found = this.first(this.rt, 0, PRI_MIN_BATCH - 1, labels);
      if (found || policy === "ule/rt") return found;
    }
    if (!policy || policy === "ule/ts") {
      const found = this.chooseTimeshare(labels);
      if (found || policy === "ule/ts") return found;
    }
    if (!policy || policy === "ule/idle") return this.first(this.idle, PRI_MIN_IDLE, PRI_MAX_IDLE, labels);
    return null;
  }

  private chooseTimeshare(labels: string[] | null): QueueItem | null {
    for (let i = this.tdq.tsDeqOff; i < RQ_TS_POL_MODULO; i += 1) {
      const row = (this.ts.get(i) ?? []).find((item) => labelOk(item, labels));
      if (row) return row;
    }
    for (let i = 0; i < this.tdq.tsDeqOff; i += 1) {
      const row = (this.ts.get(i) ?? []).find((item) => labelOk(item, labels));
      if (row) return row;
    }
    return null;
  }

  private first(bands: Map<number, QueueItem[]>, from: number, to: number, labels: string[] | null): QueueItem | null {
    for (let pri = from; pri <= to; pri += 1) {
      const row = (bands.get(pri) ?? []).find((item) => labelOk(item, labels));
      if (row) return row;
    }
    return null;
  }

  private place(item: QueueItem): void {
    this.forget(item.id);
    const pri = item.kind === "slice" ? slicePriority() : interactPri(item.priority ?? item.job.priority ?? 0);
    if (item.kind === "slice") {
      const idx = batchQueueIndex(pri, this.tdq.tsOff, this.tdq.tsDeqOff, false);
      this.band(this.ts, idx).push(item);
      if (this.tdq.tsDeqOff === this.tdq.tsOff) this.tdq = tickInsertOffset(this.tdq);
      return;
    }
    if (pri <= PRI_MAX_BATCH && pri >= PRI_MIN_INTERACT && pri < PRI_MIN_BATCH) {
      this.band(this.rt, pri).push(item);
      return;
    }
    if (pri >= PRI_MIN_IDLE) this.band(this.idle, pri).push(item);
    else this.band(this.rt, PRI_MIN_INTERACT).push(item);
  }

  private detach(id: string): void {
    for (const bands of [this.rt, this.ts, this.idle]) {
      for (const [key, rows] of bands) {
        const next = rows.filter((row) => row.id !== id);
        if (next.length !== rows.length) bands.set(key, next);
      }
    }
  }

  private forget(id: string): void {
    this.detach(id);
    this.sleep = this.sleep.filter((row) => row.id !== id);
  }

  private band(map: Map<number, QueueItem[]>, key: number): QueueItem[] {
    const rows = map.get(key) ?? [];
    map.set(key, rows);
    return rows;
  }

  private exclusive<T>(fn: () => T): Promise<T> {
    const run = this.chain.then(() => fn());
    this.chain = run.then(
      () => undefined,
      () => undefined,
    );
    return run;
  }
}

function labelOk(item: QueueItem, labels: string[] | null): boolean {
  const label = item.label ?? item.job.label ?? null;
  if (!label) return true;
  return Boolean(labels?.includes(label));
}

export function normalizeOwned(pri: number, tdq: TdqOffsets): number {
  return normalizeTsOff(batchQueueIndex(pri, tdq.tsOff, tdq.tsDeqOff, false));
}
