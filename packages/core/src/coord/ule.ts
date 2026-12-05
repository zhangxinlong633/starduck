/**
 * 队列几何对齐 FreeBSD main 的 ULE（sys/kern/sched_ule.c、sys/sys/priority.h、sys/sys/runq.h）。
 * 优先级 0 最高。交互式落在 PRI_MIN_INTERACT 到 PRI_MAX_INTERACT，挑选时算实时策略。
 * 跑过一轮再入队的任务落在分时段。分时段是 109 级环形队列（RQ_TS_POL_MODULO），
 * 插入看 tdq_ts_off，取出从 tdq_ts_deq_off 开始。对应 tdq_runq_add / runq_choose_timeshare。
 * 租约未到期的任务不在运行队列上，和 ULE 里正在睡的线程一样。
 */

export const PRI_MIN_TIMESHARE = 56;
export const PRI_MIN_IDLE = 224;
export const PRI_MAX_IDLE = 255;
export const PRI_MAX_TIMESHARE = PRI_MIN_IDLE - 1;
export const PRIO_MIN = -20;
export const PRIO_MAX = 20;

export const SCHED_PRI_NRESV = ((PRIO_MAX - PRIO_MIN) * 5) / 4;
export const PRI_TIMESHARE_RANGE = PRI_MAX_TIMESHARE - PRI_MIN_TIMESHARE + 1;
export const PRI_INTERACT_RANGE = Math.floor((PRI_TIMESHARE_RANGE - SCHED_PRI_NRESV) / 2);
export const PRI_BATCH_RANGE = PRI_TIMESHARE_RANGE - PRI_INTERACT_RANGE;
export const PRI_MIN_INTERACT = PRI_MIN_TIMESHARE;
export const PRI_MAX_INTERACT = PRI_MIN_TIMESHARE + PRI_INTERACT_RANGE - 1;
export const PRI_MIN_BATCH = PRI_MIN_TIMESHARE + PRI_INTERACT_RANGE;
export const PRI_MAX_BATCH = PRI_MAX_TIMESHARE;
export const RQ_TS_POL_MODULO = PRI_MAX_BATCH - PRI_MIN_BATCH + 1;

export type TdqOffsets = {
  tsOff: number;
  tsDeqOff: number;
};

export function normalizeTsOff(offset: number): number {
  const span = RQ_TS_POL_MODULO;
  return ((offset % span) + span) % span;
}

/** tdq_runq_add 里分时任务的环形下标。borrowing 表示 SRQ_BORROWING 或 SRQ_PREEMPTED。 */
export function batchQueueIndex(pri: number, tsOff: number, tsDeqOff: number, borrowing: boolean): number {
  if (borrowing) return normalizeTsOff(tsDeqOff);
  let idx = normalizeTsOff(pri - PRI_MIN_BATCH + tsOff);
  if (
    tsDeqOff !== tsOff &&
    normalizeTsOff(idx - tsDeqOff) < normalizeTsOff(tsOff - tsDeqOff)
  ) {
    idx = normalizeTsOff(tsDeqOff - 1);
  }
  return idx;
}

/** sched_clock：取出已经追上插入时，把插入偏移往前拨。 */
export function tickInsertOffset(tdq: TdqOffsets, cnt = 1): TdqOffsets {
  if (tdq.tsDeqOff !== tdq.tsOff) return tdq;
  return {
    tsOff: normalizeTsOff(tdq.tsOff + 2 * cnt),
    tsDeqOff: tdq.tsDeqOff,
  };
}

export function pad3(n: number): string {
  return String(n).padStart(3, "0");
}

export function pad16(n: number): string {
  return String(Math.trunc(n)).padStart(16, "0");
}

export function wakeupPriority(): number {
  return PRI_MIN_INTERACT;
}

/**
 * 调用方优先级和 FreeBSD nice 一样：-20 到 20，越小越先跑，默认 0。
 * 换算用 ULE 的 SCHED_PRI_NICE，再放进交互段。内部序号仍然是 0 最高。
 */
export function interactPri(priority: number): number {
  const nice = Math.max(PRIO_MIN, Math.min(PRIO_MAX, Math.trunc(priority)));
  const offset = Math.floor(((nice - PRIO_MIN) * 5) / 4);
  const span = PRI_MAX_INTERACT - PRI_MIN_INTERACT;
  return PRI_MIN_INTERACT + Math.round((offset / SCHED_PRI_NRESV) * span);
}

export function slicePriority(): number {
  return PRI_MIN_BATCH;
}

export function queueObjectKey(pri: number, now: number, jobId: string, tdq: TdqOffsets, borrowing: boolean): string {
  const tail = `${pad16(now)}/${jobId}`;
  if (pri < PRI_MIN_BATCH) return `queue/rt/${pad3(pri)}/${tail}`;
  if (pri <= PRI_MAX_BATCH) return `queue/ts/${pad3(batchQueueIndex(pri, tdq.tsOff, tdq.tsDeqOff, borrowing))}/${tail}`;
  return `queue/idle/${pad3(pri)}/${tail}`;
}

export function sleepObjectKey(readyAt: number, jobId: string): string {
  return `queue/sleep/${pad16(readyAt)}/${jobId}`;
}

export function jobIdFromQueueKey(key: string): string {
  const parts = key.split("/");
  return parts[parts.length - 1] ?? "";
}

export function sleepReadyAt(key: string): number | null {
  if (!key.startsWith("queue/sleep/")) return null;
  const ready = Number(key.split("/")[2]);
  return Number.isFinite(ready) ? ready : null;
}

export function tsIndexFromKey(key: string): number | null {
  if (!key.startsWith("queue/ts/")) return null;
  const idx = Number(key.split("/")[2]);
  return Number.isInteger(idx) ? idx : null;
}

/** runq_choose_timeshare 从取出偏移往后列。这是排在这一级前面的最后一个键。 */
export function timeshareStartAfter(deqOff: number): string | undefined {
  if (deqOff <= 0) return undefined;
  return `queue/ts/${pad3(deqOff - 1)}/\uffff`;
}
