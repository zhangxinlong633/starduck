import { describe, expect, it } from "bun:test";
import {
  PRI_BATCH_RANGE,
  PRI_MAX_INTERACT,
  PRI_MIN_BATCH,
  PRI_MIN_INTERACT,
  RQ_TS_POL_MODULO,
  batchQueueIndex,
  interactPri,
  normalizeTsOff,
  queueObjectKey,
  tickInsertOffset,
  wakeupPriority,
} from "../src/coord/ule.js";

describe("ULE 队列", () => {
  it("分时段是 109 级，新任务落在交互优先级", () => {
    expect(interactPri(-20)).toBe(PRI_MIN_INTERACT);
    expect(interactPri(20)).toBe(PRI_MAX_INTERACT);
    expect(PRI_BATCH_RANGE).toBe(109);
    expect(RQ_TS_POL_MODULO).toBe(109);
    expect(wakeupPriority()).toBe(PRI_MIN_INTERACT);
  });

  it("正在排空的级别不会被新的分时任务插队", () => {
    expect(batchQueueIndex(220, 5, 0, false)).toBe(108);
    expect(batchQueueIndex(220, 5, 0, true)).toBe(0);
    expect(batchQueueIndex(PRI_MIN_BATCH, 2, 2, false)).toBe(2);
  });

  it("一轮排完后插入偏移向前拨两级", () => {
    expect(tickInsertOffset({ tsOff: 0, tsDeqOff: 0 })).toEqual({ tsOff: 2, tsDeqOff: 0 });
    expect(tickInsertOffset({ tsOff: 4, tsDeqOff: 1 })).toEqual({ tsOff: 4, tsDeqOff: 1 });
    expect(normalizeTsOff(-1)).toBe(RQ_TS_POL_MODULO - 1);
  });

  it("交互任务和分时任务不在同一条前缀上", () => {
    const tdq = { tsOff: 0, tsDeqOff: 0 };
    expect(queueObjectKey(wakeupPriority(), 10, "job_a", tdq, false)).toBe("queue/rt/056/0000000000000010/job_a");
    expect(queueObjectKey(PRI_MIN_BATCH, 10, "job_b", tdq, false)).toBe("queue/ts/000/0000000000000010/job_b");
  });
});
