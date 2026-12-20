import { describe, expect, it } from "bun:test";
import { JobStore } from "../src/coord/store.js";
import { MemoryObjectStore, type PutConditions, type StoredObject } from "../src/s3/store.js";

/** 目录文件的读写带一点随机延迟，模拟真实存储的往返，让条件写入真的撞上。 */
class SlowCatalogStore extends MemoryObjectStore {
  private async jitter(key: string): Promise<void> {
    if (key === "meta/job-catalog.json") await Bun.sleep(Math.random() * 3);
  }
  override async get(bucket: string, key: string): Promise<StoredObject | null> {
    await this.jitter(key);
    return super.get(bucket, key);
  }
  override async put(bucket: string, key: string, body: Buffer, conditions?: PutConditions) {
    await this.jitter(key);
    return super.put(bucket, key, body, conditions);
  }
}

describe("任务目录", () => {
  it("32 件并发提交都能写进目录，不因条件写入冲突报 503", async () => {
    const objects = new SlowCatalogStore();
    const jobs = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0 });
    await jobs.open();
    const results = await Promise.allSettled(Array.from({ length: 32 }, (_, i) => jobs.submit({
      idempotencyKey: `c-${i}`,
      shell: "echo ok",
      command: null,
      program: null,
      args: [],
      llm: null,
      env: {},
      timeoutSec: 30,
      maxAttempts: 1,
      visibilityTimeoutSec: 30,
      payloadText: null,
    })));
    const failed = results.filter((r) => r.status === "rejected");
    expect(failed.map((r) => String((r as PromiseRejectedResult).reason))).toEqual([]);
    expect((await jobs.list({ limit: 100 })).length).toBe(32);
  });
});
