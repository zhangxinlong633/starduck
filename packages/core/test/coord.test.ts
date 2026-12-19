import { describe, expect, it } from "bun:test";
import { JobStore } from "../src/coord/store.js";
import { LeaseLost, StorageError } from "../src/errors.js";
import type { SubmitInput } from "../src/model.js";
import { MemoryObjectStore } from "../src/s3/store.js";

function input(over: Partial<SubmitInput> = {}): SubmitInput {
  return {
    idempotencyKey: "build-1",
    shell: "echo hi",
    command: null,
    program: null,
    args: [],
    llm: null,
    env: {},
    timeoutSec: 30,
    maxAttempts: 3,
    visibilityTimeoutSec: 30,
    payloadText: "payload",
    ...over,
  };
}

async function setup(retryDelayMs: (attempt: number) => number = () => 0) {
  let now = 1_700_000_000_000;
  const objects = new MemoryObjectStore();
  const jobs = new JobStore({ objects, bucket: "stardust", clock: () => now, retryDelayMs });
  await jobs.open();
  return {
    jobs,
    objects,
    advance(ms: number) {
      now += ms;
    },
  };
}

describe("协调", () => {
  it("提交后可以领走，第二次在租约内领不到", async () => {
    const { jobs } = await setup();
    const created = await jobs.submit(input());
    expect(created.created).toBe(true);
    expect(created.job.status).toBe("queued");
    const payload = await jobs.readText(created.job.payloadKey ?? "");
    expect(payload).toBe("payload");

    const first = await jobs.claim("worker-a");
    expect(first?.job.id).toBe(created.job.id);
    expect(first?.job.attempt).toBe(1);
    expect(first?.job.lease?.owner).toBe("worker-a");
    expect(await jobs.claim("worker-b")).toBeNull();
  });

  it("相同幂等键只产生一个任务", async () => {
    const { jobs } = await setup();
    const [a, b] = await Promise.all([jobs.submit(input()), jobs.submit(input())]);
    expect(a.job.id).toBe(b.job.id);
    expect([a.created, b.created].filter(Boolean)).toHaveLength(1);
    const listed = await jobs.list();
    expect(listed).toHaveLength(1);
  });

  it("租约到期后别的 worker 可以再领，旧令牌不能完成", async () => {
    const { jobs, advance } = await setup();
    const created = await jobs.submit(input({ visibilityTimeoutSec: 5, maxAttempts: 3 }));
    const first = await jobs.claim("worker-a");
    expect(first).not.toBeNull();
    advance(5_001);
    const second = await jobs.claim("worker-b");
    expect(second?.job.attempt).toBe(2);
    expect(second?.job.lease?.owner).toBe("worker-b");
    await expect(jobs.succeed(created.job.id, first!.token, { exitCode: 0, isolation: "process" })).rejects.toBeInstanceOf(LeaseLost);
    await expect(jobs.heartbeat(created.job.id, first!.token)).rejects.toBeInstanceOf(LeaseLost);
    const done = await jobs.succeed(created.job.id, second!.token, { exitCode: 0, isolation: "process" });
    expect(done.status).toBe("succeeded");
    expect(await jobs.claim("worker-c")).toBeNull();
  });

  it("失败会按次数重试，用尽后标记 failed", async () => {
    const { jobs } = await setup();
    const created = await jobs.submit(input({ maxAttempts: 2 }));
    const first = await jobs.claim("worker-a");
    const retried = await jobs.fail(created.job.id, first!.token, { exitCode: 1, isolation: "process", error: "退出码 1" });
    expect(retried.status).toBe("queued");
    expect(retried.attempt).toBe(1);
    const second = await jobs.claim("worker-b");
    expect(second?.job.attempt).toBe(2);
    const dead = await jobs.fail(created.job.id, second!.token, { exitCode: 1, isolation: "process", error: "还是失败" });
    expect(dead.status).toBe("failed");
    expect(dead.lastError).toBe("还是失败");
    expect(await jobs.claim("worker-c")).toBeNull();
  });

  it("取消后不能再领", async () => {
    const { jobs } = await setup();
    const created = await jobs.submit(input());
    const cancelled = await jobs.cancel(created.job.id);
    expect(cancelled.status).toBe("cancelled");
    expect(await jobs.claim("worker-a")).toBeNull();
  });

  it("队列里有一份读不出来的标记时，仍然领走后面的任务", async () => {
    const { jobs, objects } = await setup();
    const created = await jobs.submit(input({ idempotencyKey: "good" }));
    const badKey = "queue/job_bad";
    await objects.put("stardust", badKey, Buffer.from("{}"));
    const inner = objects.get.bind(objects);
    objects.get = async (bucket, key) => {
      if (key === badKey) throw new StorageError("all data replicas failed", 503);
      return inner(bucket, key);
    };
    const lease = await jobs.claim("worker-a");
    expect(lease?.job.id).toBe(created.job.id);
  });

  it("新任务按提交顺序领，跑过再入队的排在新任务后面", async () => {
    const { jobs, advance } = await setup(() => 0);
    const first = await jobs.submit(input({ idempotencyKey: "first", maxAttempts: 2 }));
    advance(1);
    const second = await jobs.submit(input({ idempotencyKey: "second", maxAttempts: 1 }));
    const claimed = await jobs.claim("worker-a");
    expect(claimed?.job.id).toBe(first.job.id);
    await jobs.fail(first.job.id, claimed!.token, { exitCode: 1, isolation: "process", error: "再来" });
    advance(1);
    const fresh = await jobs.submit(input({ idempotencyKey: "fresh", maxAttempts: 1 }));
    const next = await jobs.claim("worker-b");
    expect(next?.job.id).toBe(second.job.id);
    const after = await jobs.claim("worker-c");
    expect(after?.job.id).toBe(fresh.job.id);
    const retried = await jobs.claim("worker-d");
    expect(retried?.job.id).toBe(first.job.id);
  });

  it("优先级高的先领，延迟任务到点才领", async () => {
    const { jobs, advance } = await setup();
    const low = await jobs.submit(input({ idempotencyKey: "low", priority: 10 }));
    advance(1);
    const high = await jobs.submit(input({ idempotencyKey: "high", priority: -10 }));
    advance(1);
    const later = await jobs.submit(input({ idempotencyKey: "later", delaySec: 10, priority: -20 }));
    const first = await jobs.claim("worker-a");
    expect(first?.job.id).toBe(high.job.id);
    const second = await jobs.claim("worker-b");
    expect(second?.job.id).toBe(low.job.id);
    expect(await jobs.claim("worker-c")).toBeNull();
    advance(10_000);
    const third = await jobs.claim("worker-d");
    expect(third?.job.id).toBe(later.job.id);
  });

  it("领取只看队头，不把整条队列读出来", async () => {
    const { jobs, objects } = await setup();
    for (let i = 0; i < 40; i += 1) {
      await jobs.submit(input({ idempotencyKey: `bulk-${i}` }));
    }
    const seen: number[] = [];
    const original = objects.list.bind(objects);
    objects.list = async (bucket, prefix, opts) => {
      seen.push(opts?.maxKeys ?? 1000);
      return original(bucket, prefix, opts);
    };
    const claimed = await jobs.claim("worker-a");
    expect(claimed).not.toBeNull();
    expect(seen).toHaveLength(0);
  });

  it("心跳换过租约标记后，完成时把当前标记删掉", async () => {
    const { jobs, objects, advance } = await setup();
    await jobs.submit(input({ visibilityTimeoutSec: 30 }));
    const lease = await jobs.claim("worker-a");
    advance(1_000);
    await jobs.heartbeat(lease!.job.id, lease!.token);
    await jobs.succeed(lease!.job.id, lease!.token, { exitCode: 0, isolation: "process" });
    const left = await objects.list("stardust", "queue/sleep/", { maxKeys: 10 });
    expect(left.keys).toHaveLength(0);
  });

  it("计数读目录，列表只取这一页的记录", async () => {
    const { jobs, objects } = await setup();
    for (let i = 0; i < 20; i += 1) {
      await jobs.submit(input({ idempotencyKey: `cat-${i}` }));
    }
    let gets = 0;
    let active = 0;
    let peak = 0;
    const original = objects.get.bind(objects);
    objects.get = async (bucket, key) => {
      active += 1;
      peak = Math.max(peak, active);
      gets += 1;
      await new Promise((resolve) => setTimeout(resolve, 1));
      const got = await original(bucket, key);
      active -= 1;
      return got;
    };
    const counts = await jobs.counts();
    expect(counts.queued).toBe(20);
    expect(gets).toBe(1);
    gets = 0;
    const page = await jobs.list({ limit: 3 });
    expect(page).toHaveLength(3);
    expect(gets).toBe(4);
    expect(peak).toBeGreaterThan(1);
    const lease = await jobs.claim("worker-a");
    const after = await jobs.counts();
    expect(after.running).toBe(1);
    expect(after.queued).toBe(19);
    expect(lease?.job.status).toBe("running");
  });

  it("心跳会把可见性超时往后推", async () => {
    const { jobs, advance } = await setup();
    await jobs.submit(input({ visibilityTimeoutSec: 10 }));
    const lease = await jobs.claim("worker-a");
    const firstExpiry = lease!.job.lease!.expiresAt;
    advance(9_000);
    const beat = await jobs.heartbeat(lease!.job.id, lease!.token);
    expect(Date.parse(beat.lease!.expiresAt)).toBeGreaterThan(Date.parse(firstExpiry));
    expect(await jobs.claim("worker-b")).toBeNull();
  });
});
