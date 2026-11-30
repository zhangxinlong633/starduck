import { describe, expect, it } from "bun:test";
import { Catalog, WORKER_STALE_MS } from "../src/coord/catalog.js";
import { JobStore, queueObjectKey, shardOf, shardsForWorker } from "../src/coord/store.js";
import { createApp } from "../src/api/server.js";
import { StorageError } from "../src/errors.js";
import type { Isolate } from "../src/isolate/types.js";
import type { SubmitInput } from "../src/model.js";
import { MemoryObjectStore } from "../src/s3/store.js";
import { runWorker } from "../src/worker/loop.js";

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
    payloadText: null,
    ...over,
  };
}

function setup(over: { shardCount?: number; liveWorkers?: () => Promise<string[]> } = {}) {
  let now = 1_700_000_000_000;
  const objects = new MemoryObjectStore();
  const jobs = new JobStore({
    objects,
    bucket: "stardust",
    clock: () => now,
    retryDelayMs: () => 0,
    shardCount: over.shardCount,
    liveWorkers: over.liveWorkers,
  });
  const lists: { prefix: string; maxKeys?: number }[] = [];
  const gets: string[] = [];
  const origList = objects.list.bind(objects);
  const origGet = objects.get.bind(objects);
  objects.list = async (bucket, prefix, opts) => {
    lists.push({ prefix, maxKeys: opts?.maxKeys });
    return origList(bucket, prefix, opts);
  };
  objects.get = async (bucket, key) => {
    gets.push(key);
    return origGet(bucket, key);
  };
  return {
    jobs,
    objects,
    lists,
    gets,
    now: () => now,
    advance(ms: number) {
      now += ms;
    },
    async open() {
      await jobs.open();
      lists.length = 0;
      gets.length = 0;
    },
  };
}

describe("队列分片", () => {
  it("队列 key 带分片和到期时间，领到一条就停，未到期的不 GET", async () => {
    const { jobs, objects, lists, gets, open, advance, now } = setup({ shardCount: 4 });
    await open();
    const created = await jobs.submit(input({ idempotencyKey: "shard-due", visibilityTimeoutSec: 30 }));
    const id = created.job.id;
    const queued = await objects.list("stardust", "queue/");
    expect(queued.keys.some((key) => key === `queue/${id}`)).toBe(false);
    const marker = queued.keys.find((key) => key.endsWith(`/${id}`));
    expect(marker).toMatch(/^queue\/\d{4}\/\d{16}\//);
    expect(marker).toBe(queueObjectKey(id, now(), 4));

    lists.length = 0;
    gets.length = 0;
    const first = await jobs.claim("worker-a");
    expect(first?.job.id).toBe(id);
    const queueLists = lists.filter((row) => row.prefix.startsWith("queue/"));
    expect(queueLists.length).toBeGreaterThan(0);
    expect(queueLists.every((row) => /^queue\/\d{4}\/$/.test(row.prefix))).toBe(true);
    expect(queueLists.every((row) => (row.maxKeys ?? 1000) <= 32)).toBe(true);
    expect(lists.some((row) => row.prefix === "queue/")).toBe(false);
    const after = await objects.list("stardust", "queue/");
    const left = after.keys.filter((key) => key.endsWith(`/${id}`));
    expect(left).toHaveLength(1);
    expect(left[0]).not.toBe(marker);

    lists.length = 0;
    gets.length = 0;
    expect(await jobs.claim("worker-b")).toBeNull();
    expect(gets.filter((key) => key.startsWith("queue/") || key.endsWith("/record.json"))).toEqual([]);
    advance(30_001);
    const again = await jobs.claim("worker-b");
    expect(again?.job.id).toBe(id);
    expect(again?.job.attempt).toBe(2);
  });

  it("一个分片里有很多到期任务时，一次领取只翻一页并只领走一条", async () => {
    const { jobs, objects, lists, open } = setup({ shardCount: 1 });
    await open();
    const ids: string[] = [];
    for (let i = 0; i < 33; i += 1) {
      const created = await jobs.submit(input({ idempotencyKey: `bulk-${i}` }));
      ids.push(created.job.id);
    }
    lists.length = 0;
    const claimed = await jobs.claim("worker-a");
    expect(claimed).not.toBeNull();
    const queueLists = lists.filter((row) => row.prefix.startsWith("queue/"));
    expect(queueLists).toEqual([{ prefix: "queue/0000/", maxKeys: 32 }]);
    const running = [];
    for (const id of ids) {
      const job = await jobs.get(id);
      if (job?.status === "running") running.push(id);
    }
    expect(running).toEqual([claimed!.job.id]);
    const still = await objects.list("stardust", "queue/0000/");
    expect(still.keys.length).toBe(33);
  });

  it("空闲时每个轮询只列一个分片，有到期任务时领到就停", async () => {
    const shardCount = 4;
    const { jobs, objects, lists, open, advance, now } = setup({ shardCount });
    await open();
    await jobs.claim("worker-a");
    await jobs.claim("worker-a");
    const idle = lists.filter((row) => row.prefix.startsWith("queue/")).map((row) => row.prefix);
    expect(idle).toEqual(["queue/0000/", "queue/0001/"]);

    const created = await jobs.submit(input({ idempotencyKey: "later" }));
    const id = created.job.id;
    const current = await objects.list("stardust", "queue/");
    for (const key of current.keys) {
      if (key.startsWith("queue/")) await objects.delete("stardust", key);
    }
    const future = now() + 60_000;
    await objects.put("stardust", queueObjectKey(id, future, shardCount), Buffer.from(JSON.stringify({ readyAt: future })));
    lists.length = 0;
    expect(await jobs.claim("worker-a")).toBeNull();
    const scanned = lists.filter((row) => row.prefix.startsWith("queue/"));
    expect(scanned).toHaveLength(shardCount);
    lists.length = 0;
    expect(await jobs.claim("worker-a")).toBeNull();
    expect(lists.filter((row) => row.prefix.startsWith("queue/"))).toHaveLength(1);
    advance(60_000);
    const due = await jobs.claim("worker-a");
    expect(due?.job.id).toBe(id);
  });

  it("心跳还在的节点只领自己的分片，超时后由活着的节点接过", async () => {
    const shardCount = 8;
    let now = 1_700_000_000_000;
    const objects = new MemoryObjectStore();
    const catalog = new Catalog(objects, "stardust", () => now);
    const jobs = new JobStore({
      objects,
      bucket: "stardust",
      clock: () => now,
      retryDelayMs: () => 0,
      shardCount,
      liveWorkers: async () => (await catalog.workers()).filter((row) => !row.stale).map((row) => row.id),
    });
    await jobs.open();
    await catalog.beat("alpha", null);
    await catalog.beat("beta", null);
    const live = ["alpha", "beta"];
    const betaShards = shardsForWorker("beta", live, shardCount);
    const alphaShards = shardsForWorker("alpha", live, shardCount);
    expect(betaShards.length).toBeGreaterThan(0);
    expect(alphaShards.length).toBeGreaterThan(0);

    let ownId = "";
    let otherId = "";
    const extras: string[] = [];
    for (let i = 0; i < 40 && (!ownId || !otherId); i += 1) {
      const created = await jobs.submit(input({ idempotencyKey: `own-${i}`, visibilityTimeoutSec: 120 }));
      const shard = shardOf(created.job.id, shardCount);
      if (!ownId && betaShards.includes(shard)) ownId = created.job.id;
      else if (!otherId && alphaShards.includes(shard)) otherId = created.job.id;
      else extras.push(created.job.id);
    }
    expect(ownId).not.toBe("");
    expect(otherId).not.toBe("");
    for (const id of extras) await jobs.cancel(id);

    const lists: string[] = [];
    const origList = objects.list.bind(objects);
    objects.list = async (bucket, prefix, opts) => {
      lists.push(prefix);
      return origList(bucket, prefix, opts);
    };
    const claimed = await jobs.claim("beta");
    expect(claimed?.job.id).toBe(ownId);
    const shardPrefixes = lists.filter((prefix) => /^queue\/\d{4}\/$/.test(prefix));
    expect(shardPrefixes.length).toBeGreaterThan(0);
    for (const prefix of shardPrefixes) {
      const shard = Number(prefix.split("/")[1]);
      expect(betaShards).toContain(shard);
    }
    expect((await jobs.get(otherId))?.status).toBe("queued");

    now += WORKER_STALE_MS + 1;
    expect(await jobs.claim("alpha")).toBeNull();
    await catalog.beat("beta", null);
    const taken = await jobs.claim("beta");
    expect(taken?.job.id).toBe(otherId);
  });

  it("空转之后有节点心跳超时，下一轮会把新分到的分片也看完", async () => {
    const shardCount = 8;
    let now = 1_700_000_000_000;
    const objects = new MemoryObjectStore();
    const catalog = new Catalog(objects, "stardust", () => now);
    const jobs = new JobStore({
      objects,
      bucket: "stardust",
      clock: () => now,
      retryDelayMs: () => 0,
      shardCount,
      liveWorkers: async () => (await catalog.workers()).filter((row) => !row.stale).map((row) => row.id),
    });
    await jobs.open();
    await catalog.beat("alpha", null);
    await catalog.beat("beta", null);
    const live = ["alpha", "beta"];
    const alphaShards = shardsForWorker("alpha", live, shardCount);
    let otherId = "";
    const extras: string[] = [];
    for (let i = 0; i < 40 && !otherId; i += 1) {
      const created = await jobs.submit(input({ idempotencyKey: `gone-${i}`, visibilityTimeoutSec: 120 }));
      if (alphaShards.includes(shardOf(created.job.id, shardCount))) otherId = created.job.id;
      else extras.push(created.job.id);
    }
    expect(otherId).not.toBe("");
    for (const id of extras) await jobs.cancel(id);
    expect(await jobs.claim("beta")).toBeNull();
    now += WORKER_STALE_MS + 1;
    await catalog.beat("beta", null);
    expect((await jobs.claim("beta"))?.job.id).toBe(otherId);
  });
});

describe("任务列表索引", () => {
  it("分页只读索引和当页记录，总览用累计计数", async () => {
    const { jobs, objects, lists, gets, open, advance } = setup();
    await open();
    const ids: string[] = [];
    for (let i = 0; i < 10; i += 1) {
      advance(10);
      const created = await jobs.submit(input({
        idempotencyKey: `page-${i}`,
        program: i % 2 === 0 ? { name: "echoer", version: null } : null,
      }));
      ids.push(created.job.id);
    }
    const newest = [...ids].reverse();
    lists.length = 0;
    gets.length = 0;
    const page = await jobs.list({ limit: 3 });
    expect(page.jobs.map((job) => job.id)).toEqual(newest.slice(0, 3));
    expect(page.nextCursor).toBeTruthy();
    expect(lists.map((row) => row.prefix)).toEqual(["index/by-created/"]);
    expect(lists[0]?.maxKeys).toBeLessThanOrEqual(3);
    expect(gets.filter((key) => key.endsWith("/record.json"))).toHaveLength(3);
    expect(lists.some((row) => row.prefix.startsWith("jobs/"))).toBe(false);

    const page2 = await jobs.list({ limit: 3, cursor: page.nextCursor ?? undefined });
    expect(page2.jobs.map((job) => job.id)).toEqual(newest.slice(3, 6));
    const overlap = page.jobs.filter((job) => page2.jobs.some((other) => other.id === job.id));
    expect(overlap).toEqual([]);

    const echoed = await jobs.list({ program: "echoer", limit: 20 });
    expect(echoed.jobs).toHaveLength(5);
    expect(echoed.jobs.every((job) => job.program?.name === "echoer")).toBe(true);

    const done = await jobs.claim("worker-a");
    expect(done).not.toBeNull();
    await jobs.succeed(done!.job.id, done!.token, { exitCode: 0, isolation: "process" });
    const running = await jobs.list({ status: "running", limit: 20 });
    expect(running.jobs).toEqual([]);
    const succeeded = await jobs.list({ status: "succeeded", limit: 20 });
    expect(succeeded.jobs.map((job) => job.id)).toEqual([done!.job.id]);

    lists.length = 0;
    gets.length = 0;
    const counts = await jobs.counts();
    expect(counts).toEqual({ queued: 9, running: 0, succeeded: 1, failed: 0, cancelled: 0 });
    expect(lists.filter((row) => row.prefix.startsWith("jobs/") || row.prefix.startsWith("index/by-"))).toEqual([]);
    expect(gets.some((key) => key.endsWith("/record.json"))).toBe(false);

    const catalog = new Catalog(objects, "stardust");
    const app = createApp({
      jobs,
      catalog,
      isolation: "process",
      note: "测试",
      bucket: "stardust",
      endpoint: "memory",
      publicUrl: "http://127.0.0.1:9741",
    });
    lists.length = 0;
    const overview = await (await app.request("/v1/overview")).json();
    expect(overview.counts).toEqual(counts);
    expect(overview.recent).toHaveLength(8);
    const indexLists = lists.filter((row) => row.prefix.startsWith("index/"));
    expect(indexLists.every((row) => row.prefix === "index/by-created/" && (row.maxKeys ?? 1000) <= 8)).toBe(true);
    expect(lists.some((row) => row.prefix === "jobs/" || row.prefix.startsWith("jobs/"))).toBe(false);

    const httpPage = await (await app.request("/v1/jobs?limit=2")).json();
    expect(httpPage.jobs).toHaveLength(2);
    expect(typeof httpPage.nextCursor).toBe("string");
    const httpNext = await (await app.request(`/v1/jobs?limit=2&cursor=${encodeURIComponent(httpPage.nextCursor)}`)).json();
    expect(httpNext.jobs[0].id).not.toBe(httpPage.jobs[0].id);
  });
});

describe("旧队列迁移", () => {
  it("启动时把 queue/{id} 迁成分片 key，迁完还能领", async () => {
    const { jobs, objects, open, now } = setup({ shardCount: 4 });
    await open();
    const created = await jobs.submit(input({ idempotencyKey: "legacy-open" }));
    const id = created.job.id;
    const before = await objects.list("stardust", "queue/");
    for (const key of before.keys) await objects.delete("stardust", key);
    await objects.put("stardust", `queue/${id}`, Buffer.from(JSON.stringify({ readyAt: now() })));

    const migrated = new JobStore({
      objects,
      bucket: "stardust",
      clock: () => now(),
      retryDelayMs: () => 0,
      shardCount: 4,
    });
    await migrated.open();
    const after = await objects.list("stardust", "queue/");
    expect(after.keys).not.toContain(`queue/${id}`);
    expect(after.keys.some((key) => key === queueObjectKey(id, now(), 4))).toBe(true);
    const claimed = await migrated.claim("worker-a");
    expect(claimed?.job.id).toBe(id);
  });

  it("第一次领取时也会迁走还留着的 queue/{id}", async () => {
    const { jobs, objects, open, now } = setup({ shardCount: 4 });
    await open();
    const created = await jobs.submit(input({ idempotencyKey: "legacy-claim" }));
    const id = created.job.id;
    const before = await objects.list("stardust", "queue/");
    for (const key of before.keys) await objects.delete("stardust", key);
    await objects.put("stardust", `queue/${id}`, Buffer.from(JSON.stringify({ readyAt: now() })));
    await objects.delete("stardust", "index/ready.json");

    const fresh = new JobStore({
      objects,
      bucket: "stardust",
      clock: () => now(),
      retryDelayMs: () => 0,
      shardCount: 4,
    });
    const claimed = await fresh.claim("worker-a");
    expect(claimed?.job.id).toBe(id);
    const after = await objects.list("stardust", "queue/");
    expect(after.keys).not.toContain(`queue/${id}`);
    expect(after.keys.some((key) => key.split("/").length === 4 && key.endsWith(`/${id}`))).toBe(true);
  });
});

describe("坏掉的队列对象", () => {
  it("旧队列 key 读出 503 时，领取继续往下走并领到后面的任务", async () => {
    const { jobs, objects, open, now } = setup({ shardCount: 4 });
    await open();
    const created = await jobs.submit(input({ idempotencyKey: "after-poison" }));
    const poison = "queue/job_mx3956xk_f925793f";
    await objects.put("stardust", poison, Buffer.from(JSON.stringify({ readyAt: now() })));
    const origGet = objects.get.bind(objects);
    objects.get = async (bucket, key) => {
      if (key === poison) throw new StorageError("ServiceUnavailable: all data replicas failed", 503);
      return origGet(bucket, key);
    };
    await objects.delete("stardust", "index/ready.json");
    const fresh = new JobStore({
      objects,
      bucket: "stardust",
      clock: () => now(),
      retryDelayMs: () => 0,
      shardCount: 4,
    });
    const claimed = await fresh.claim("worker-a");
    expect(claimed?.job.id).toBe(created.job.id);
  });

  it("分片里某条记录读出 503 时，同一轮领取会跳过它并领走下一条", async () => {
    const { jobs, objects, open } = setup({ shardCount: 1 });
    await open();
    const first = await jobs.submit(input({ idempotencyKey: "due-a" }));
    const second = await jobs.submit(input({ idempotencyKey: "due-b" }));
    const page = await objects.list("stardust", "queue/0000/");
    const head = page.keys[0]?.split("/").pop() ?? "";
    const other = head === first.job.id ? second.job.id : first.job.id;
    expect(head).not.toBe("");
    const origGet = objects.get.bind(objects);
    objects.get = async (bucket, key) => {
      if (key === `jobs/${head}/record.json`) throw new StorageError("ServiceUnavailable: all data replicas failed", 503);
      return origGet(bucket, key);
    };
    const claimed = await jobs.claim("worker-a");
    expect(claimed?.job.id).toBe(other);
    expect((await jobs.get(other))?.status).toBe("running");
  });

  it("领取抛出存储错误时 worker 留在轮询里", async () => {
    const ac = new AbortController();
    const jobs = {
      claim: async () => {
        throw new StorageError("ServiceUnavailable: all data replicas failed", 503);
      },
    } as unknown as JobStore;
    const isolate: Isolate = { name: "process", run: async () => { throw new Error("不应该执行"); } };
    await runWorker({
      jobs,
      isolate,
      workerId: "worker-a",
      pollMs: 5,
      signal: ac.signal,
      once: true,
    });
  });
});
