import { describe, expect, it } from "bun:test";
import { hostname } from "node:os";
import { Catalog } from "../src/coord/catalog.js";
import { ServerClock } from "../src/coord/clock.js";
import { JobStore } from "../src/coord/store.js";
import { WorkerIdConflict } from "../src/errors.js";
import { ProcessIsolate } from "../src/isolate/process.js";
import type { SubmitInput } from "../src/model.js";
import { MemoryObjectStore } from "../src/s3/store.js";
import { runWorker } from "../src/worker/loop.js";

function input(over: Partial<SubmitInput> = {}): SubmitInput {
  return {
    idempotencyKey: "beat-1",
    shell: "echo hi",
    command: null,
    program: null,
    args: [],
    llm: null,
    env: {},
    timeoutSec: 10,
    maxAttempts: 1,
    visibilityTimeoutSec: 30,
    payloadText: null,
    caller: "alice",
    ...over,
  };
}

async function store(): Promise<MemoryObjectStore> {
  const objects = new MemoryObjectStore();
  await objects.ensureBucket("stardust");
  return objects;
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

describe("工人心跳", () => {
  it("槽位全满时照常写心跳，并写明占用", async () => {
    const objects = await store();
    const jobs = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0 });
    await jobs.open();
    const catalog = new Catalog(objects, "stardust");
    await jobs.submit(input({ shell: "sleep 0.8" }));
    const ac = new AbortController();
    const running = runWorker({
      jobs,
      catalog,
      isolate: new ProcessIsolate(),
      workerId: "w-busy",
      pollMs: 20,
      beatMs: 60,
      concurrency: 1,
      signal: ac.signal,
    });
    await sleep(250);
    const seen = new Set<string>();
    let busy = null as Awaited<ReturnType<Catalog["worker"]>>;
    for (let i = 0; i < 6; i += 1) {
      const beat = await catalog.worker("w-busy");
      if (beat?.active === 1) {
        busy = beat;
        seen.add(beat.seenAt);
      }
      await sleep(70);
    }
    ac.abort();
    await running;
    expect(busy?.slots).toBe(1);
    expect(busy?.currentJob).not.toBeNull();
    expect(busy?.intervalMs).toBe(60);
    expect(seen.size).toBeGreaterThanOrEqual(3);
  });
});

describe("服务器时间", () => {
  it("按 Date 头换算出本机偏差", () => {
    let local = 1_000_000 + 60_000;
    const clock = new ServerClock(() => local);
    clock.observe(new Date(1_000_000).toUTCString(), local, local);
    expect(Math.abs(clock.skewMs - 60_000)).toBeLessThanOrEqual(1000);
    expect(Math.abs(clock.now() - 1_000_000)).toBeLessThanOrEqual(1000);
    local += 5000;
    expect(Math.abs(clock.now() - 1_005_000)).toBeLessThanOrEqual(1000);
  });

  it("两台机器时钟差 60 秒，换算后在线判断不变", async () => {
    const objects = await store();
    const server = 5_000_000_000;
    const fast = new ServerClock(() => server + 60_000);
    fast.observe(new Date(server).toUTCString(), server + 60_000, server + 60_000);
    const slow = new ServerClock(() => server - 60_000);
    slow.observe(new Date(server).toUTCString(), server - 60_000, server - 60_000);
    await new Catalog(objects, "stardust", () => fast.now()).beat("w", null, { skewMs: fast.skewMs });
    const rows = await new Catalog(objects, "stardust", () => slow.now()).workers();
    expect(rows[0]?.stale).toBe(false);
    expect(Math.abs((rows[0]?.skewMs ?? 0) - 60_000)).toBeLessThanOrEqual(1000);
  });

  it("不换算时，同样的偏差会误判离线", async () => {
    const objects = await store();
    const server = 5_000_000_000;
    await new Catalog(objects, "stardust", () => server - 60_000).beat("w", null);
    const rows = await new Catalog(objects, "stardust", () => server + 60_000).workers();
    expect(rows[0]?.stale).toBe(true);
  });
});

describe("工人编号", () => {
  const me = (over: Partial<{ instance: string; hostname: string; pid: number; startedAt: string }> = {}) => ({
    instance: "a",
    hostname: "host-a",
    pid: 100,
    startedAt: "2026-01-01T00:00:00.000Z",
    ...over,
  });

  it("另一台主机正在用同一编号时拒绝启动", async () => {
    const objects = await store();
    const catalog = new Catalog(objects, "stardust");
    await catalog.claimWorkerId("w", me());
    await catalog.beat("w", null, { instance: "a", hostname: "host-a", pid: 100, startedAt: me().startedAt });
    const err = await catalog.claimWorkerId("w", me({ instance: "b", hostname: "host-b" })).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(WorkerIdConflict);
    expect(String((err as Error).message)).toContain("host-a");
  });

  it("同一主机上旧进程已退出时可以接手", async () => {
    const objects = await store();
    const catalog = new Catalog(objects, "stardust");
    await catalog.beat("w", null, { instance: "a", hostname: hostname(), pid: 999_999_9, startedAt: me().startedAt });
    await catalog.claimWorkerId("w", me({ instance: "b", hostname: hostname(), pid: process.pid }));
  });

  it("心跳过期的旧编号可以接手", async () => {
    const objects = await store();
    let now = 1_000_000;
    const catalog = new Catalog(objects, "stardust", () => now);
    await catalog.beat("w", null, { instance: "a", hostname: "host-a", pid: 1, startedAt: me().startedAt });
    now += 31_000;
    await catalog.claimWorkerId("w", me({ instance: "b", hostname: "host-b" }));
  });

  it("运行中撞上编号时，后启动的那台让出", async () => {
    const objects = await store();
    const catalog = new Catalog(objects, "stardust");
    const older = { instance: "a", hostname: "host-a", pid: 1, startedAt: "2026-01-01T00:00:00.000Z" };
    const newer = { instance: "b", hostname: "host-b", pid: 2, startedAt: "2026-01-01T00:00:05.000Z" };
    await catalog.beat("w", null, newer);
    await catalog.beat("w", null, older);
    const err = await catalog.beat("w", null, newer).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(WorkerIdConflict);
    expect((await catalog.worker("w"))?.instance).toBe("a");
  });

  it("同一主机重启时接手旧编号，不再让给已退出的旧进程", async () => {
    const objects = await store();
    const jobs = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0 });
    await jobs.open();
    const catalog = new Catalog(objects, "stardust");
    await catalog.beat("w", null, { instance: "dead", hostname: hostname(), pid: 999_999_9, startedAt: "2026-01-01T00:00:00.000Z" });
    await runWorker({
      jobs,
      catalog,
      isolate: new ProcessIsolate(),
      workerId: "w",
      pollMs: 20,
      once: true,
      signal: new AbortController().signal,
    });
    expect((await catalog.worker("w"))?.instance).not.toBe("dead");
  });

  it("工人循环遇到编号冲突时停止领取并报错", async () => {
    const objects = await store();
    const jobs = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0 });
    await jobs.open();
    const catalog = new Catalog(objects, "stardust");
    await catalog.beat("w", null, { instance: "other", hostname: "host-z", pid: 1, startedAt: "2026-01-01T00:00:00.000Z" });
    const err = await runWorker({
      jobs,
      catalog,
      isolate: new ProcessIsolate(),
      workerId: "w",
      pollMs: 20,
      signal: new AbortController().signal,
    }).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(WorkerIdConflict);
  });
});
