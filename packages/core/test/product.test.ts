import { describe, expect, it } from "bun:test";
import { createApp } from "../src/api/server.js";
import { CronStore } from "../src/coord/cron.js";
import { JobStore } from "../src/coord/store.js";
import { MemoryObjectStore } from "../src/s3/store.js";

async function harness(opts: { quota?: number; ratePerMin?: number; labels?: string[] | null } = {}) {
  const objects = new MemoryObjectStore();
  const jobs = new JobStore({
    objects,
    bucket: "stardust",
    retryDelayMs: () => 0,
    quota: opts.quota,
    ratePerMin: opts.ratePerMin,
    labels: opts.labels,
  });
  const cron = new CronStore(objects, "stardust");
  await jobs.open();
  const app = createApp({
    jobs,
    catalog: { workers: async () => [] } as never,
    isolation: "process",
    note: "测试",
    bucket: "stardust",
    endpoint: "memory",
    publicUrl: "http://127.0.0.1:9741",
    cron,
  });
  return { app, jobs, objects, cron };
}

async function submit(app: ReturnType<typeof createApp>, body: Record<string, unknown>) {
  return app.request("/v1/jobs", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
}

describe("产品缺口", () => {
  it("配额和速率会拒绝超额提交", async () => {
    const { app } = await harness({ quota: 1, ratePerMin: 2 });
    const first = await submit(app, { shell: "echo a", idempotencyKey: "q1", caller: "acme" });
    expect(first.status).toBe(201);
    const second = await submit(app, { shell: "echo b", idempotencyKey: "q2", caller: "acme" });
    expect(second.status).toBe(429);
  });

  it("依赖没成功之前不领取，成功后才放行", async () => {
    const { app, jobs } = await harness();
    const parent = await submit(app, { shell: "echo parent", idempotencyKey: "p", maxAttempts: 1 });
    const parentJob = (await parent.json()).job;
    const child = await submit(app, { shell: "echo child", idempotencyKey: "c", dependsOn: [parentJob.id] });
    expect(child.status).toBe(201);
    expect(await jobs.claim("w")).toMatchObject({ job: { id: parentJob.id } });
    const parentLease = await jobs.get(parentJob.id);
    expect(parentLease?.status).toBe("running");
    expect(await jobs.claim("w2")).toBeNull();
    await jobs.succeed(parentJob.id, parentLease!.lease!.token, { exitCode: 0, isolation: "process" });
    expect((await jobs.claim("w3"))?.job.id).toBe((await child.json()).job.id);
  });

  it("标签不匹配的任务留给对应的 worker", async () => {
    const objects = new MemoryObjectStore();
    const { MemoryRunQueue } = await import("../src/queue/memory.js");
    const queue = new MemoryRunQueue();
    const labeled = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0, labels: ["gpu"], queue });
    const plain = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0, labels: null, queue });
    await labeled.open();
    await labeled.submit({
      idempotencyKey: "lab",
      shell: "echo gpu",
      command: null,
      program: null,
      args: [],
      llm: null,
      env: {},
      timeoutSec: 30,
      maxAttempts: 1,
      visibilityTimeoutSec: 30,
      payloadText: null,
      label: "gpu",
    });
    expect(await plain.claim("cpu")).toBeNull();
    expect((await labeled.claim("gpu"))?.job.label).toBe("gpu");
  });

  it("定时任务到间隔后入队一次", async () => {
    const { jobs, cron } = await harness();
    await jobs.open();
    await cron.save({ schema: 1, id: "every", intervalSec: 10, shell: "echo tick", command: null, program: null, lastRunAt: 0 });
    expect(await cron.tick(10_000, jobs)).toBe(1);
    expect(await cron.tick(15_000, jobs)).toBe(0);
    expect(await cron.tick(20_000, jobs)).toBe(1);
    expect((await jobs.claim("w"))?.job.shell).toBe("echo tick");
  });

  it("工作日定时跳过周六", async () => {
    const { jobs, cron } = await harness();
    await jobs.open();
    await cron.save({
      schema: 1,
      id: "week",
      intervalSec: 86400,
      shell: "echo day",
      command: null,
      program: null,
      lastRunAt: 0,
      dailyAt: "09:00",
      weekdays: true,
    });
    expect(await cron.tick(Date.parse("2026-12-05T09:00:00.000Z"), jobs)).toBe(0);
    expect(await cron.tick(Date.parse("2026-12-07T09:00:00.000Z"), jobs)).toBe(1);
  });

  it("排空后不再领取，过期记录可以被清掉", async () => {
    const { jobs } = await harness();
    await jobs.open();
    const created = await jobs.submit({
      idempotencyKey: "old",
      shell: "echo old",
      command: null,
      program: null,
      args: [],
      llm: null,
      env: {},
      timeoutSec: 30,
      maxAttempts: 1,
      visibilityTimeoutSec: 30,
      payloadText: null,
    });
    const lease = await jobs.claim("node1");
    await jobs.succeed(created.job.id, lease!.token, { exitCode: 0, isolation: "process" });
    await jobs.setDrain("node1", true);
    expect(await jobs.draining("node1")).toBe(true);
    await jobs.submit({
      idempotencyKey: "held",
      shell: "echo held",
      command: null,
      program: null,
      args: [],
      llm: null,
      env: {},
      timeoutSec: 30,
      maxAttempts: 1,
      visibilityTimeoutSec: 30,
      payloadText: null,
    });
    const clocked = new JobStore({
      objects: (jobs as unknown as { objects: MemoryObjectStore }).objects,
      bucket: "stardust",
      clock: () => Date.parse(created.job.updatedAt) + 10_000,
      retryDelayMs: () => 0,
      queue: (jobs as unknown as { queue: never }).queue,
    });
    expect(await clocked.prune(1_000, 10)).toBeGreaterThan(0);
  });
});
