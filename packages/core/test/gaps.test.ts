import { createServer } from "node:http";
import { describe, expect, it } from "bun:test";
import { createApp } from "../src/api/server.js";
import { assertCallbackUrl, postCallback } from "../src/coord/callback.js";
import { Catalog } from "../src/coord/catalog.js";
import { JobStore } from "../src/coord/store.js";
import { HttpError } from "../src/errors.js";
import { ProcessIsolate } from "../src/isolate/process.js";
import type { JobRecord, SubmitInput } from "../src/model.js";
import { ChordQueue } from "../src/queue/chord.js";
import { MemoryRunQueue } from "../src/queue/memory.js";
import { MemoryObjectStore } from "../src/s3/store.js";
import { runWorker } from "../src/worker/loop.js";

function input(over: Partial<SubmitInput> = {}): SubmitInput {
  return {
    idempotencyKey: "gap-1",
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

function record(id: string, status: JobRecord["status"], owner: string): JobRecord {
  return {
    schema: 1,
    id,
    idempotencyKey: id,
    status,
    shell: "echo hi",
    command: null,
    program: null,
    args: [],
    llm: null,
    env: {},
    timeoutSec: 30,
    maxAttempts: 1,
    attempt: status === "running" ? 1 : 0,
    visibilityTimeoutSec: 30,
    createdAt: "2026-12-05T00:00:00.000Z",
    updatedAt: "2026-12-05T00:00:00.000Z",
    lease: { owner, token: "t", expiresAt: "2099-01-01T00:00:00.000Z" },
    lastError: null,
    exitCode: null,
    isolation: null,
    payloadKey: null,
    logKey: `jobs/${id}/log`,
    resultKey: `jobs/${id}/result`,
    errorKey: `jobs/${id}/error`,
    queueKey: null,
    priority: 0,
    notBefore: null,
    caller: null,
    dependsOn: [],
    callbackUrl: null,
    label: null,
    memoryMaxMb: null,
    cpuMaxSec: null,
  };
}

describe("回调、密钥和配额", () => {
  it("回调不能指向本机、内网和元数据地址", async () => {
    await expect(assertCallbackUrl("http://127.0.0.1/hook", [])).rejects.toBeInstanceOf(HttpError);
    await expect(assertCallbackUrl("http://169.254.169.254/latest", ["169.254.169.254"])).rejects.toBeInstanceOf(HttpError);
    await expect(assertCallbackUrl("http://10.1.2.3/hook", [])).rejects.toBeInstanceOf(HttpError);
    await expect(assertCallbackUrl("http://127.0.0.1/hook", ["127.0.0.1"])).resolves.toBeUndefined();
  });

  it("回调失败重试后任务仍然成功", async () => {
    let hits = 0;
    const server = createServer((_req, res) => {
      hits += 1;
      if (hits < 2) {
        res.writeHead(500);
        res.end();
        return;
      }
      res.writeHead(204);
      res.end();
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
    const address = server.address();
    const port = typeof address === "object" && address ? address.port : 0;
    const objects = new MemoryObjectStore();
    const jobs = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0, callbackAllow: ["127.0.0.1"] });
    await jobs.open();
    const created = await jobs.submit(input({
      idempotencyKey: "cb",
      callbackUrl: `http://127.0.0.1:${port}/hook`,
    }));
    await runWorker({
      jobs,
      isolate: new ProcessIsolate(),
      workerId: "w",
      pollMs: 20,
      once: true,
      signal: new AbortController().signal,
      callbackAllow: ["127.0.0.1"],
    });
    expect((await jobs.get(created.job.id))?.status).toBe("succeeded");
    expect(hits).toBeGreaterThanOrEqual(2);
    await new Promise<void>((resolve) => server.close(() => resolve()));
  });

  it("模型密钥不写进任务记录", async () => {
    const objects = new MemoryObjectStore();
    const jobs = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0 });
    await jobs.open();
    const created = await jobs.submit(input({
      idempotencyKey: "llm",
      llm: { baseUrl: "https://example.com", model: "m", apiKey: "sk-live-secret" },
    }));
    const stored = await objects.get("stardust", `jobs/${created.job.id}/record.json`);
    expect(stored!.body.toString("utf8")).not.toContain("sk-live-secret");
    expect(created.job.llm?.apiKey).toBeNull();
    expect(await jobs.secretFor(created.job.id)).toBe("sk-live-secret");
    const audit = await objects.get("stardust", `audit/${created.job.id}.json`);
    expect(JSON.parse(audit!.body.toString("utf8")).caller).toBe("alice");
  });

  it("两份存储共用同一份配额和速率", async () => {
    const objects = new MemoryObjectStore();
    const first = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0, quota: 1, ratePerMin: 2 });
    const second = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0, quota: 1, ratePerMin: 2 });
    await first.open();
    await first.submit(input({ idempotencyKey: "q1" }));
    await expect(second.submit(input({ idempotencyKey: "q2" }))).rejects.toBeInstanceOf(HttpError);
    const open = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0, ratePerMin: 1 });
    await open.submit(input({ idempotencyKey: "r1", caller: "bob" }));
    await expect(open.submit(input({ idempotencyKey: "r2", caller: "bob" }))).rejects.toBeInstanceOf(HttpError);
  });
});

describe("领取冲突和资源", () => {
  it("两边内存里都有同一条时，只有一个能写成 running", async () => {
    const objects = new MemoryObjectStore();
    const left = new MemoryRunQueue();
    const right = new MemoryRunQueue();
    const a = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0, queue: left });
    const b = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0, queue: right });
    await a.open();
    const created = await a.submit(input({ idempotencyKey: "split" }));
    const stored = await objects.get("stardust", `jobs/${created.job.id}/record.json`);
    await right.push({ id: created.job.id, job: created.job, etag: stored!.etag, kind: "wakeup", readyAt: 0 }, 0);
    const won = await a.claim("w1");
    const lost = await b.claim("w2");
    expect(won?.job.status).toBe("running");
    expect(lost).toBeNull();
  });

  it("恢复时不抢走别人还没到期的任务", async () => {
    const peers = [{ id: "node1", url: "http://127.0.0.1:19790" }];
    const objects = new MemoryObjectStore();
    await objects.ensureBucket("stardust");
    const running = record("job_other", "running", "node2");
    await objects.put("stardust", "jobs/job_other/record.json", Buffer.from(JSON.stringify(running)));
    const queue = new ChordQueue(peers, "node1");
    await queue.listen(19790, "127.0.0.1");
    await queue.push({ id: running.id, job: running, etag: "e", kind: "wakeup", readyAt: 0 }, 0);
    await queue.persist(objects, "stardust");
    await queue.close();
    const again = new ChordQueue(peers, "node1");
    await again.listen(19790, "127.0.0.1");
    expect(await again.restore(objects, "stardust", Date.parse("2026-12-05T00:00:00.000Z"))).toBe(0);
    expect(JSON.parse((await objects.get("stardust", "jobs/job_other/record.json"))!.body.toString("utf8")).status).toBe("running");
    await again.close();
  });

  it("放不下的任务退回队列，不在这台机器上跑", async () => {
    const jobs = new JobStore({ objects: new MemoryObjectStore(), bucket: "stardust", retryDelayMs: () => 0 });
    await jobs.open();
    const created = await jobs.submit(input({ idempotencyKey: "mem", memoryMaxMb: 64, shell: "echo no" }));
    const ac = new AbortController();
    const running = runWorker({
      jobs,
      isolate: new ProcessIsolate(),
      workerId: "w",
      pollMs: 30,
      signal: ac.signal,
      memoryMb: 8,
    });
    await new Promise((resolve) => setTimeout(resolve, 200));
    ac.abort();
    await running;
    const stored = await jobs.get(created.job.id);
    expect(stored?.status).toBe("queued");
    expect(stored?.exitCode).toBeNull();
  });

  it("非 Linux 上带内存限制的命令仍能跑完", async () => {
    const jobs = new JobStore({ objects: new MemoryObjectStore(), bucket: "stardust", retryDelayMs: () => 0 });
    await jobs.open();
    const created = await jobs.submit(input({ idempotencyKey: "limit", shell: "echo ok", memoryMaxMb: 64, cpuMaxSec: 2 }));
    await runWorker({
      jobs,
      isolate: new ProcessIsolate(),
      workerId: "w",
      pollMs: 20,
      once: true,
      signal: new AbortController().signal,
    });
    expect((await jobs.get(created.job.id))?.status).toBe("succeeded");
  });

  it("总览带上队列深度和 s3dfs", async () => {
    const objects = new MemoryObjectStore();
    const jobs = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0 });
    const catalog = new Catalog(objects, "stardust");
    await jobs.open();
    const app = createApp({
      jobs,
      catalog,
      isolation: "process",
      note: "测试",
      bucket: "stardust",
      endpoint: "http://127.0.0.1:9",
      publicUrl: "http://127.0.0.1:9741",
    });
    const res = await app.request("/v1/overview");
    const body = await res.json();
    expect(body.queue.depth).toBe(0);
    expect(body.workers.claimFailures).toBe(0);
    expect(body.s3dfs.ok).toBe(false);
  });
});

describe("回调投递", () => {
  it("三次都失败时返回 false，不抛出", async () => {
    const server = createServer((_req, res) => {
      res.writeHead(500);
      res.end();
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
    const address = server.address();
    const port = typeof address === "object" && address ? address.port : 0;
    const ok = await postCallback(`http://127.0.0.1:${port}/hook`, { id: "j" }, ["127.0.0.1"]);
    expect(ok).toBe(false);
    await new Promise<void>((resolve) => server.close(() => resolve()));
  });
});
