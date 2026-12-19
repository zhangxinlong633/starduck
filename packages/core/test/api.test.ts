import { describe, expect, it } from "bun:test";
import { createApp } from "../src/api/server.js";
import { Catalog } from "../src/coord/catalog.js";
import { JobStore } from "../src/coord/store.js";
import { ProcessIsolate } from "../src/isolate/process.js";
import { MemoryObjectStore } from "../src/s3/store.js";
import { runWorker } from "../src/worker/loop.js";

async function harness() {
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
    endpoint: "memory",
    publicUrl: "http://127.0.0.1:9741",
  });
  return { app, jobs, catalog, objects };
}

describe("API", () => {
  it("健康检查、提交、幂等和校验", async () => {
    const { app } = await harness();
    const health = await app.request("/health");
    expect(health.status).toBe(200);
    const healthBody = await health.json();
    expect(healthBody.product).toBe("星际尘埃");

    const bad = await app.request("/v1/jobs", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ idempotencyKey: "k" }),
    });
    expect(bad.status).toBe(400);

    const created = await app.request("/v1/jobs", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ shell: "echo from-api", idempotencyKey: "k1", maxAttempts: 1 }),
    });
    expect(created.status).toBe(201);
    const body = await created.json();
    const again = await app.request("/v1/jobs", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ shell: "echo from-api", idempotencyKey: "k1" }),
    });
    expect(again.status).toBe(200);
    expect((await again.json()).job.id).toBe(body.job.id);

    const missing = await app.request("/v1/jobs/job_missing");
    expect(missing.status).toBe(404);
    const page = await app.request("/");
    expect(page.status).toBe(200);
    expect(await page.text()).toContain("星际尘埃");
  });

  it("worker 跑完后日志和结果在对象里", async () => {
    const { app, jobs, catalog } = await harness();
    const created = await app.request("/v1/jobs", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        command: [process.execPath, "-e", "require('fs').writeFileSync(process.env.STARDUST_RESULT,'result-body'); console.log('log-body')"],
        idempotencyKey: "run-1",
        maxAttempts: 1,
      }),
    });
    const { job } = await created.json();
    await runWorker({
      jobs,
      isolate: new ProcessIsolate(),
      workerId: "test-worker",
      pollMs: 20,
      signal: new AbortController().signal,
      once: true,
      catalog,
      labels: ["mos.node.os.linux", "mos.task.native.linux.amd64"],
    });
    const got = await app.request(`/v1/jobs/${job.id}`);
    const after = await got.json();
    expect(after.job.status).toBe("succeeded");
    expect(after.job.isolation).toBe("process");
    expect(after.job.exitCode).toBe(0);
    const log = await app.request(`/v1/jobs/${job.id}/log`);
    const result = await app.request(`/v1/jobs/${job.id}/result`);
    expect((await log.json()).text).toContain("log-body");
    expect((await result.json()).text).toContain("result-body");
    expect((await catalog.workers())[0]?.labels).toContain("mos.task.native.linux.amd64");
  });

  it("非零退出会重试，然后失败", async () => {
    const { app, jobs } = await harness();
    const created = await app.request("/v1/jobs", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ shell: "exit 7", idempotencyKey: "fail-1", maxAttempts: 2 }),
    });
    const { job } = await created.json();
    await runWorker({ jobs, isolate: new ProcessIsolate(), workerId: "w1", pollMs: 10, signal: new AbortController().signal, once: true });
    expect((await jobs.get(job.id))?.status).toBe("queued");
    await runWorker({ jobs, isolate: new ProcessIsolate(), workerId: "w2", pollMs: 10, signal: new AbortController().signal, once: true });
    const done = await jobs.get(job.id);
    expect(done?.status).toBe("failed");
    expect(done?.attempt).toBe(2);
    expect(done?.lastError).toContain("7");
  });
});
