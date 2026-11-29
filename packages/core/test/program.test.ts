import os from "node:os";
import path from "node:path";
import { describe, expect, it } from "bun:test";
import { createApp } from "../src/api/server.js";
import { Catalog } from "../src/coord/catalog.js";
import { JobStore } from "../src/coord/store.js";
import { ProcessIsolate } from "../src/isolate/process.js";
import { MemoryObjectStore } from "../src/s3/store.js";
import { runWorker } from "../src/worker/loop.js";

const SCRIPT = `#!/bin/sh
echo 星际尘埃
mkdir -p "$STARDUST_JOB_DATA"
printf job > "$STARDUST_JOB_DATA/mark.txt"
printf shared >> "$STARDUST_DATA/shared.txt"
if [ -f "$STARDUST_DATA/note.txt" ]; then cat "$STARDUST_DATA/note.txt"; fi
`;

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
  return { app, jobs, catalog };
}

describe("程序、数据目录和 KV", () => {
  it("拉取程序并 fork，共享数据和任务目录都写回", async () => {
    const { app, jobs, catalog } = await harness();
    const published = await app.request("/v1/programs/echoer", {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        version: "1.0.0",
        kind: "program",
        runtime: "shell",
        entry: "run.sh",
        artifactText: SCRIPT,
        configText: "name=echoer\n",
        args: [],
      }),
    });
    expect(published.status).toBe(201);

    await catalog.putData("data/echoer/note.txt", Buffer.from("种子\n"));
    const created = await app.request("/v1/jobs", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ program: "echoer", idempotencyKey: "echoer-1", maxAttempts: 1 }),
    });
    expect(created.status).toBe(201);
    const { job } = await created.json();
    await runWorker({
      jobs,
      catalog,
      isolate: new ProcessIsolate(),
      workerId: "prog-test",
      pollMs: 10,
      signal: new AbortController().signal,
      once: true,
      cacheRoot: path.join(os.tmpdir(), `stardust-test-${process.pid}`),
      s3Endpoint: "memory",
      bucket: "stardust",
      kvUrl: "http://127.0.0.1:9741/v1/kv",
    });
    const after = await jobs.get(job.id);
    expect(after?.status).toBe("succeeded");
    expect(after?.isolation).toBe("process");
    const result = await jobs.readText(after!.resultKey);
    expect(result).toContain("星际尘埃");
    expect(result).toContain("种子");
    expect(await catalog.getData(`data/jobs/${job.id}/mark.txt`)).toEqual(Buffer.from("job"));
    expect((await catalog.getData("data/echoer/shared.txt"))?.toString("utf8")).toContain("shared");
    const attempts = await app.request(`/v1/jobs/${job.id}/attempts`);
    expect((await attempts.json()).attempts).toHaveLength(1);
    const workers = await app.request("/v1/workers");
    expect((await workers.json()).workers.some((row: { id: string }) => row.id === "prog-test")).toBe(true);
  });

  it("KV 可以写、读、列、删", async () => {
    const { app } = await harness();
    const put = await app.request("/v1/kv/demo/item", {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ key: "agent/name", text: "星际尘埃" }),
    });
    expect(put.status).toBe(200);
    const got = await app.request("/v1/kv/demo/item?key=" + encodeURIComponent("agent/name"));
    expect((await got.json()).text).toBe("星际尘埃");
    const listed = await app.request("/v1/kv/demo");
    expect((await listed.json()).items.map((row: { key: string }) => row.key)).toContain("agent/name");
    const removed = await app.request("/v1/kv/demo/item?key=" + encodeURIComponent("agent/name"), { method: "DELETE" });
    expect(removed.status).toBe(200);
    const missing = await app.request("/v1/kv/demo/item?key=" + encodeURIComponent("agent/name"));
    expect(missing.status).toBe(404);
  });

  it("重提一条临时命令", async () => {
    const { app } = await harness();
    const created = await app.request("/v1/jobs", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ shell: "echo 星际尘埃", idempotencyKey: "adhoc-1" }),
    });
    const { job } = await created.json();
    const again = await app.request(`/v1/jobs/${job.id}/resubmit`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ idempotencyKey: "adhoc-2" }),
    });
    expect(again.status).toBe(201);
    const body = await again.json();
    expect(body.job.id).not.toBe(job.id);
    expect(body.job.shell).toBe("echo 星际尘埃");
    expect(body.job.program).toBeNull();
  });
});
