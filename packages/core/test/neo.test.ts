import os from "node:os";
import path from "node:path";
import { describe, expect, it } from "bun:test";
import { Catalog } from "../src/coord/catalog.js";
import { JobStore } from "../src/coord/store.js";
import { ProcessIsolate } from "../src/isolate/process.js";
import { MemoryObjectStore } from "../src/s3/store.js";
import { seedNeoProgram } from "../src/sample/neo.js";
import { runWorker } from "../src/worker/loop.js";

describe("示例程序 neo", () => {
  it("登记 NeoAgent，离线跑 dag run show_time，并把运行记录写回 data/neo", async () => {
    const objects = new MemoryObjectStore();
    const jobs = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0 });
    const catalog = new Catalog(objects, "stardust");
    await jobs.open();
    const seeded = await seedNeoProgram(catalog, path.resolve("."));
    expect(seeded).toBe(true);
    const found = await catalog.getProgram("neo");
    expect(found?.release.kind).toBe("agent");
    expect(found?.release.runtime).toBe("shell");
    expect(found?.release.args).toEqual(["dag", "run", "show_time"]);
    expect(await catalog.readConfig("neo", found!.release.version)).toContain("dag_directory");

    const created = await jobs.submit({
      idempotencyKey: "neo-show-time",
      shell: null,
      command: null,
      program: { name: "neo", version: null },
      args: [],
      llm: null,
      env: {},
      timeoutSec: 180,
      maxAttempts: 1,
      visibilityTimeoutSec: 180,
      payloadText: null,
    });
    await runWorker({
      jobs,
      catalog,
      isolate: new ProcessIsolate(),
      workerId: "neo-test",
      pollMs: 10,
      signal: new AbortController().signal,
      once: true,
      cacheRoot: path.join(os.tmpdir(), `stardust-neo-${process.pid}`),
      s3Endpoint: "memory",
      bucket: "stardust",
      kvUrl: "http://127.0.0.1:9741/v1/kv",
    });
    const job = await jobs.get(created.job.id);
    expect(job?.status).toBe("succeeded");
    expect(job?.isolation).toBe("process");
    const result = await jobs.readText(job!.resultKey);
    expect(result).toMatch(/\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z/);
    const log = await catalog.getData("data/neo/runs.log");
    expect(log?.toString("utf8")).toContain("dag run show_time");
  }, 180_000);
});
