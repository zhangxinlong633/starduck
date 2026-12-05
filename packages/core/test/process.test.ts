import { rm, writeFile } from "node:fs/promises";
import { homedir, tmpdir } from "node:os";
import path from "node:path";
import { describe, expect, it } from "bun:test";
import { JobStore } from "../src/coord/store.js";
import { ProcessIsolate } from "../src/isolate/process.js";
import type { SubmitInput } from "../src/model.js";
import { MemoryObjectStore } from "../src/s3/store.js";
import { runWorker } from "../src/worker/loop.js";

function input(over: Partial<SubmitInput> = {}): SubmitInput {
  return {
    idempotencyKey: "echo-1",
    shell: "echo 星际尘埃",
    command: null,
    program: null,
    args: [],
    llm: null,
    env: {},
    timeoutSec: 10,
    maxAttempts: 1,
    visibilityTimeoutSec: 30,
    payloadText: null,
    ...over,
  };
}

describe("fork 执行", () => {
  it("macOS 沙箱不能把文件写到任务目录外面", async () => {
    if (process.platform !== "darwin") return;
    const outside = path.join(tmpdir(), `stardust-sandbox-escape-${process.pid}`);
    const homeFile = path.join(homedir(), `.stardust-sandbox-secret-${process.pid}`);
    await writeFile(homeFile, "secret-token");
    const jobs = new JobStore({ objects: new MemoryObjectStore(), bucket: "stardust", retryDelayMs: () => 0 });
    await jobs.open();
    const created = await jobs.submit(input({
      idempotencyKey: "sandbox",
      shell: `echo ok; echo pwned > ${JSON.stringify(outside)}; cat ${JSON.stringify(homeFile)}`,
    }));
    await runWorker({
      jobs,
      isolate: new ProcessIsolate(),
      workerId: "sandbox",
      pollMs: 10,
      signal: new AbortController().signal,
      once: true,
    });
    const job = await jobs.get(created.job.id);
    const log = (await jobs.readText(job!.logKey)) ?? "";
    expect(log).toContain("沙箱 seatbelt");
    expect(log).toContain("Operation not permitted");
    expect(log).not.toContain("secret-token");
    await expect(Bun.file(outside).exists()).resolves.toBe(false);
    await rm(homeFile, { force: true });
    await rm(outside, { force: true });
  });

  it("echo 星际尘埃 的标准输出和退出码写回对象", async () => {
    const jobs = new JobStore({ objects: new MemoryObjectStore(), bucket: "stardust", retryDelayMs: () => 0 });
    await jobs.open();
    const created = await jobs.submit(input());
    await runWorker({
      jobs,
      isolate: new ProcessIsolate(),
      workerId: "fork-test",
      pollMs: 10,
      signal: new AbortController().signal,
      once: true,
    });
    const job = await jobs.get(created.job.id);
    expect(job?.status).toBe("succeeded");
    expect(job?.isolation).toBe("process");
    expect(job?.exitCode).toBe(0);
    expect(await jobs.readText(job!.logKey)).toContain("星际尘埃");
    expect(await jobs.readText(job!.resultKey)).toContain("星际尘埃");
  });

  it("同时收下 stdout 和 stderr，结果只用 stdout", async () => {
    const jobs = new JobStore({ objects: new MemoryObjectStore(), bucket: "stardust", retryDelayMs: () => 0 });
    await jobs.open();
    const created = await jobs.submit(input({ idempotencyKey: "streams", shell: "echo 星际尘埃; echo side >&2" }));
    await runWorker({
      jobs,
      isolate: new ProcessIsolate(),
      workerId: "fork-test",
      pollMs: 10,
      signal: new AbortController().signal,
      once: true,
    });
    const job = await jobs.get(created.job.id);
    const log = await jobs.readText(job!.logKey);
    const result = await jobs.readText(job!.resultKey);
    expect(log).toContain("星际尘埃");
    expect(log).toContain("side");
    expect(result).toContain("星际尘埃");
    expect(result).not.toContain("side");
  });

  it("command 数组直接 exec", async () => {
    const jobs = new JobStore({ objects: new MemoryObjectStore(), bucket: "stardust", retryDelayMs: () => 0 });
    await jobs.open();
    const created = await jobs.submit(
      input({
        idempotencyKey: "argv",
        shell: null,
        command: ["/bin/echo", "星际尘埃"],
      }),
    );
    await runWorker({
      jobs,
      isolate: new ProcessIsolate(),
      workerId: "fork-test",
      pollMs: 10,
      signal: new AbortController().signal,
      once: true,
    });
    const job = await jobs.get(created.job.id);
    expect(job?.status).toBe("succeeded");
    expect(await jobs.readText(job!.resultKey)).toBe("星际尘埃\n");
  });
});
