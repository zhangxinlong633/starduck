import { describe, expect, it } from "bun:test";
import { createApp } from "@stardust/core";
import { Catalog, JobStore, MemoryObjectStore } from "@stardust/core";

describe("应用边界", () => {
  it("控制台依赖的概览、程序版本和日志字段都从同一套调度接口出来", async () => {
    const objects = new MemoryObjectStore();
    const jobs = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0 });
    const catalog = new Catalog(objects, "stardust");
    await jobs.open();
    await catalog.publish({
      name: "echoer",
      version: "1.0.0",
      kind: "program",
      runtime: "shell",
      entry: "run.sh",
      bundle: false,
      artifact: Buffer.from("#!/bin/sh\necho hi\n"),
      configPath: "config.json5",
      configText: 'model: { base_url: "https://api.deepseek.com/v1" name: "deepseek-chat" api_key: "YOUR_DEEPSEEK_API_KEY" }\n',
      env: {},
      args: ["dag", "run", "show_time"],
    });
    const app = createApp({
      jobs,
      catalog,
      isolation: "process",
      note: "测试",
      bucket: "stardust",
      endpoint: "memory",
      publicUrl: "http://127.0.0.1:9741",
    });
    const overview = await (await app.request("/v1/overview")).json();
    expect(overview.programs).toBe(1);
    const detail = await (await app.request("/v1/programs/echoer")).json();
    expect(detail.versions.map((row: { version: string }) => row.version)).toContain("1.0.0");
    const submitted = await (await app.request("/v1/jobs", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        idempotencyKey: "boundary",
        program: "echoer",
        args: ["查看上海的天气"],
        llmApiKey: "sk-test-fixture",
      }),
    })).json();
    expect(submitted.job.llm.apiKey).toBeNull();
    expect(submitted.job.args).toEqual(["查看上海的天气"]);
    const log = await (await app.request(`/v1/jobs/${submitted.job.id}/log`)).json();
    expect(log.text).toBe("");
  });
});
