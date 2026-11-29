import { mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { describe, expect, it } from "bun:test";
import { createApp } from "../src/api/server.js";
import { Catalog } from "../src/coord/catalog.js";
import { JobStore } from "../src/coord/store.js";
import { ProcessIsolate } from "../src/isolate/process.js";
import { applyLlmOverride, isPlaceholderApiKey, loadNeoConfigText, overlayLocalNeoConfig, readModelFields } from "../src/neo/llm.js";
import { MemoryObjectStore } from "../src/s3/store.js";
import { runWorker } from "../src/worker/loop.js";

const BASE = `{
  model: {
    provider: "deepseek",
    base_url: "https://api.deepseek.com/v1",
    name: "deepseek-chat",
    api_key: "YOUR_DEEPSEEK_API_KEY",
  },
  memory: { path: "__DATA__/MEMORY.md" },
}`;

describe("Neo 配置合并", () => {
  it("示例配置默认是 DeepSeek，占位密钥不是有效密钥", async () => {
    const example = await readFile("examples/neo/stardust.json5", "utf8");
    const model = readModelFields(example);
    expect(model.baseUrl).toBe("https://api.deepseek.com/v1");
    expect(model.name).toBe("deepseek-chat");
    expect(isPlaceholderApiKey(model.apiKey)).toBe(true);
    expect(example).not.toMatch(/sk-[a-zA-Z0-9]{8,}/);
  });

  it("任务覆盖地址和密钥，占位符不会盖掉已有密钥", () => {
    const merged = applyLlmOverride(BASE, {
      baseUrl: "https://api.example.test/v1",
      model: "demo-model",
      apiKey: "sk-test-fixture",
    }, "/data/neo");
    expect(merged.text).toContain("https://api.example.test/v1");
    expect(merged.text).toContain("demo-model");
    expect(merged.text).toContain("sk-test-fixture");
    expect(merged.text).toContain("/data/neo/MEMORY.md");
    expect(merged.apiKey).toBe("sk-test-fixture");
    expect(merged.model).toBe("demo-model");

    const kept = applyLlmOverride(merged.text, {
      baseUrl: null,
      model: null,
      apiKey: "YOUR_OPENROUTER_API_KEY",
    });
    expect(readModelFields(kept.text).apiKey).toBe("sk-test-fixture");
    expect(kept.apiKey).toBe("sk-test-fixture");

    const placeholderOnly = applyLlmOverride(BASE, null);
    expect(placeholderOnly.apiKey).toBeNull();
    expect(isPlaceholderApiKey("YOUR_DEEPSEEK_API_KEY")).toBe(true);
    expect(isPlaceholderApiKey("sk-test-fixture")).toBe(false);
  });

  it("本机 config.json5 只覆盖模型和能力，示例文件本身不变", async () => {
    const example = await readFile("examples/neo/stardust.json5", "utf8");
    const local = `{
      model: { provider: "deepseek", base_url: "https://api.deepseek.com/v1", name: "deepseek-chat", api_key: "sk-test-fixture" },
      capability_matrix: { enabled: true, http_fetch_enabled: true, directory: "capabilities" },
      memory: { path: "SHOULD_NOT_REPLACE" },
    }`;
    const overlaid = overlayLocalNeoConfig(example, local);
    expect(readModelFields(overlaid).apiKey).toBe("sk-test-fixture");
    expect(overlaid).toContain("http_fetch_enabled");
    expect(overlaid).toContain("__DATA__/MEMORY.md");
    expect(overlaid).not.toContain("SHOULD_NOT_REPLACE");

    const dir = await mkdtemp(path.join(tmpdir(), "neo-src-"));
    await mkdir(path.join(dir, "config"));
    await writeFile(path.join(dir, "config/config.json5"), local);
    const loaded = await loadNeoConfigText(process.cwd(), { NEO_SRC: dir });
    expect(loaded.fromLocal).toBe(true);
    expect(readModelFields(loaded.text).baseUrl).toBe("https://api.deepseek.com/v1");
    const disk = await readFile("examples/neo/stardust.json5", "utf8");
    expect(disk).not.toContain("sk-test-fixture");
  });

  it("提交后的覆盖写进运行时配置，接口响应里没有密钥", async () => {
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
    const published = await app.request("/v1/programs/neo", {
      method: "PUT",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        version: "1.0.0",
        kind: "agent",
        runtime: "shell",
        entry: "run.sh",
        artifactText: "#!/bin/sh\ncat \"$NEO_CONFIG\"\necho\necho KEY:${NEO_API_KEY:-unset}\n",
        configText: BASE,
      }),
    });
    expect(published.status).toBe(201);
    const created = await app.request("/v1/jobs", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        program: "neo",
        idempotencyKey: "llm-1",
        args: ["查看上海的天气"],
        llmBaseUrl: "https://api.example.test/v1",
        llmModel: "demo-model",
        llmApiKey: "sk-test-fixture",
        maxAttempts: 1,
      }),
    });
    expect(created.status).toBe(201);
    const posted = await created.json();
    expect(posted.job.llm.apiKey).toBeNull();
    expect(posted.job.args).toEqual(["查看上海的天气"]);
    expect(JSON.stringify(posted)).not.toContain("sk-test-fixture");
    await runWorker({
      jobs,
      catalog,
      isolate: new ProcessIsolate(),
      workerId: "llm-test",
      pollMs: 10,
      signal: new AbortController().signal,
      once: true,
      cacheRoot: path.join(tmpdir(), `stardust-llm-${process.pid}`),
      s3Endpoint: "memory",
      bucket: "stardust",
      kvUrl: "http://127.0.0.1:9741/v1/kv",
    });
    const stored = await jobs.get(posted.job.id);
    expect(stored?.status).toBe("succeeded");
    const result = await jobs.readText(stored!.resultKey);
    expect(result).toContain("https://api.example.test/v1");
    expect(result).toContain("demo-model");
    expect(result).toContain("sk-test-fixture");
    expect(result).toContain("KEY:sk-test-fixture");
    const again = await app.request(`/v1/jobs/${posted.job.id}`);
    expect(JSON.stringify(await again.json())).not.toContain("sk-test-fixture");
  });
});
