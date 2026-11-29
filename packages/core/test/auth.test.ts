import { describe, expect, it } from "bun:test";
import { createApp } from "../src/api/server.js";
import { Catalog } from "../src/coord/catalog.js";
import { JobStore } from "../src/coord/store.js";
import { MemoryObjectStore } from "../src/s3/store.js";

async function harness(token = "") {
  const objects = new MemoryObjectStore();
  const jobs = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0 });
  const catalog = new Catalog(objects, "stardust");
  await jobs.open();
  return createApp({
    jobs,
    catalog,
    isolation: "process",
    note: "测试",
    bucket: "stardust",
    endpoint: "memory",
    publicUrl: "http://127.0.0.1:9741",
    token,
  });
}

describe("可选令牌", () => {
  it("令牌为空时不签名也能提交", async () => {
    const app = await harness("");
    const health = await app.request("/health");
    expect((await health.json()).auth).toBe(false);
    const res = await app.request("/v1/jobs", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ idempotencyKey: "open", shell: "echo 星际尘埃" }),
    });
    expect(res.status).toBe(201);
  });

  it("设置令牌后，健康检查仍开放，其它路径要 Bearer 或 x-stardust-token", async () => {
    const app = await harness("local-token");
    expect((await (await app.request("/health")).json()).auth).toBe(true);
    const denied = await app.request("/v1/jobs");
    expect(denied.status).toBe(401);
    const bearer = await app.request("/v1/jobs", { headers: { authorization: "Bearer local-token" } });
    expect(bearer.status).toBe(200);
    const header = await app.request("/v1/jobs", { headers: { "x-stardust-token": "local-token" } });
    expect(header.status).toBe(200);
    const wrong = await app.request("/v1/jobs", { headers: { authorization: "Bearer other" } });
    expect(wrong.status).toBe(401);
  });
});
