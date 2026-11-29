import { spawn, spawnSync } from "node:child_process";
import { afterAll, describe, expect, it } from "bun:test";

const build = spawnSync("pnpm", ["--filter", "@stardust/api", "build"], { stdio: "inherit" });
if (build.status !== 0) throw new Error("Nest 编译失败");

const child = spawn("bun", ["apps/api/dist/main.js"], {
  env: {
    ...process.env,
    STARDUST_TOKEN: "nest-token",
    STARDUST_SKIP_SEED: "1",
    STARDUST_BUCKET: "stardust-nest",
    STARDUST_API_PORT: "9755",
  },
  stdio: "inherit",
});

async function ready(): Promise<void> {
  for (let i = 0; i < 40; i += 1) {
    try {
      const res = await fetch("http://127.0.0.1:9755/health");
      if (res.ok) return;
    } catch {
      await new Promise((resolve) => setTimeout(resolve, 100));
    }
  }
  throw new Error("Nest 没有在 9755 起来");
}

describe("Nest API", () => {
  it("健康检查保持开放，/v1 在设置令牌后要带 Bearer", async () => {
    await ready();
    const health = await fetch("http://127.0.0.1:9755/health");
    expect(health.status).toBe(200);
    expect((await health.json()).auth).toBe(true);
    const denied = await fetch("http://127.0.0.1:9755/v1/overview");
    expect(denied.status).toBe(401);
    const allowed = await fetch("http://127.0.0.1:9755/v1/overview", { headers: { authorization: "Bearer nest-token" } });
    expect(allowed.status).toBe(200);
    const created = await fetch("http://127.0.0.1:9755/v1/jobs", {
      method: "POST",
      headers: { authorization: "Bearer nest-token", "content-type": "application/json" },
      body: JSON.stringify({ idempotencyKey: "nest-1", shell: "echo 星际尘埃" }),
    });
    expect(created.status).toBe(201);
  });
});

afterAll(() => {
  child.kill("SIGTERM");
});
