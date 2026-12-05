import { spawn, spawnSync } from "node:child_process";
import { startFixture } from "../packages/core/src/s3/fixture.ts";

const built = spawnSync("pnpm", ["--filter", "@stardust/api", "build"], { stdio: "inherit" });
if (built.status !== 0) process.exit(built.status ?? 1);

const endpoint = (process.env.S3DFS_API_URL ?? "http://127.0.0.1:9000").replace(/\/$/, "");
const env = { ...process.env, STARDUST_API_PORT: process.env.STARDUST_API_PORT ?? "9740" };
env.STARDUST_PUBLIC_URL = process.env.STARDUST_PUBLIC_URL || "http://127.0.0.1:9741";
env.STARDUST_API_URL = `http://127.0.0.1:${env.STARDUST_API_PORT}`;

let fixture;
if (process.env.STARDUST_REQUIRE_S3DFS === "1") {
  env.S3DFS_API_URL = endpoint;
} else {
  const up = await reachable(endpoint);
  if (up) {
    env.S3DFS_API_URL = endpoint;
  } else {
    fixture = await startFixture({
      accessKey: process.env.S3DFS_ACCESS_KEY ?? "",
      secretKey: process.env.S3DFS_SECRET_KEY ?? "",
      region: process.env.S3DFS_REGION ?? "us-east-1",
    });
    env.S3DFS_API_URL = fixture.url;
    env.STARDUST_EPHEMERAL = "1";
    console.log(`连不上 ${endpoint}。已在本机起了同协议的临时 API ${fixture.url}，只供演示。`);
  }
}

const children = [
  spawn("bun", ["apps/api/dist/main.js"], { env, stdio: "inherit" }),
  spawn("bun", ["apps/worker/src/main.ts"], { env, stdio: "inherit" }),
  spawn("pnpm", ["--filter", "@stardust/web", "dev"], { env, stdio: "inherit" }),
];

const stop = () => {
  for (const child of children) child.kill("SIGTERM");
  void fixture?.close();
};
process.on("SIGINT", stop);
process.on("SIGTERM", stop);
const code = await Promise.race(children.map((child) => new Promise((resolve) => child.on("exit", (status) => resolve(status ?? 1)))));
stop();
process.exit(code || 0);

async function reachable(url) {
  try {
    await fetch(`${url}/_s3dfs/health`, { signal: AbortSignal.timeout(1500) });
    return true;
  } catch {
    return false;
  }
}
