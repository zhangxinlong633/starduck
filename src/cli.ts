import { serve } from "@hono/node-server";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { createApp } from "./api/server.js";
import { loadConfig, type Config } from "./config.js";
import { Catalog } from "./coord/catalog.js";
import { JobStore } from "./coord/store.js";
import { ProcessIsolate } from "./isolate/process.js";
import { seedNeoProgram } from "./sample/neo.js";
import { S3ObjectStore } from "./s3/client.js";
import { startFixture } from "./s3/fixture.js";
import type { ObjectStore } from "./s3/store.js";
import { startMcpHttp } from "./mcp/http.js";
import { createStardustMcpServer } from "./mcp/server.js";
import { runWorker } from "./worker/loop.js";

const command = process.argv[2] ?? "dev";

if (command === "submit") {
  await submitCli(process.argv.slice(3));
} else if (command === "mcp") {
  await bootMcp();
} else if (command === "api" || command === "worker" || command === "dev") {
  await boot(command);
} else {
  console.error("用法: stardust dev | api | worker | mcp | submit --shell <命令> --idempotency-key <键>");
  process.exit(1);
}

async function boot(mode: "api" | "worker" | "dev"): Promise<void> {
  const cfg = loadConfig();
  const connected = await connectStore(cfg);
  const jobs = new JobStore({ objects: connected.store, bucket: cfg.bucket });
  const catalog = new Catalog(connected.store, cfg.bucket);
  await jobs.open();
  try {
    const seeded = await seedNeoProgram(catalog);
    if (seeded) console.log("已登记示例程序 bin/neo（NeoAgent，默认 dag run show_time）");
  } catch (err) {
    console.log(`示例程序 neo 没有登记：${err instanceof Error ? err.message : err}`);
  }
  const isolate = new ProcessIsolate();
  const note = "每个任务 fork 一个进程。";
  console.log(`星际尘埃  bucket=${cfg.bucket}  s3dfs=${connected.endpoint}`);
  if (connected.fallback) {
    console.log(`连不上 ${cfg.endpoint}。已在本机起了同协议的临时 API，只供演示。指到正在跑的 s3dfs 后会直接用它。`);
  }
  console.log(note);

  const controller = new AbortController();
  const stop = () => {
    controller.abort();
    setTimeout(() => process.exit(0), 50).unref();
  };
  process.on("SIGINT", stop);
  process.on("SIGTERM", stop);

  if (mode === "api" || mode === "dev") {
    const app = createApp({
      jobs,
      catalog,
      isolation: isolate.name,
      note,
      bucket: cfg.bucket,
      endpoint: connected.endpoint,
      publicUrl: cfg.publicUrl,
    });
    serve({ fetch: app.fetch, port: cfg.port, hostname: cfg.host }, (info) => {
      console.log(`接口 http://${info.address === "0.0.0.0" ? "127.0.0.1" : info.address}:${info.port}`);
    });
  }

  if (mode === "worker" || mode === "dev") {
    console.log(`worker ${cfg.workerId}  轮询 ${cfg.pollMs}ms`);
    await runWorker({
      jobs,
      catalog,
      isolate,
      workerId: cfg.workerId,
      pollMs: cfg.pollMs,
      signal: controller.signal,
      log: (line) => console.log(line),
      cacheRoot: cfg.cacheDir,
      s3Endpoint: connected.endpoint,
      bucket: cfg.bucket,
      kvUrl: `${cfg.publicUrl}/v1/kv`,
    });
  } else {
    await new Promise<void>((resolve) => {
      controller.signal.addEventListener("abort", () => resolve(), { once: true });
    });
  }
}

async function bootMcp(): Promise<void> {
  const cfg = loadConfig();
  const connected = await connectStore(cfg);
  const jobs = new JobStore({ objects: connected.store, bucket: cfg.bucket });
  const catalog = new Catalog(connected.store, cfg.bucket);
  await jobs.open();
  try {
    const seeded = await seedNeoProgram(catalog);
    if (seeded) console.error("已登记示例程序 bin/neo");
  } catch (err) {
    console.error(`示例程序 neo 没有登记：${err instanceof Error ? err.message : err}`);
  }
  if (cfg.mcpTransport === "http") {
    const running = await startMcpHttp({
      jobs,
      catalog,
      host: cfg.mcpHost,
      port: cfg.mcpPort,
      token: cfg.mcpToken,
    });
    console.error(`星际尘埃 MCP http://${cfg.mcpHost}:${running.port}/mcp`);
    return;
  }
  const server = createStardustMcpServer(jobs, catalog);
  await server.connect(new StdioServerTransport());
}

async function connectStore(cfg: Config): Promise<{ store: ObjectStore; endpoint: string; fallback: boolean }> {
  const client = () =>
    new S3ObjectStore({
      endpoint: cfg.endpoint,
      accessKey: cfg.accessKey,
      secretKey: cfg.secretKey,
      region: cfg.region,
    });
  if (await reachable(cfg.endpoint)) {
    return { store: client(), endpoint: cfg.endpoint, fallback: false };
  }
  if (process.env.STARDUST_REQUIRE_S3DFS === "1") {
    throw new Error(`连不上 s3dfs：${cfg.endpoint}`);
  }
  const fixture = await startFixture({
    accessKey: cfg.accessKey,
    secretKey: cfg.secretKey,
    region: cfg.region,
  });
  return {
    store: new S3ObjectStore({
      endpoint: fixture.url,
      accessKey: cfg.accessKey,
      secretKey: cfg.secretKey,
      region: cfg.region,
    }),
    endpoint: fixture.url,
    fallback: true,
  };
}

async function reachable(endpoint: string): Promise<boolean> {
  try {
    await fetch(`${endpoint}/_s3dfs/health`, { signal: AbortSignal.timeout(1500) });
    return true;
  } catch {
    return false;
  }
}

async function submitCli(argv: string[]): Promise<void> {
  const cfg = loadConfig();
  let shell: string | undefined;
  let key: string | undefined;
  for (let i = 0; i < argv.length; i += 1) {
    const flag = argv[i];
    const value = argv[i + 1];
    if (flag === "--shell" && value) {
      shell = value;
      i += 1;
    } else if (flag === "--idempotency-key" && value) {
      key = value;
      i += 1;
    }
  }
  if (!shell || !key) {
    console.error("用法: stardust submit --shell <命令> --idempotency-key <键>");
    process.exit(1);
  }
  const res = await fetch(`http://127.0.0.1:${cfg.port}/v1/jobs`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ shell, idempotencyKey: key }),
  });
  const text = await res.text();
  console.log(text);
  if (!res.ok) process.exit(1);
}
