import { loadConfig, type Config } from "./config.js";
import { Catalog } from "./coord/catalog.js";
import { JobStore } from "./coord/store.js";
import { CronStore } from "./coord/cron.js";
import { ChordQueue } from "./queue/chord.js";
import { seedNeoProgram } from "./sample/neo.js";
import { S3ObjectStore } from "./s3/client.js";
import { startFixture } from "./s3/fixture.js";
import type { ObjectStore } from "./s3/store.js";

export type Connected = {
  cfg: Config;
  jobs: JobStore;
  catalog: Catalog;
  cron: CronStore;
  endpoint: string;
  fallback: boolean;
};

export async function openRuntime(env: NodeJS.ProcessEnv = process.env): Promise<Connected> {
  const cfg = loadConfig(env);
  const connected = await connectStore(cfg, env);
  let queue: ChordQueue | undefined;
  if (cfg.queuePeers.length > 0) {
    queue = new ChordQueue(cfg.queuePeers, cfg.nodeId);
    if (cfg.queueListen) await queue.listen(cfg.queuePort, cfg.queueHost);
  }
  const jobs = new JobStore({
    objects: connected.store,
    bucket: cfg.bucket,
    queue,
    quota: cfg.quota,
    ratePerMin: cfg.ratePerMin,
    labels: cfg.labels,
  });
  const catalog = new Catalog(connected.store, cfg.bucket);
  const cron = new CronStore(connected.store, cfg.bucket);
  await jobs.open();
  if (cfg.queueListen) {
    const restored = await jobs.restoreQueue();
    if (restored > 0) console.log(`从 s3dfs 恢复了 ${restored} 个队列任务`);
  }
  return { cfg, jobs, catalog, cron, endpoint: connected.endpoint, fallback: connected.fallback };
}

export async function seedSample(catalog: Catalog, log: (line: string) => void = console.error): Promise<void> {
  try {
    const seeded = await seedNeoProgram(catalog);
    if (seeded) log("已登记示例程序 bin/neo（NeoAgent，默认 dag run show_time）");
  } catch (err) {
    log(`示例程序 neo 没有登记：${err instanceof Error ? err.message : err}`);
  }
}

export async function connectStore(cfg: Config, env: NodeJS.ProcessEnv = process.env): Promise<{ store: ObjectStore; endpoint: string; fallback: boolean }> {
  const client = (endpoint: string) =>
    new S3ObjectStore({
      endpoint,
      accessKey: cfg.accessKey,
      secretKey: cfg.secretKey,
      region: cfg.region,
    });
  if (await reachable(cfg.endpoint)) return { store: client(cfg.endpoint), endpoint: cfg.endpoint, fallback: false };
  if (env.STARDUST_REQUIRE_S3DFS === "1") throw new Error(`连不上 s3dfs：${cfg.endpoint}`);
  const fixture = await startFixture({
    accessKey: cfg.accessKey,
    secretKey: cfg.secretKey,
    region: cfg.region,
  });
  return { store: client(fixture.url), endpoint: fixture.url, fallback: true };
}

async function reachable(endpoint: string): Promise<boolean> {
  try {
    await fetch(`${endpoint}/_s3dfs/health`, { signal: AbortSignal.timeout(1500) });
    return true;
  } catch {
    return false;
  }
}
