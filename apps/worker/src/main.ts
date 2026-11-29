import { openRuntime, ProcessIsolate, runWorker, seedSample } from "@stardust/core";

const opened = await openRuntime();
if (process.env.STARDUST_SEED === "1") await seedSample(opened.catalog, console.log);
const isolate = new ProcessIsolate();
const controller = new AbortController();
const stop = () => {
  controller.abort();
  setTimeout(() => process.exit(0), 50).unref();
};
process.on("SIGINT", stop);
process.on("SIGTERM", stop);
console.log(`worker ${opened.cfg.workerId}  轮询 ${opened.cfg.pollMs}ms  s3dfs=${opened.endpoint}`);
if (opened.fallback) console.log("连不上 s3dfs，worker 使用本进程里的临时 API。和 pnpm dev 一起跑时请用 dev 起的那一个。");
await runWorker({
  jobs: opened.jobs,
  catalog: opened.catalog,
  isolate,
  workerId: opened.cfg.workerId,
  pollMs: opened.cfg.pollMs,
  signal: controller.signal,
  log: (line) => console.log(line),
  cacheRoot: opened.cfg.cacheDir,
  s3Endpoint: opened.endpoint,
  bucket: opened.cfg.bucket,
  kvUrl: `${opened.cfg.publicUrl}/v1/kv`,
});
