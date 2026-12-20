import { openRuntime, ProcessIsolate, runWorker, seedSample, WorkerIdConflict } from "@stardust/core";

const opened = await openRuntime();
if (opened.nodeAuth && !opened.signer) {
  console.error("开启了节点认证（STARDUST_NODE_CA），工人还要配 STARDUST_NODE_KEY_FILE");
  process.exit(2);
}
if (process.env.STARDUST_SEED === "1") await seedSample(opened.catalog, console.log);
const isolate = new ProcessIsolate();
const controller = new AbortController();
const startedAt = new Date(opened.clock.now()).toISOString();
const previous = await opened.catalog.worker(opened.cfg.workerId).catch(() => null);
const restarts = previous && previous.pid !== process.pid ? (previous.restarts ?? 0) + 1 : (previous?.restarts ?? 0);
const snapshot = setInterval(() => {
  void opened.jobs.persistQueue().catch((err: unknown) => {
    console.error(`队列快照失败 ${err instanceof Error ? err.message : err}`);
  });
}, 5000);
snapshot.unref();
let stopping = false;
const stop = () => {
  if (stopping) return;
  stopping = true;
  clearInterval(snapshot);
  controller.abort();
  setTimeout(() => {
    void opened.jobs.persistQueue().finally(() => process.exit(0));
  }, 200);
};
process.on("SIGINT", stop);
process.on("SIGTERM", stop);
console.log(`worker ${opened.cfg.workerId}  轮询 ${opened.cfg.pollMs}ms  s3dfs=${opened.endpoint}`);
if (opened.fallback) console.log("连不上 s3dfs，worker 使用本进程里的临时 API。和 pnpm dev 一起跑时请用 dev 起的那一个。");
try {
  await runWorker({
    jobs: opened.jobs,
    catalog: opened.catalog,
    clock: opened.clock,
    isolate,
    workerId: opened.cfg.workerId,
    pollMs: opened.cfg.pollMs,
    concurrency: opened.cfg.concurrency,
    autoscale: opened.cfg.autoscale,
    retentionSec: opened.cfg.retentionSec,
    cron: opened.cron,
    startedAt,
    restarts,
    callbackAllow: opened.cfg.callbackAllow,
    memoryMb: opened.cfg.memoryMb,
    signal: controller.signal,
    log: (line) => console.log(line),
    cacheRoot: opened.cfg.cacheDir,
    s3Endpoint: opened.endpoint,
    bucket: opened.cfg.bucket,
    kvUrl: `${opened.cfg.publicUrl}/v1/kv`,
    labels: opened.cfg.labels,
    signer: opened.signer,
  });
} catch (err) {
  if (!(err instanceof WorkerIdConflict)) throw err;
  console.error(err.message);
  clearInterval(snapshot);
  process.exit(2);
}
