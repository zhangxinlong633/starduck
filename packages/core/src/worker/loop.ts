import { tmpdir } from "node:os";
import path from "node:path";
import { LeaseLost } from "../errors.js";
import type { Catalog } from "../coord/catalog.js";
import type { JobStore } from "../coord/store.js";
import type { JobRecord } from "../model.js";
import type { Isolate } from "../isolate/types.js";
import { prepareRun } from "./prepare.js";

const LOG_LIMIT = 256_000;

export async function runWorker(opts: {
  jobs: JobStore;
  isolate: Isolate;
  workerId: string;
  pollMs: number;
  signal: AbortSignal;
  log?: (line: string) => void;
  once?: boolean;
  catalog?: Catalog;
  cacheRoot?: string;
  s3Endpoint?: string;
  bucket?: string;
  kvUrl?: string;
  concurrency?: number;
  autoscale?: boolean;
  retentionSec?: number;
  cron?: { tick(now: number, jobs: JobStore): Promise<number> };
}): Promise<void> {
  const log = opts.log ?? (() => undefined);
  const limit = Math.max(1, opts.concurrency ?? 1);
  let slots = opts.autoscale ? 1 : limit;
  let current: string | null = null;
  let active = 0;
  let lastSide = 0;
  const pending: Promise<void>[] = [];
  while (!opts.signal.aborted) {
    const now = Date.now();
    if (opts.cron && now - lastSide > 1000) {
      lastSide = now;
      await opts.cron.tick(now, opts.jobs).catch(() => undefined);
      if (opts.retentionSec) await opts.jobs.prune(opts.retentionSec * 1000).catch(() => undefined);
    }
    if (await opts.jobs.draining(opts.workerId)) {
      if (active > 0) await Promise.race(pending);
      else await sleep(opts.pollMs, opts.signal);
      continue;
    }
    if (active >= slots) {
      await Promise.race(pending);
      continue;
    }
    await opts.catalog?.beat(opts.workerId, current).catch((err: unknown) => {
      log(`心跳失败 ${err instanceof Error ? err.message : ""}`);
    });
    let lease: Awaited<ReturnType<JobStore["claim"]>> | null = null;
    try {
      lease = await opts.jobs.claim(opts.workerId);
    } catch (err: unknown) {
      log(`领取失败 ${err instanceof Error ? err.message : ""}`);
      if (opts.once) throw err;
      await sleep(opts.pollMs, opts.signal);
      continue;
    }
    if (!lease) {
      if (opts.autoscale) slots = Math.max(1, slots - 1);
      if (opts.once && active === 0) return;
      if (active > 0) {
        await Promise.race(pending);
        continue;
      }
      await sleep(opts.pollMs, opts.signal);
      continue;
    }
    if (opts.autoscale) slots = Math.min(limit, slots + 1);
    current = lease.job.id;
    log(`领取 ${lease.job.id} attempt=${lease.job.attempt} isolation=${opts.isolate.name}`);
    await opts.catalog?.beat(opts.workerId, current).catch(() => undefined);
    active += 1;
    const task = executeOne(opts, lease.job, lease.token).finally(() => {
      active -= 1;
      const index = pending.indexOf(task);
      if (index >= 0) pending.splice(index, 1);
      if (current === lease.job.id) current = null;
    });
    pending.push(task);
    if (opts.once) {
      await task;
      return;
    }
  }
  await Promise.all(pending);
}

async function executeOne(
  opts: {
    jobs: JobStore;
    isolate: Isolate;
    catalog?: Catalog;
    cacheRoot?: string;
    s3Endpoint?: string;
    bucket?: string;
    kvUrl?: string;
  },
  job: JobRecord,
  token: string,
): Promise<void> {
  const jobs = opts.jobs;
  const id = job.id;
  if (job.lease?.token !== token) return;
  const payload = job.payloadKey ? Buffer.from((await jobs.readText(job.payloadKey)) ?? "") : null;
  const ac = new AbortController();
  let lost = false;
  const interval = Math.max(200, Math.floor((job.visibilityTimeoutSec * 1000) / 3));
  const timer = setInterval(() => {
    void jobs.heartbeat(id, token).catch((err: unknown) => {
      if (err instanceof LeaseLost) {
        lost = true;
        ac.abort();
      }
    });
  }, interval);
  timer.unref();
  let text = "";
  let prepared: Awaited<ReturnType<typeof prepareRun>> | null = null;
  try {
    if (opts.catalog) {
      prepared = await prepareRun({
        catalog: opts.catalog,
        job,
        cacheRoot: opts.cacheRoot || path.join(tmpdir(), "stardust-cache"),
        s3Endpoint: opts.s3Endpoint ?? "",
        bucket: opts.bucket ?? "",
        kvUrl: opts.kvUrl ?? "",
      });
    }
    const result = await opts.isolate.run({
      job,
      payload,
      signal: ac.signal,
      onLog: (chunk) => {
        text = clip(text + chunk);
      },
      shell: prepared ? prepared.shell : undefined,
      command: prepared ? prepared.command : undefined,
      extraEnv: prepared?.env,
      workspace: prepared?.workspace,
    });
    if (lost) return;
    await prepared?.sync();
    await appendLog(jobs, job.logKey, result.log || text);
    await jobs.putText(job.resultKey, result.result.toString("utf8"));
    if (result.exitCode === 0 && !result.timedOut) {
      await jobs.succeed(id, token, { exitCode: result.exitCode, isolation: result.isolation });
      await notify(job, "succeeded");
      return;
    }
    const reason = result.timedOut ? "任务超时" : `退出码 ${result.exitCode}`;
    await jobs.fail(id, token, { exitCode: result.exitCode, isolation: result.isolation, error: reason });
    await notify(job, "failed");
  } catch (err) {
    if (lost || err instanceof LeaseLost) return;
    const message = err instanceof Error ? err.message : "执行失败";
    try {
      await appendLog(jobs, job.logKey, clip(`${text}\n${message}\n`));
      await jobs.fail(id, token, { exitCode: null, isolation: opts.isolate.name, error: message });
    } catch (nested) {
      if (nested instanceof LeaseLost) return;
      throw nested;
    }
  } finally {
    clearInterval(timer);
    await prepared?.cleanup();
  }
}

async function notify(job: JobRecord, status: string): Promise<void> {
  if (!job.callbackUrl) return;
  await fetch(job.callbackUrl, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ id: job.id, status, caller: job.caller }),
    signal: AbortSignal.timeout(3000),
  }).catch(() => undefined);
}

async function appendLog(jobs: JobStore, key: string, chunk: string): Promise<void> {
  const prev = (await jobs.readText(key)) ?? "";
  const text = !prev ? chunk : !chunk ? prev : `${prev}${prev.endsWith("\n") ? "" : "\n"}${chunk}`;
  await jobs.putText(key, clip(text));
}

function clip(text: string): string {
  if (text.length <= LOG_LIMIT) return text;
  return `${text.slice(0, LOG_LIMIT)}\n…日志被截断\n`;
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, ms);
    signal.addEventListener(
      "abort",
      () => {
        clearTimeout(timer);
        resolve();
      },
      { once: true },
    );
  });
}
