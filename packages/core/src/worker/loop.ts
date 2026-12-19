import { tmpdir } from "node:os";
import path from "node:path";
import { probeS3dfs } from "../boot.js";
import { postCallback } from "../coord/callback.js";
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
  startedAt?: string;
  restarts?: number;
  callbackAllow?: string[];
  memoryMb?: number;
  labels?: string[] | null;
}): Promise<void> {
  const log = opts.log ?? (() => undefined);
  const limit = Math.max(1, opts.concurrency ?? 1);
  let slots = opts.autoscale ? 1 : limit;
  let current: string | null = null;
  let active = 0;
  let lastSide = 0;
  let claimFailures = 0;
  let s3dfsOk: boolean | null = null;
  let s3dfsMs: number | null = null;
  let lastProbe = 0;
  const startedAt = opts.startedAt ?? new Date().toISOString();
  const restarts = opts.restarts ?? 0;
  let usedMb = 0;
  const pending: Promise<void>[] = [];
  const beat = (jobId: string | null) =>
    opts.catalog?.beat(opts.workerId, jobId, {
      claimFailures,
      s3dfsOk,
      s3dfsMs,
      startedAt,
      restarts,
      labels: opts.labels,
    });
  while (!opts.signal.aborted) {
    const now = Date.now();
    if (opts.cron && now - lastSide > 1000) {
      lastSide = now;
      await opts.cron.tick(now, opts.jobs).catch(() => undefined);
      if (opts.retentionSec) await opts.jobs.prune(opts.retentionSec * 1000).catch(() => undefined);
    }
    if (opts.s3Endpoint && now - lastProbe > 30_000) {
      lastProbe = now;
      const probe = await probeS3dfs(opts.s3Endpoint, 2000);
      s3dfsOk = probe.ok;
      s3dfsMs = probe.ms;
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
    await beat(current)?.catch((err: unknown) => {
      log(`心跳失败 ${err instanceof Error ? err.message : ""}`);
    });
    let lease: Awaited<ReturnType<JobStore["claim"]>> | null = null;
    try {
      lease = await opts.jobs.claim(opts.workerId);
    } catch (err: unknown) {
      claimFailures += 1;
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
    const needMb = lease.job.memoryMaxMb ?? 0;
    if (opts.memoryMb && needMb > 0 && usedMb + needMb > opts.memoryMb) {
      await opts.jobs.postpone(lease.job.id, lease.token, 2000);
      await sleep(opts.pollMs, opts.signal);
      continue;
    }
    if (needMb > 0) usedMb += needMb;
    if (opts.autoscale) slots = Math.min(limit, slots + 1);
    current = lease.job.id;
    log(`领取 ${lease.job.id} attempt=${lease.job.attempt} isolation=${opts.isolate.name}`);
    await beat(current)?.catch(() => undefined);
    active += 1;
    const task = executeOne(opts, lease.job, lease.token).finally(() => {
      if (needMb > 0) usedMb -= needMb;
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
    callbackAllow?: string[];
  },
  job: JobRecord,
  token: string,
): Promise<void> {
  const jobs = opts.jobs;
  const id = job.id;
  if (job.lease?.token !== token) return;
  const apiKey = await jobs.secretFor(id);
  if (apiKey) job.llm = { baseUrl: job.llm?.baseUrl ?? null, model: job.llm?.model ?? null, apiKey };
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
    const conflicts = (await prepared?.sync()) ?? [];
    if (conflicts.length > 0) await jobs.rememberConflicts(id, token, conflicts);
    await appendLog(jobs, job.logKey, redact(result.log || text, apiKey));
    await jobs.putText(job.resultKey, result.result.toString("utf8"));
    if (result.exitCode === 0 && !result.timedOut) {
      await jobs.succeed(id, token, { exitCode: result.exitCode, isolation: result.isolation });
      await notify(job, "succeeded", opts.callbackAllow ?? []);
      return;
    }
    const reason = result.timedOut ? "任务超时" : `退出码 ${result.exitCode}`;
    await jobs.fail(id, token, { exitCode: result.exitCode, isolation: result.isolation, error: reason });
    await notify(job, "failed", opts.callbackAllow ?? []);
  } catch (err) {
    if (lost || err instanceof LeaseLost) return;
    const message = err instanceof Error ? err.message : "执行失败";
    try {
      await appendLog(jobs, job.logKey, redact(clip(`${text}\n${message}\n`), apiKey));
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

async function notify(job: JobRecord, status: string, allow: string[]): Promise<void> {
  if (!job.callbackUrl) return;
  await postCallback(job.callbackUrl, { id: job.id, status, caller: job.caller }, allow).catch(() => undefined);
}

function redact(text: string, secret: string | null): string {
  if (!secret || secret.length < 8) return text;
  return text.split(secret).join("••••");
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
