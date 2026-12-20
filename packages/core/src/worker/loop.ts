import { randomUUID } from "node:crypto";
import { hostname, tmpdir } from "node:os";
import path from "node:path";
import { probeS3dfs } from "../boot.js";
import { postCallback } from "../coord/callback.js";
import { LeaseLost, WorkerIdConflict } from "../errors.js";
import type { Catalog } from "../coord/catalog.js";
import type { ServerClock } from "../coord/clock.js";
import type { JobStore } from "../coord/store.js";
import type { NodeSigner } from "../coord/node-auth.js";
import type { JobRecord } from "../model.js";
import type { Isolate } from "../isolate/types.js";
import { prepareRun } from "./prepare.js";

const LOG_LIMIT = 256_000;
const BEAT_MS = 10_000;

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
  /** 心跳间隔，和领取分开；槽位全满时照常写。 */
  beatMs?: number;
  clock?: ServerClock;
  instance?: string;
  /** 开启节点认证时：没有有效凭证就不领取。 */
  signer?: NodeSigner;
}): Promise<void> {
  const log = opts.log ?? (() => undefined);
  const limit = Math.max(1, opts.concurrency ?? 1);
  let slots = opts.autoscale ? 1 : limit;
  const running = new Set<string>();
  let lastSide = 0;
  let claimFailures = 0;
  let s3dfsOk: boolean | null = null;
  let s3dfsMs: number | null = null;
  let lastProbe = 0;
  const startedAt = opts.startedAt ?? new Date(opts.clock?.now() ?? Date.now()).toISOString();
  const restarts = opts.restarts ?? 0;
  const instance = opts.instance ?? randomUUID();
  const beatMs = Math.max(20, opts.beatMs ?? BEAT_MS);
  let usedMb = 0;
  const pending: Promise<void>[] = [];
  const stop = new AbortController();
  const onAbort = () => stop.abort();
  opts.signal.addEventListener("abort", onAbort, { once: true });
  if (opts.signal.aborted) stop.abort();
  let conflict: WorkerIdConflict | null = null;
  let takeover = true;
  let refused: string | null = null;
  const beat = async () => {
    await opts.signer?.refresh().catch(() => undefined);
    return opts.catalog?.beat(opts.workerId, running.values().next().value ?? null, {
      claimFailures,
      s3dfsOk,
      s3dfsMs,
      startedAt,
      restarts,
      labels: opts.labels,
      instance,
      active: running.size,
      slots,
      intervalMs: beatMs,
      skewMs: opts.clock?.skewMs ?? 0,
      takeover,
    });
  };
  let beating: Promise<void> | null = null;
  const beatNow = (): Promise<void> => {
    if (beating) return beating;
    beating = Promise.resolve(beat())
      .then(() => undefined)
      .catch((err: unknown) => {
        if (err instanceof WorkerIdConflict) {
          conflict = err;
          log(err.message);
          stop.abort();
          return;
        }
        log(`心跳失败 ${err instanceof Error ? err.message : ""}`);
      })
      .finally(() => {
        beating = null;
      });
    return beating;
  };
  await opts.signer?.refresh(true).catch(() => undefined);
  if (opts.catalog) {
    await opts.catalog.claimWorkerId(opts.workerId, { instance, hostname: hostname(), pid: process.pid, startedAt });
    await beatNow();
    takeover = false;
  }
  const timer = opts.catalog ? setInterval(() => void beatNow(), beatMs) : null;
  timer?.unref();
  const signal = stop.signal;
  const waitAny = () => Promise.race([...pending, aborted(signal)]);
  try {
    while (!signal.aborted) {
      const now = Date.now();
      if (opts.cron && now - lastSide > 1000) {
        lastSide = now;
        await opts.cron.tick(now, opts.jobs).catch(() => undefined);
        if (opts.retentionSec) await opts.jobs.prune(opts.retentionSec * 1000).catch(() => undefined);
      }
      if (opts.s3Endpoint && now - lastProbe > 30_000) {
        lastProbe = now;
        const clock = opts.clock;
        const probe = await probeS3dfs(opts.s3Endpoint, 2000, clock ? () => clock.localNow() : undefined);
        s3dfsOk = probe.ok;
        s3dfsMs = probe.ms;
        opts.clock?.observe(probe.serverDate, probe.sentAt, probe.receivedAt);
      }
      if (await opts.jobs.draining(opts.workerId)) {
        if (running.size > 0) await waitAny();
        else await sleep(opts.pollMs, signal);
        continue;
      }
      if (running.size >= slots) {
        await waitAny();
        continue;
      }
      if (opts.signer) {
        const auth = await opts.signer.refresh();
        if (!auth.ok) {
          if (refused !== auth.reason) log(`不领取：${auth.reason}`);
          refused = auth.reason;
          if (opts.once && running.size === 0) return;
          if (running.size > 0) await waitAny();
          else await sleep(Math.max(opts.pollMs, 1000), signal);
          continue;
        }
        if (refused) {
          log("节点凭证有效，开始领取");
          void beatNow();
        }
        refused = null;
      }
      let lease: Awaited<ReturnType<JobStore["claim"]>> | null = null;
      try {
        lease = await opts.jobs.claim(opts.workerId);
      } catch (err: unknown) {
        claimFailures += 1;
        log(`领取失败 ${err instanceof Error ? err.message : ""}`);
        if (opts.once) throw err;
        await sleep(opts.pollMs, signal);
        continue;
      }
      if (!lease) {
        if (opts.autoscale) slots = Math.max(1, slots - 1);
        if (opts.once && running.size === 0) return;
        if (running.size > 0) {
          await waitAny();
          continue;
        }
        await sleep(opts.pollMs, signal);
        continue;
      }
      const needMb = lease.job.memoryMaxMb ?? 0;
      if (opts.memoryMb && needMb > 0 && usedMb + needMb > opts.memoryMb) {
        await opts.jobs.postpone(lease.job.id, lease.token, 2000);
        await sleep(opts.pollMs, signal);
        continue;
      }
      if (needMb > 0) usedMb += needMb;
      if (opts.autoscale) slots = Math.min(limit, slots + 1);
      const jobId = lease.job.id;
      running.add(jobId);
      log(`领取 ${jobId} attempt=${lease.job.attempt} isolation=${opts.isolate.name}`);
      void beatNow();
      const task = executeOne(opts, lease.job, lease.token).finally(() => {
        if (needMb > 0) usedMb -= needMb;
        running.delete(jobId);
        const index = pending.indexOf(task);
        if (index >= 0) pending.splice(index, 1);
      });
      pending.push(task);
      if (opts.once) {
        await task;
        return;
      }
    }
    await Promise.all(pending);
  } finally {
    if (timer) clearInterval(timer);
    opts.signal.removeEventListener("abort", onAbort);
    await beating;
  }
  const found = conflict as WorkerIdConflict | null;
  if (found) throw found;
}

function aborted(signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => signal.addEventListener("abort", () => resolve(), { once: true }));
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
