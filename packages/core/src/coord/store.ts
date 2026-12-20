import { createHash, randomBytes } from "node:crypto";
import { mapLimit } from "../concurrency.js";
import { jobObjectKey } from "../namespace.js";
import {
  PRI_MIN_BATCH,
  RQ_TS_POL_MODULO,
  type TdqOffsets,
  jobIdFromQueueKey,
  queueObjectKey,
  sleepObjectKey,
  sleepReadyAt,
  tickInsertOffset,
  timeshareStartAfter,
  wakeupPriority,
} from "./ule.js";
import { HttpError, LeaseLost, PreconditionFailed, StorageError } from "../errors.js";
import {
  claimable,
  isTerminal,
  type AttemptRecord,
  type IdempotencyRecord,
  type IsolationMode,
  type JobRecord,
  type QueueMarker,
  type SubmitInput,
} from "../model.js";
import { assertCallbackUrl } from "./callback.js";
import { ChordQueue } from "../queue/chord.js";
import { MemoryRunQueue, type QueueItem, type RunQueue } from "../queue/memory.js";
import type { ObjectStore } from "../s3/store.js";

export type Clock = () => number;

export type JobStoreOptions = {
  objects: ObjectStore;
  bucket: string;
  clock?: Clock;
  retryDelayMs?: (attempt: number) => number;
  queue?: RunQueue;
  quota?: number;
  ratePerMin?: number;
  labels?: string[] | null;
  callbackAllow?: string[];
};

const CATALOG_ATTEMPTS = 16;

/** 目录条件写入撞车后随机等一会儿，免得几个写入方同步重试一直撞。 */
function catalogBackoff(attempt: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, Math.random() * Math.min(200, 5 * 2 ** attempt)));
}

const defaultRetryDelay = (attempt: number) => Math.min(30_000, 1000 * 2 ** Math.max(0, attempt - 1));

export class JobStore {
  private objects: ObjectStore;
  private bucket: string;
  private clock: Clock;
  private retryDelayMs: (attempt: number) => number;
  private owned = new Map<string, { etag: string; job: JobRecord }>();
  private tdqCache: { etag: string; value: TdqOffsets } | null = null;
  private sleepCheckAt = 0;
  private lastTickAt = 0;
  private queue: RunQueue;
  private quota: number;
  private ratePerMin: number;
  private workerLabels: string[] | null;
  private callbackAllow: string[];
  private catalogPending = new Map<string, JobRecord>();
  private catalogWaiting: Promise<void> | null = null;
  private catalogRunning: Promise<void> = Promise.resolve();
  constructor(opts: JobStoreOptions) {
    this.objects = opts.objects;
    this.bucket = opts.bucket;
    this.clock = opts.clock ?? (() => Date.now());
    this.retryDelayMs = opts.retryDelayMs ?? defaultRetryDelay;
    this.queue = opts.queue ?? new MemoryRunQueue();
    this.quota = Math.max(0, opts.quota ?? 0);
    this.ratePerMin = Math.max(0, opts.ratePerMin ?? 0);
    this.workerLabels = opts.labels ?? null;
    this.callbackAllow = opts.callbackAllow ?? [];
    this.queue.labels = this.workerLabels;
  }

  async open(): Promise<void> {
    await this.objects.ensureBucket(this.bucket);
  }

  async persistQueue(): Promise<number> {
    if (!isChord(this.queue)) return 0;
    return this.queue.persist(this.objects, this.bucket);
  }

  async restoreQueue(): Promise<number> {
    if (!isChord(this.queue)) return 0;
    return this.queue.restore(this.objects, this.bucket, this.clock());
  }

  async queueDepth(): Promise<{ depth: number; leased: number; unreachable: string[] }> {
    if (isChord(this.queue)) return this.queue.depth();
    if (this.queue instanceof MemoryRunQueue) {
      const items = await this.queue.entries();
      return { depth: items.length, leased: items.filter((item) => item.held).length, unreachable: [] };
    }
    return { depth: 0, leased: 0, unreachable: [] };
  }

  async submit(input: SubmitInput): Promise<{ job: JobRecord; created: boolean }> {
    const now = this.clock();
    if (input.callbackUrl) await assertCallbackUrl(input.callbackUrl, this.callbackAllow);
    await this.hitRate(input.caller?.trim() || "*");
    const idempotencyKey = idempotencyObjectKey(input.namespace ? `${input.namespace}\n${input.idempotencyKey}` : input.idempotencyKey);
    let jobId = newJobId(now);
    let createdSlot = false;
    try {
      await this.putJson(
        idempotencyKey,
        {
          schema: 1,
          jobId,
          idempotencyKey: input.idempotencyKey,
          createdAt: new Date(now).toISOString(),
        } satisfies IdempotencyRecord,
        { ifNoneMatch: "*" },
      );
      createdSlot = true;
    } catch (err) {
      if (!(err instanceof PreconditionFailed)) throw err;
      const existing = await this.readJson<IdempotencyRecord>(idempotencyKey);
      if (!existing) throw err;
      jobId = existing.value.jobId;
    }

    const existingJob = await this.get(jobId);
    if (existingJob) {
      await this.ensureQueued(existingJob);
      await this.remember(existingJob);
      return { job: existingJob, created: false };
    }

    if (input.payloadText !== null) {
      await this.objects.put(this.bucket, jobObjectKey(input.namespace, jobId, "payload"), Buffer.from(input.payloadText));
    }
    const record = newRecord(jobId, input, now);
    const apiKey = record.llm?.apiKey ?? null;
    if (record.llm?.apiKey) record.llm = { ...record.llm, apiKey: null };
    let etag: string;
    try {
      etag = await this.putJson(recordKey(jobId), record, { ifNoneMatch: "*" });
    } catch (err) {
      if (!(err instanceof PreconditionFailed)) throw err;
      const raced = await this.get(jobId);
      if (raced) {
        await this.ensureQueued(raced);
        await this.remember(raced);
        return { job: raced, created: createdSlot };
      }
      throw err;
    }
    this.owned.set(jobId, { etag, job: record });
    if (apiKey) await this.putJson(jobObjectKey(input.namespace, jobId, "secret.json"), { apiKey });
    await this.putJson(`audit/${jobId}.json`, {
      schema: 1,
      id: jobId,
      caller: record.caller,
      at: record.createdAt,
      shell: record.shell,
      command: record.command,
      program: record.program,
    });
    await this.charge(record.caller);
    const deps = await this.dependencyGate(record);
    if (deps === "wait" || deps === "failed") return { job: await this.get(jobId) ?? record, created: createdSlot };
    const readyAt = now + Math.max(0, input.delaySec ?? 0) * 1000;
    await this.queue.push({ id: jobId, job: record, etag, kind: "wakeup", readyAt, priority: record.priority, label: record.label }, now);
    return { job: record, created: createdSlot };
  }

  async get(id: string): Promise<JobRecord | null> {
    const loaded = await this.readJson<JobRecord>(recordKey(id));
    return loaded?.value ?? null;
  }

  async counts(): Promise<Record<JobRecord["status"], number>> {
    const counts: Record<JobRecord["status"], number> = { queued: 0, running: 0, succeeded: 0, failed: 0, cancelled: 0 };
    for (const row of await this.catalogRows()) {
      counts[row.status] += 1;
    }
    return counts;
  }

  async list(opts?: { status?: JobRecord["status"]; program?: string; namespace?: string; limit?: number }): Promise<JobRecord[]> {
    const limit = opts?.limit ?? 100;
    const rows = (await this.catalogRows()).filter((row) => {
      if (opts?.namespace && row.namespace !== opts.namespace) return false;
      if (opts?.status && row.status !== opts.status) return false;
      if (opts?.program && row.program !== opts.program) return false;
      return true;
    });
    rows.sort((a, b) => (a.createdAt < b.createdAt ? 1 : a.createdAt > b.createdAt ? -1 : 0));
    const loaded = await mapLimit(rows.slice(0, limit), 12, (row) => this.readJson<JobRecord>(recordKey(row.id)));
    return loaded.filter((item): item is NonNullable<typeof item> => Boolean(item)).map((item) => item.value);
  }

  async claim(workerId: string): Promise<{ job: JobRecord; token: string } | null> {
    const now = this.clock();
    for (let i = 0; i < 8; i += 1) {
      const item = await this.popNext(now);
      if (!item) return null;
      const taken = await this.takeQueued(item, workerId, now);
      if (taken === "skip") continue;
      return taken;
    }
    return null;
  }

  private popNext(now: number): Promise<QueueItem | null> {
    if (this.queue instanceof MemoryRunQueue) return this.queue.pop(now, undefined, this.workerLabels);
    if (this.queue instanceof ChordQueue) this.queue.labels = this.workerLabels;
    return this.queue.pop(now);
  }

  private async takeQueued(
    item: QueueItem,
    workerId: string,
    now: number,
  ): Promise<{ job: JobRecord; token: string } | "skip" | null> {
    const job = item.job;
    if (isTerminal(job.status)) {
      await this.queue.ack(job.id);
      return "skip";
    }
    const nextAttempt = job.attempt + 1;
    if (nextAttempt > job.maxAttempts) {
      try {
        await this.putJson(
          recordKey(job.id),
          {
            ...job,
            status: "failed",
            lease: null,
            queueKey: null,
            lastError: job.lastError ?? "超过最大重试次数",
            updatedAt: new Date(now).toISOString(),
          },
          { ifMatch: item.etag },
        );
      } catch (err) {
        if (!(err instanceof PreconditionFailed)) throw err;
      }
      await this.queue.ack(job.id);
      return "skip";
    }
    const token = randomBytes(16).toString("hex");
    const expiresAt = new Date(now + job.visibilityTimeoutSec * 1000).toISOString();
    const next: JobRecord = {
      ...job,
      status: "running",
      attempt: nextAttempt,
      lease: { owner: workerId, token, expiresAt },
      queueKey: null,
      updatedAt: new Date(now).toISOString(),
    };
    try {
      const etag = await this.putJson(recordKey(job.id), next, { ifMatch: item.etag });
      this.owned.set(job.id, { etag, job: next });
      return { job: next, token };
    } catch (err) {
      if (!(err instanceof PreconditionFailed)) throw err;
      const loaded = await this.readJson<JobRecord>(recordKey(job.id));
      if (!loaded || isTerminal(loaded.value.status) || (!claimable(loaded.value, now) && loaded.value.status !== "queued")) {
        await this.queue.ack(job.id);
        return "skip";
      }
      await this.queue.nack({ ...item, job: loaded.value, etag: loaded.etag, readyAt: now });
      return "skip";
    }
  }

  async heartbeat(id: string, token: string): Promise<JobRecord> {
    const now = this.clock();
    const loaded = await this.readJson<JobRecord>(recordKey(id));
    if (!loaded || loaded.value.status !== "running" || loaded.value.lease?.token !== token) {
      throw new LeaseLost();
    }
    const expiresAt = new Date(now + loaded.value.visibilityTimeoutSec * 1000).toISOString();
    const readyAt = Date.parse(expiresAt);
    const job = await this.mutateOwned(id, token, (current) => ({
      ...current,
      lease: { owner: current.lease?.owner ?? "", token, expiresAt },
      updatedAt: new Date(now).toISOString(),
    }));
    await this.queue.extend(id, readyAt);
    return job;
  }

  async succeed(id: string, token: string, outcome: { exitCode: number; isolation: IsolationMode }): Promise<JobRecord> {
    const now = this.clock();
    const cached = this.owned.get(id);
    if (cached?.job.status === "running" && cached.job.lease?.token === token) {
      const next: JobRecord = {
        ...cached.job,
        status: "succeeded",
        lease: null,
        queueKey: null,
        exitCode: outcome.exitCode,
        isolation: outcome.isolation,
        lastError: null,
        updatedAt: new Date(now).toISOString(),
      };
      try {
        await this.putJson(recordKey(id), next, { ifMatch: cached.etag });
        this.owned.delete(id);
        await this.queue.ack(id);
        await this.objects.delete(this.bucket, next.errorKey);
        await this.putAttempt(next, "succeeded", null);
        await this.finish(next, now);
        return next;
      } catch (err) {
        if (!(err instanceof PreconditionFailed)) throw err;
      }
    }
    let held: string | null = null;
    const job = await this.mutateOwned(id, token, (current) => {
      held = current.queueKey;
      return {
        ...current,
        status: "succeeded",
        lease: null,
        queueKey: null,
        exitCode: outcome.exitCode,
        isolation: outcome.isolation,
        lastError: null,
        updatedAt: new Date(now).toISOString(),
      };
    });
    this.owned.delete(id);
    await this.queue.ack(id);
    await this.objects.delete(this.bucket, job.errorKey);
    await this.putAttempt(job, "succeeded", null);
    await this.finish(job, now);
    return job;
  }

  async fail(id: string, token: string, outcome: { exitCode: number | null; isolation: IsolationMode; error: string }): Promise<JobRecord> {
    const now = this.clock();
    const error = outcome.error.slice(0, 2000);
    const loaded = await this.readJson<JobRecord>(recordKey(id));
    if (!loaded || loaded.value.status !== "running" || loaded.value.lease?.token !== token) {
      throw new LeaseLost();
    }
    const giveUp = loaded.value.attempt >= loaded.value.maxAttempts;
    const readyAt = now + this.retryDelayMs(loaded.value.attempt);
    const job = await this.mutateOwned(id, token, (current) => ({
      ...current,
      status: giveUp ? "failed" : "queued",
      lease: null,
      queueKey: null,
      exitCode: outcome.exitCode,
      isolation: outcome.isolation,
      lastError: error,
      updatedAt: new Date(now).toISOString(),
    }));
    await this.objects.put(this.bucket, job.errorKey, Buffer.from(error));
    await this.putAttempt(job, job.status === "failed" ? "failed" : "queued", error);
    await this.queue.ack(id);
    if (!giveUp) {
      const etag = this.owned.get(id)?.etag ?? "";
      await this.queue.push({ id, job, etag, kind: "slice", readyAt, priority: job.priority, label: job.label }, now);
    } else {
      await this.finish(job, now);
    }
    return job;
  }

  async cancel(id: string): Promise<JobRecord> {
    const now = this.clock();
    for (let i = 0; i < 5; i += 1) {
      const loaded = await this.readJson<JobRecord>(recordKey(id));
      if (!loaded) throw new LeaseLost("任务不存在");
      if (isTerminal(loaded.value.status)) return loaded.value;
      const next: JobRecord = {
        ...loaded.value,
        status: "cancelled",
        lease: null,
        queueKey: null,
        updatedAt: new Date(now).toISOString(),
      };
      if (await this.cas(loaded, next)) {
        await this.queue.ack(id);
        await this.release(loaded.value.caller);
        return next;
      }
    }
    throw new LeaseLost("取消没有写进去");
  }

  async attempts(id: string): Promise<AttemptRecord[]> {
    const job = await this.get(id);
    const keys = await this.listKeys(job ? jobObjectKey(job.namespace, id, "attempts/") : `jobs/${id}/attempts/`);
    const rows: AttemptRecord[] = [];
    for (const key of keys) {
      if (!key.endsWith(".json")) continue;
      const loaded = await this.readJson<AttemptRecord>(key);
      if (loaded) rows.push(loaded.value);
    }
    rows.sort((a, b) => a.attempt - b.attempt);
    return rows;
  }

  async putText(key: string, text: string): Promise<void> {
    await this.objects.put(this.bucket, key, Buffer.from(text));
  }

  async readText(key: string): Promise<string | null> {
    const obj = await this.objects.get(this.bucket, key);
    return obj ? obj.body.toString("utf8") : null;
  }

  private async putAttempt(job: JobRecord, status: AttemptRecord["status"], error: string | null): Promise<void> {
    const row: AttemptRecord = {
      schema: 1,
      attempt: job.attempt,
      status,
      exitCode: job.exitCode,
      error,
      at: job.updatedAt,
    };
    await this.putJson(jobObjectKey(job.namespace, job.id, `attempts/${job.attempt}.json`), row);
  }

  private async hitRate(caller: string): Promise<void> {
    if (this.ratePerMin <= 0) return;
    const minute = Math.floor(this.clock() / 60_000);
    const key = `rate/${caller}/${minute}`;
    for (let i = 0; i < 5; i += 1) {
      const current = await this.readJson<{ n: number }>(key);
      const n = current?.value.n ?? 0;
      if (n >= this.ratePerMin) throw new HttpError(429, "超过提交速率");
      try {
        await this.putJson(key, { n: n + 1 }, current ? { ifMatch: current.etag } : { ifNoneMatch: "*" });
        return;
      } catch (err) {
        if (!(err instanceof PreconditionFailed)) throw err;
      }
    }
    throw new HttpError(429, "速率忙，请再试");
  }

  async secretFor(id: string): Promise<string | null> {
    const loaded = await this.readJson<{ apiKey?: string }>(secretKey(id));
    return loaded?.value.apiKey || null;
  }

  async rememberConflicts(id: string, token: string, conflicts: string[]): Promise<void> {
    if (conflicts.length === 0) return;
    await this.mutateOwned(id, token, (current) => ({ ...current, conflicts }));
  }

  async postpone(id: string, token: string, delayMs: number): Promise<void> {
    const now = this.clock();
    const job = await this.mutateOwned(id, token, (current) => ({
      ...current,
      status: "queued",
      lease: null,
      queueKey: null,
      updatedAt: new Date(now).toISOString(),
    }));
    const etag = this.owned.get(id)?.etag ?? "";
    await this.queue.push({ id, job, etag, kind: "wakeup", readyAt: now + delayMs, priority: job.priority, label: job.label }, now);
  }

  private async charge(caller: string | null): Promise<void> {
    if (this.quota <= 0 || !caller) return;
    const key = `quota/${caller}`;
    for (let i = 0; i < 5; i += 1) {
      const current = await this.readJson<{ n: number }>(key);
      const n = current?.value.n ?? 0;
      if (n >= this.quota) throw new HttpError(429, "超过调用方配额");
      try {
        await this.putJson(key, { n: n + 1 }, current ? { ifMatch: current.etag } : { ifNoneMatch: "*" });
        return;
      } catch (err) {
        if (!(err instanceof PreconditionFailed)) throw err;
      }
    }
    throw new HttpError(429, "配额忙，请再试");
  }

  private async release(caller: string | null): Promise<void> {
    if (this.quota <= 0 || !caller) return;
    const key = `quota/${caller}`;
    const current = await this.readJson<{ n: number }>(key);
    if (!current) return;
    try {
      await this.putJson(key, { n: Math.max(0, current.value.n - 1) }, { ifMatch: current.etag });
    } catch (err) {
      if (!(err instanceof PreconditionFailed)) throw err;
    }
  }

  private async dependencyGate(job: JobRecord): Promise<"go" | "wait" | "failed"> {
    const deps = job.dependsOn ?? [];
    if (deps.length === 0) return "go";
    for (const dep of deps) {
      const other = await this.get(dep);
      if (!other) throw new HttpError(400, `依赖不存在: ${dep}`);
      if (other.status === "failed" || other.status === "cancelled") {
        const failed: JobRecord = { ...job, status: "failed", lastError: `依赖 ${dep} 没有成功`, updatedAt: new Date(this.clock()).toISOString() };
        await this.putJson(recordKey(job.id), failed);
        await this.release(job.caller);
        return "failed";
      }
      if (other.status !== "succeeded") await this.putJson(`wait/${dep}/${job.id}`, { jobId: job.id });
    }
    const pending = [];
    for (const dep of deps) {
      const other = await this.get(dep);
      if (!other || other.status !== "succeeded") pending.push(dep);
    }
    return pending.length === 0 ? "go" : "wait";
  }

  private async finish(job: JobRecord, now: number): Promise<void> {
    await this.objects.delete(this.bucket, secretKey(job.id));
    await this.release(job.caller);
    if (job.status === "succeeded") await this.releaseDependents(job.id, now);
    if (job.status === "failed") await this.failDependents(job.id);
  }

  private async releaseDependents(depId: string, now: number): Promise<void> {
    const keys = await this.listKeys(`wait/${depId}/`);
    for (const key of keys) {
      const childId = key.split("/").pop() ?? "";
      const loaded = await this.readJson<JobRecord>(recordKey(childId));
      await this.objects.delete(this.bucket, key);
      if (!loaded || loaded.value.status !== "queued") continue;
      const deps = loaded.value.dependsOn ?? [];
      let ready = true;
      for (const dep of deps) {
        const other = await this.get(dep);
        if (!other || other.status !== "succeeded") ready = false;
      }
      if (!ready) {
        for (const dep of deps) {
          const other = await this.get(dep);
          if (other && other.status !== "succeeded") await this.putJson(`wait/${dep}/${childId}`, { jobId: childId });
        }
        continue;
      }
      await this.queue.push({
        id: childId,
        job: loaded.value,
        etag: loaded.etag,
        kind: "wakeup",
        readyAt: now,
        priority: loaded.value.priority,
        label: loaded.value.label,
      }, now);
    }
  }

  private async failDependents(depId: string): Promise<void> {
    const keys = await this.listKeys(`wait/${depId}/`);
    for (const key of keys) {
      const childId = key.split("/").pop() ?? "";
      const loaded = await this.readJson<JobRecord>(recordKey(childId));
      await this.objects.delete(this.bucket, key);
      if (!loaded || loaded.value.status !== "queued") continue;
      const failed: JobRecord = {
        ...loaded.value,
        status: "failed",
        lastError: `依赖 ${depId} 没有成功`,
        updatedAt: new Date(this.clock()).toISOString(),
      };
      await this.putJson(recordKey(childId), failed, { ifMatch: loaded.etag });
      await this.release(loaded.value.caller);
    }
  }

  async setDrain(workerId: string, on: boolean): Promise<void> {
    const key = drainKey(workerId);
    if (on) await this.putJson(key, { on: true });
    else await this.objects.delete(this.bucket, key);
  }

  async draining(workerId: string): Promise<boolean> {
    const obj = await this.objects.get(this.bucket, drainKey(workerId));
    return Boolean(obj);
  }

  async prune(olderThanMs: number, limit = 20): Promise<number> {
    if (olderThanMs <= 0) return 0;
    const now = this.clock();
    const jobs = await this.list({ limit: 100 });
    let removed = 0;
    for (const job of jobs) {
      if (removed >= limit) break;
      if (job.status !== "succeeded" && job.status !== "failed" && job.status !== "cancelled") continue;
      if (now - Date.parse(job.updatedAt) < olderThanMs) continue;
      await this.objects.delete(this.bucket, recordKey(job.id));
      await this.objects.delete(this.bucket, job.logKey);
      await this.objects.delete(this.bucket, job.resultKey);
      await this.objects.delete(this.bucket, job.errorKey);
      await this.forget(job.id);
      removed += 1;
    }
    return removed;
  }

  private async ensureQueued(job: JobRecord): Promise<void> {
    if (job.status !== "queued") return;
    const loaded = await this.readJson<JobRecord>(recordKey(job.id));
    if (!loaded || loaded.value.status !== "queued") return;
    const now = this.clock();
    await this.queue.push(
      { id: job.id, job: loaded.value, etag: loaded.etag, kind: "wakeup", readyAt: now, priority: loaded.value.priority ?? 0 },
      now,
    );
  }

  private async heads(prefix: string, maxKeys = 1, startAfter?: string): Promise<string[]> {
    const page = await this.objects.list(this.bucket, prefix, { maxKeys, startAfter });
    return page.keys;
  }

  private async loadTdq(): Promise<TdqOffsets> {
    const loaded = await this.readJson<TdqOffsets>(TDQ_KEY);
    if (loaded) return { tsOff: loaded.value.tsOff, tsDeqOff: loaded.value.tsDeqOff };
    const fresh = { tsOff: 0, tsDeqOff: 0 };
    try {
      await this.putJson(TDQ_KEY, fresh, { ifNoneMatch: "*" });
    } catch (err) {
      if (!(err instanceof PreconditionFailed)) throw err;
      const raced = await this.readJson<TdqOffsets>(TDQ_KEY);
      if (raced) return { tsOff: raced.value.tsOff, tsDeqOff: raced.value.tsDeqOff };
    }
    return fresh;
  }

  private async tickRound(): Promise<TdqOffsets> {
    const loaded = await this.readJson<TdqOffsets & Record<string, unknown>>(TDQ_KEY);
    const current: TdqOffsets = loaded
      ? { tsOff: loaded.value.tsOff, tsDeqOff: loaded.value.tsDeqOff }
      : await this.loadTdq();
    const moved = tickInsertOffset(current);
    if (moved.tsOff === current.tsOff && moved.tsDeqOff === current.tsDeqOff) return current;
    let deq = current.tsDeqOff;
    while (deq !== moved.tsOff) {
      const occupied = await this.heads(`queue/ts/${String(deq).padStart(3, "0")}/`, 1);
      if (occupied.length > 0) break;
      deq = (deq + 1) % RQ_TS_POL_MODULO;
    }
    const next = { tsOff: moved.tsOff, tsDeqOff: deq };
    if (loaded) {
      try {
        await this.putJson(TDQ_KEY, next, { ifMatch: loaded.etag });
      } catch (err) {
        if (!(err instanceof PreconditionFailed)) throw err;
      }
    } else {
      await this.putJson(TDQ_KEY, next);
    }
    return next;
  }

  private async wakeOne(now: number): Promise<void> {
    const [key] = await this.heads("queue/sleep/", 1);
    if (!key) return;
    const readyAt = sleepReadyAt(key);
    if (readyAt === null || readyAt > now) return;
    const id = jobIdFromQueueKey(key);
    const loaded = await this.readJson<JobRecord>(recordKey(id)).catch((err: unknown) => {
      if (err instanceof StorageError) return undefined;
      throw err;
    });
    if (loaded === undefined) return;
    if (!loaded || isTerminal(loaded.value.status)) {
      await this.objects.delete(this.bucket, key);
      return;
    }
    if (!claimable(loaded.value, now) && loaded.value.status !== "queued") return;
    const runKey = queueObjectKey(wakeupPriority(), now, id, await this.loadTdq(), false);
    await this.putJson(runKey, { readyAt: now } satisfies QueueMarker);
    const won = await this.cas(loaded, {
      ...loaded.value,
      queueKey: runKey,
      updatedAt: new Date(now).toISOString(),
    });
    if (!won) {
      await this.objects.delete(this.bucket, runKey);
      return;
    }
    if (key !== runKey) await this.objects.delete(this.bucket, key);
  }

  private async choose(skip?: string): Promise<string | null> {
    const rtAfter = skip?.startsWith("queue/rt/") ? skip : undefined;
    const rt = await this.heads("queue/rt/", 1, rtAfter);
    if (rt[0]) return rt[0];
    if (!skip?.startsWith("queue/ts/") && !skip?.startsWith("queue/idle/") && !skip?.startsWith("queue/job")) {
      const ts = await this.chooseTimeshare();
      if (ts) return ts;
    } else if (skip.startsWith("queue/ts/")) {
      const ts = await this.heads("queue/ts/", 1, skip);
      if (ts[0]) return ts[0];
    }
    const idleAfter = skip?.startsWith("queue/idle/") ? skip : undefined;
    const idle = await this.heads("queue/idle/", 1, idleAfter);
    if (idle[0]) return idle[0];
    const legacyAfter = skip?.startsWith("queue/job") ? skip : undefined;
    const legacy = await this.heads("queue/job", 1, legacyAfter);
    const key = legacy[0];
    if (key && !key.slice("queue/".length).includes("/")) return key;
    return null;
  }

  private async chooseTimeshare(): Promise<string | null> {
    const tdq = await this.loadTdq();
    const onward = await this.heads("queue/ts/", 1, timeshareStartAfter(tdq.tsDeqOff));
    if (onward[0]) return onward[0];
    if (tdq.tsDeqOff === 0) return null;
    const wrapped = await this.heads("queue/ts/", 1);
    return wrapped[0] ?? null;
  }

  private async take(key: string, workerId: string, now: number): Promise<{ job: JobRecord; token: string } | "skip" | null> {
    const jobId = jobIdFromQueueKey(key);
    if (!jobId) return "skip";
    if (!key.slice("queue/".length).includes("/")) {
      const marker = await this.readJson<QueueMarker>(key).catch((err: unknown) => {
        if (err instanceof StorageError) return undefined;
        throw err;
      });
      if (marker === undefined) return "skip";
      if (marker && marker.value.readyAt > now) return "skip";
    }
    const loaded = await this.readJson<JobRecord>(recordKey(jobId)).catch((err: unknown) => {
      if (err instanceof StorageError) return undefined;
      throw err;
    });
    if (loaded === undefined) return "skip";
    if (!loaded || isTerminal(loaded.value.status) || !claimable(loaded.value, now)) {
      if (loaded) await this.objects.delete(this.bucket, key);
      else await this.objects.delete(this.bucket, key);
      return "skip";
    }
    const nextAttempt = loaded.value.attempt + 1;
    if (nextAttempt > loaded.value.maxAttempts) {
      await this.cas(loaded, {
        ...loaded.value,
        status: "failed",
        lease: null,
        queueKey: null,
        lastError: loaded.value.lastError ?? "超过最大重试次数",
        updatedAt: new Date(now).toISOString(),
      });
      await this.objects.delete(this.bucket, key);
      return "skip";
    }
    const token = randomBytes(16).toString("hex");
    const expiresAt = new Date(now + loaded.value.visibilityTimeoutSec * 1000).toISOString();
    const readyAt = Date.parse(expiresAt);
    const sleepKey = sleepObjectKey(readyAt, jobId);
    await this.putJson(sleepKey, { readyAt } satisfies QueueMarker);
    const next: JobRecord = {
      ...loaded.value,
      status: "running",
      attempt: nextAttempt,
      lease: { owner: workerId, token, expiresAt },
      queueKey: sleepKey,
      updatedAt: new Date(now).toISOString(),
    };
    const won = await this.cas(loaded, next);
    if (!won) {
      await this.objects.delete(this.bucket, sleepKey);
      return "skip";
    }
    if (key !== sleepKey) await this.objects.delete(this.bucket, key);
    return { job: next, token };
  }

  private async dropQueue(key: string | null, id: string): Promise<void> {
    if (key) await this.objects.delete(this.bucket, key);
    await this.objects.delete(this.bucket, legacyQueueKey(id));
  }

  private async mutateOwned(id: string, token: string, mutate: (job: JobRecord) => JobRecord): Promise<JobRecord> {
    for (let i = 0; i < 5; i += 1) {
      const loaded = await this.readJson<JobRecord>(recordKey(id));
      if (!loaded || loaded.value.status !== "running" || loaded.value.lease?.token !== token) {
        throw new LeaseLost();
      }
      const next = mutate(loaded.value);
      if (await this.cas(loaded, next)) return next;
    }
    throw new LeaseLost();
  }

  private async cas(loaded: { value: JobRecord; etag: string }, next: JobRecord): Promise<boolean> {
    try {
      const etag = await this.putJson(recordKey(loaded.value.id), next, { ifMatch: loaded.etag });
      this.owned.set(next.id, { etag, job: next });
      return true;
    } catch (err) {
      if (err instanceof PreconditionFailed) return false;
      throw err;
    }
  }

  private async catalogRows(): Promise<CatalogRow[]> {
    const loaded = await this.readJson<CatalogFile>(CATALOG_KEY);
    if (loaded?.value.schema === 1 && Array.isArray(loaded.value.rows)) return loaded.value.rows;
    await this.rebuildCatalog(loaded?.etag ?? null);
    const again = await this.readJson<CatalogFile>(CATALOG_KEY);
    if (again?.value.schema === 1 && Array.isArray(again.value.rows)) return again.value.rows;
    return [];
  }

  /** 目录不存在时扫一遍记录建索引。之后列表和计数只读这一份。 */
  private async rebuildCatalog(etag: string | null): Promise<void> {
    const keys = await this.listKeys("jobs/");
    const rows: CatalogRow[] = [];
    for (const key of keys) {
      if (!key.endsWith("/record.json")) continue;
      const loaded = await this.readJson<JobRecord>(key);
      if (loaded) rows.push(catalogRow(loaded.value));
    }
    try {
      await this.putJson(CATALOG_KEY, { schema: 1, rows } satisfies CatalogFile, etag ? { ifMatch: etag } : { ifNoneMatch: "*" });
    } catch (err) {
      if (!(err instanceof PreconditionFailed)) throw err;
    }
  }

  /** 同进程内的目录更新排队合并：最多一次在写、一批在等，等着的这批一次条件写入。 */
  private remember(job: JobRecord): Promise<void> {
    const queued = this.catalogPending.get(job.id);
    if (!queued || queued.updatedAt <= job.updatedAt) this.catalogPending.set(job.id, job);
    this.catalogWaiting ??= this.catalogRunning.catch(() => undefined).then(() => {
      this.catalogWaiting = null;
      const batch = [...this.catalogPending.values()];
      this.catalogPending = new Map();
      this.catalogRunning = this.writeCatalog(batch);
      return this.catalogRunning;
    });
    return this.catalogWaiting;
  }

  private async writeCatalog(batch: JobRecord[]): Promise<void> {
    for (let attempt = 0; attempt < CATALOG_ATTEMPTS; attempt += 1) {
      const loaded = await this.readJson<CatalogFile>(CATALOG_KEY);
      if (!loaded || loaded.value.schema !== 1 || !Array.isArray(loaded.value.rows)) {
        await this.rebuildCatalog(loaded?.etag ?? null);
        continue;
      }
      const fresh = await mapLimit(batch, 8, async (job) => (await this.readJson<JobRecord>(recordKey(job.id)))?.value ?? job);
      const byId = new Map(loaded.value.rows.map((row) => [row.id, row]));
      let changed = false;
      for (const use of fresh) {
        const prev = byId.get(use.id);
        if (prev && prev.updatedAt > use.updatedAt) continue;
        byId.set(use.id, catalogRow(use));
        changed = true;
      }
      if (!changed) return;
      try {
        await this.putJson(CATALOG_KEY, { schema: 1, rows: [...byId.values()] } satisfies CatalogFile, { ifMatch: loaded.etag });
        return;
      } catch (err) {
        if (!(err instanceof PreconditionFailed)) throw err;
        await catalogBackoff(attempt);
      }
    }
    throw new StorageError("任务目录写不进去", 503);
  }

  private async forget(id: string): Promise<void> {
    for (let attempt = 0; attempt < CATALOG_ATTEMPTS; attempt += 1) {
      const loaded = await this.readJson<CatalogFile>(CATALOG_KEY);
      if (!loaded || loaded.value.schema !== 1 || !Array.isArray(loaded.value.rows)) return;
      if (!loaded.value.rows.some((row) => row.id === id)) return;
      const still = await this.readJson<JobRecord>(recordKey(id));
      if (still) {
        await this.remember(still.value);
        return;
      }
      const rows = loaded.value.rows.filter((row) => row.id !== id);
      try {
        await this.putJson(CATALOG_KEY, { schema: 1, rows } satisfies CatalogFile, { ifMatch: loaded.etag });
        return;
      } catch (err) {
        if (!(err instanceof PreconditionFailed)) throw err;
        await catalogBackoff(attempt);
      }
    }
    throw new StorageError("任务目录写不进去", 503);
  }

  private async listKeys(prefix: string): Promise<string[]> {
    const keys: string[] = [];
    let startAfter: string | undefined;
    for (;;) {
      const page = await this.objects.list(this.bucket, prefix, { maxKeys: 200, startAfter });
      keys.push(...page.keys);
      if (!page.truncated || !page.nextStartAfter || keys.length > 5000) break;
      startAfter = page.nextStartAfter;
    }
    return keys;
  }

  private async putJson(key: string, value: unknown, conditions?: { ifMatch?: string; ifNoneMatch?: string }): Promise<string> {
    const written = await this.objects.put(this.bucket, key, Buffer.from(JSON.stringify(value)), conditions);
    if (key.endsWith("/record.json") && isJobRecord(value)) await this.remember(value);
    return written.etag;
  }

  private async readJson<T>(key: string): Promise<{ value: T; etag: string } | null> {
    const obj = await this.objects.get(this.bucket, key);
    if (!obj) return null;
    return { value: JSON.parse(obj.body.toString("utf8")) as T, etag: obj.etag };
  }
}

function isChord(queue: RunQueue): queue is ChordQueue {
  return queue instanceof ChordQueue;
}

function newJobId(now: number): string {
  return `job_${now.toString(36)}_${randomBytes(4).toString("hex")}`;
}

function newRecord(id: string, input: SubmitInput, now: number): JobRecord {
  const stamp = new Date(now).toISOString();
  return {
    schema: 1,
    id,
    idempotencyKey: input.idempotencyKey,
    status: "queued",
    shell: input.shell,
    command: input.command,
    program: input.program,
    args: input.args,
    llm: input.llm,
    env: input.env,
    timeoutSec: input.timeoutSec,
    maxAttempts: input.maxAttempts,
    attempt: 0,
    visibilityTimeoutSec: input.visibilityTimeoutSec,
    createdAt: stamp,
    updatedAt: stamp,
    lease: null,
    lastError: null,
    exitCode: null,
    isolation: null,
    payloadKey: input.payloadText !== null ? jobObjectKey(input.namespace, id, "payload") : null,
    logKey: jobObjectKey(input.namespace, id, "log"),
    resultKey: jobObjectKey(input.namespace, id, "result"),
    errorKey: jobObjectKey(input.namespace, id, "error"),
    namespace: input.namespace ?? null,
    queueKey: null,
    priority: Math.max(-20, Math.min(20, Math.trunc(input.priority ?? 0))),
    notBefore: (input.delaySec ?? 0) > 0 ? new Date(now + (input.delaySec ?? 0) * 1000).toISOString() : null,
    caller: input.caller?.trim() || null,
    dependsOn: input.dependsOn ?? [],
    callbackUrl: input.callbackUrl ?? null,
    label: input.label ?? null,
    memoryMaxMb: input.memoryMaxMb ?? null,
    cpuMaxSec: input.cpuMaxSec ?? null,
  };
}

export function idempotencyObjectKey(key: string): string {
  return `idempotency/${createHash("sha256").update(key).digest("hex")}`;
}

function secretKey(id: string): string {
  return `jobs/${id}/secret.json`;
}

function recordKey(id: string): string {
  return `jobs/${id}/record.json`;
}

const CATALOG_KEY = "meta/job-catalog.json";

type CatalogRow = {
  id: string;
  status: JobRecord["status"];
  createdAt: string;
  updatedAt: string;
  program: string | null;
  namespace: string | null;
};

type CatalogFile = { schema: 1; rows: CatalogRow[] };

function catalogRow(job: JobRecord): CatalogRow {
  return {
    id: job.id,
    status: job.status,
    createdAt: job.createdAt,
    updatedAt: job.updatedAt,
    program: job.program?.name ?? null,
    namespace: job.namespace ?? null,
  };
}

function isJobRecord(value: unknown): value is JobRecord {
  if (!value || typeof value !== "object") return false;
  const row = value as Partial<JobRecord>;
  return typeof row.id === "string" && typeof row.status === "string" && typeof row.createdAt === "string" && typeof row.updatedAt === "string";
}

function payloadKey(id: string): string {
  return `jobs/${id}/payload`;
}

const TDQ_KEY = "queue/meta/tdq.json";

function legacyQueueKey(id: string): string {
  return `queue/${id}`;
}

function drainKey(workerId: string): string {
  const safe = workerId.replace(/[^\w.-]/g, "_").slice(0, 120) || "worker";
  return `workers/${safe}/drain`;
}
