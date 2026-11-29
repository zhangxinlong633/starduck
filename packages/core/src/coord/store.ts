import { createHash, randomBytes } from "node:crypto";
import { LeaseLost, PreconditionFailed } from "../errors.js";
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
import type { ObjectStore } from "../s3/store.js";

export type Clock = () => number;

export type JobStoreOptions = {
  objects: ObjectStore;
  bucket: string;
  clock?: Clock;
  retryDelayMs?: (attempt: number) => number;
};

const defaultRetryDelay = (attempt: number) => Math.min(30_000, 1000 * 2 ** Math.max(0, attempt - 1));

export class JobStore {
  private objects: ObjectStore;
  private bucket: string;
  private clock: Clock;
  private retryDelayMs: (attempt: number) => number;

  constructor(opts: JobStoreOptions) {
    this.objects = opts.objects;
    this.bucket = opts.bucket;
    this.clock = opts.clock ?? (() => Date.now());
    this.retryDelayMs = opts.retryDelayMs ?? defaultRetryDelay;
  }

  async open(): Promise<void> {
    await this.objects.ensureBucket(this.bucket);
  }

  async submit(input: SubmitInput): Promise<{ job: JobRecord; created: boolean }> {
    const now = this.clock();
    const idempotencyKey = idempotencyObjectKey(input.idempotencyKey);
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
      return { job: existingJob, created: false };
    }

    if (input.payloadText !== null) {
      await this.objects.put(this.bucket, payloadKey(jobId), Buffer.from(input.payloadText));
    }
    const record = newRecord(jobId, input, now);
    try {
      await this.putJson(recordKey(jobId), record, { ifNoneMatch: "*" });
    } catch (err) {
      if (!(err instanceof PreconditionFailed)) throw err;
      const raced = await this.get(jobId);
      if (raced) {
        await this.ensureQueued(raced);
        return { job: raced, created: false };
      }
      throw err;
    }
    await this.putJson(queueKey(jobId), { readyAt: now } satisfies QueueMarker);
    return { job: record, created: createdSlot };
  }

  async get(id: string): Promise<JobRecord | null> {
    const loaded = await this.readJson<JobRecord>(recordKey(id));
    return loaded?.value ?? null;
  }

  async list(opts?: { status?: JobRecord["status"]; program?: string; limit?: number }): Promise<JobRecord[]> {
    const limit = opts?.limit ?? 100;
    const keys = await this.listKeys("jobs/");
    const records: JobRecord[] = [];
    for (const key of keys) {
      if (!key.endsWith("/record.json")) continue;
      const loaded = await this.readJson<JobRecord>(key);
      if (!loaded) continue;
      if (opts?.status && loaded.value.status !== opts.status) continue;
      if (opts?.program && loaded.value.program?.name !== opts.program) continue;
      records.push(loaded.value);
    }
    records.sort((a, b) => (a.createdAt < b.createdAt ? 1 : a.createdAt > b.createdAt ? -1 : 0));
    return records.slice(0, limit);
  }

  async claim(workerId: string): Promise<{ job: JobRecord; token: string } | null> {
    const now = this.clock();
    const keys = await this.listKeys("queue/");
    for (const key of keys) {
      const jobId = key.slice("queue/".length);
      if (!jobId || jobId.includes("/")) continue;
      const marker = await this.readJson<QueueMarker>(key);
      if (marker && marker.value.readyAt > now) continue;
      const loaded = await this.readJson<JobRecord>(recordKey(jobId));
      if (!loaded) {
        await this.objects.delete(this.bucket, key);
        continue;
      }
      if (isTerminal(loaded.value.status)) {
        await this.objects.delete(this.bucket, key);
        continue;
      }
      if (!claimable(loaded.value, now)) continue;
      const nextAttempt = loaded.value.attempt + 1;
      if (nextAttempt > loaded.value.maxAttempts) {
        await this.cas(loaded, {
          ...loaded.value,
          status: "failed",
          lease: null,
          lastError: loaded.value.lastError ?? "超过最大重试次数",
          updatedAt: new Date(now).toISOString(),
        });
        await this.objects.delete(this.bucket, key);
        continue;
      }
      const token = randomBytes(16).toString("hex");
      const expiresAt = new Date(now + loaded.value.visibilityTimeoutSec * 1000).toISOString();
      const next: JobRecord = {
        ...loaded.value,
        status: "running",
        attempt: nextAttempt,
        lease: { owner: workerId, token, expiresAt },
        updatedAt: new Date(now).toISOString(),
      };
      const won = await this.cas(loaded, next);
      if (!won) continue;
      await this.putJson(queueKey(jobId), { readyAt: Date.parse(expiresAt) } satisfies QueueMarker);
      return { job: next, token };
    }
    return null;
  }

  async heartbeat(id: string, token: string): Promise<JobRecord> {
    const now = this.clock();
    const job = await this.mutateOwned(id, token, (current) => {
      const expiresAt = new Date(now + current.visibilityTimeoutSec * 1000).toISOString();
      return {
        ...current,
        lease: { owner: current.lease?.owner ?? "", token, expiresAt },
        updatedAt: new Date(now).toISOString(),
      };
    });
    if (job.lease) {
      await this.putJson(queueKey(id), { readyAt: Date.parse(job.lease.expiresAt) } satisfies QueueMarker);
    }
    return job;
  }

  async succeed(id: string, token: string, outcome: { exitCode: number; isolation: IsolationMode }): Promise<JobRecord> {
    const now = this.clock();
    const job = await this.mutateOwned(id, token, (current) => ({
      ...current,
      status: "succeeded",
      lease: null,
      exitCode: outcome.exitCode,
      isolation: outcome.isolation,
      lastError: null,
      updatedAt: new Date(now).toISOString(),
    }));
    await this.objects.delete(this.bucket, queueKey(id));
    await this.objects.delete(this.bucket, job.errorKey);
    await this.putAttempt(job, "succeeded", null);
    return job;
  }

  async fail(id: string, token: string, outcome: { exitCode: number | null; isolation: IsolationMode; error: string }): Promise<JobRecord> {
    const now = this.clock();
    const error = outcome.error.slice(0, 2000);
    const job = await this.mutateOwned(id, token, (current) => {
      const giveUp = current.attempt >= current.maxAttempts;
      return {
        ...current,
        status: giveUp ? "failed" : "queued",
        lease: null,
        exitCode: outcome.exitCode,
        isolation: outcome.isolation,
        lastError: error,
        updatedAt: new Date(now).toISOString(),
      };
    });
    await this.objects.put(this.bucket, job.errorKey, Buffer.from(error));
    await this.putAttempt(job, job.status === "failed" ? "failed" : "queued", error);
    if (job.status === "failed") {
      await this.objects.delete(this.bucket, queueKey(id));
    } else {
      await this.putJson(queueKey(id), { readyAt: now + this.retryDelayMs(job.attempt) } satisfies QueueMarker);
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
        updatedAt: new Date(now).toISOString(),
      };
      if (await this.cas(loaded, next)) {
        await this.objects.delete(this.bucket, queueKey(id));
        return next;
      }
    }
    throw new LeaseLost("取消没有写进去");
  }

  async attempts(id: string): Promise<AttemptRecord[]> {
    const keys = await this.listKeys(`jobs/${id}/attempts/`);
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
    await this.putJson(`jobs/${job.id}/attempts/${job.attempt}.json`, row);
  }

  private async ensureQueued(job: JobRecord): Promise<void> {
    if (job.status !== "queued") return;
    const marker = await this.readJson<QueueMarker>(queueKey(job.id));
    if (!marker) await this.putJson(queueKey(job.id), { readyAt: this.clock() } satisfies QueueMarker);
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
      await this.putJson(recordKey(loaded.value.id), next, { ifMatch: loaded.etag });
      return true;
    } catch (err) {
      if (err instanceof PreconditionFailed) return false;
      throw err;
    }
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
    return written.etag;
  }

  private async readJson<T>(key: string): Promise<{ value: T; etag: string } | null> {
    const obj = await this.objects.get(this.bucket, key);
    if (!obj) return null;
    return { value: JSON.parse(obj.body.toString("utf8")) as T, etag: obj.etag };
  }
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
    payloadKey: input.payloadText !== null ? payloadKey(id) : null,
    logKey: `jobs/${id}/log`,
    resultKey: `jobs/${id}/result`,
    errorKey: `jobs/${id}/error`,
  };
}

export function idempotencyObjectKey(key: string): string {
  return `idempotency/${createHash("sha256").update(key).digest("hex")}`;
}

function recordKey(id: string): string {
  return `jobs/${id}/record.json`;
}

function payloadKey(id: string): string {
  return `jobs/${id}/payload`;
}

function queueKey(id: string): string {
  return `queue/${id}`;
}
