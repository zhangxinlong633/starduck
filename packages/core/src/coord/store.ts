import { createHash, randomBytes } from "node:crypto";
import { LeaseLost, PreconditionFailed, StorageError } from "../errors.js";
import { workerObjectId } from "./catalog.js";
import {
  JOB_STATUSES,
  claimable,
  isTerminal,
  type AttemptRecord,
  type IdempotencyRecord,
  type IsolationMode,
  type JobRecord,
  type JobStatus,
  type QueueMarker,
  type SubmitInput,
} from "../model.js";
import type { ObjectStore } from "../s3/store.js";

export type Clock = () => number;

export const DEFAULT_SHARD_COUNT = 1024;
const CLAIM_PAGE = 32;
const READY_WIDTH = 16;
const INDEX_READY = "index/ready.json";
const COUNTS_KEY = "index/counts.json";
const INDEX_CREATED = "index/by-created/";
const INDEX_STATUS = "index/by-status/";
const INDEX_PROGRAM = "index/by-program/";
const INDEX_STATUS_PROGRAM = "index/by-status-program/";

export type JobCounts = Record<JobStatus, number>;

export type JobPage = {
  jobs: JobRecord[];
  nextCursor: string | null;
};

export type JobStoreOptions = {
  objects: ObjectStore;
  bucket: string;
  clock?: Clock;
  retryDelayMs?: (attempt: number) => number;
  /** 默认 1024。测试可以改小。 */
  shardCount?: number;
  /**
   * 仍有新鲜心跳的 worker id。不传时调用方拥有全部分片。
   * 生产里接 Catalog.workers() 里还没超时的节点。
   */
  liveWorkers?: () => Promise<string[]>;
};

const defaultRetryDelay = (attempt: number) => Math.min(30_000, 1000 * 2 ** Math.max(0, attempt - 1));

type StoredCounts = JobCounts & { schema: 1 };

type ClaimHit = { job: JobRecord; token: string };

type ShardScan = {
  claimed: ClaimHit | null;
  nextReadyAt: number | null;
};

export class JobStore {
  private objects: ObjectStore;
  private bucket: string;
  private clock: Clock;
  private retryDelayMs: (attempt: number) => number;
  private shardCount: number;
  private liveWorkers?: () => Promise<string[]>;
  private prepared: Promise<void> | null = null;
  private shardCursor = 0;
  private idleRotation = false;
  private nextReadyAt: number | null = null;
  private countsSig = "";
  private ownershipSig = "";
  private ownedCache: { sig: string; shards: number[] } | null = null;

  constructor(opts: JobStoreOptions) {
    this.objects = opts.objects;
    this.bucket = opts.bucket;
    this.clock = opts.clock ?? (() => Date.now());
    this.retryDelayMs = opts.retryDelayMs ?? defaultRetryDelay;
    this.shardCount = normalizeShardCount(opts.shardCount);
    this.liveWorkers = opts.liveWorkers;
  }

  async open(): Promise<void> {
    await this.objects.ensureBucket(this.bucket);
    await this.prepare();
  }

  async submit(input: SubmitInput): Promise<{ job: JobRecord; created: boolean }> {
    await this.prepare();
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
      await this.ensureIndexed(existingJob);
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
        await this.ensureIndexed(raced);
        return { job: raced, created: false };
      }
      throw err;
    }
    await this.putJson(queueObjectKey(jobId, now, this.shardCount), { readyAt: now } satisfies QueueMarker);
    await this.syncIndex(null, record);
    await this.bumpCounts(null, "queued");
    return { job: record, created: createdSlot };
  }

  async get(id: string): Promise<JobRecord | null> {
    const loaded = await this.readJson<JobRecord>(recordKey(id));
    return loaded?.value ?? null;
  }

  async counts(): Promise<JobCounts> {
    await this.prepare();
    return this.readCounts();
  }

  async list(opts?: { status?: JobStatus; program?: string; limit?: number; cursor?: string }): Promise<JobPage> {
    await this.prepare();
    const prefix = listPrefix(opts);
    const limit = clampLimit(opts?.limit);
    const jobs: JobRecord[] = [];
    let startAfter = opts?.cursor && opts.cursor.startsWith(prefix) ? opts.cursor : undefined;
    let lastKey: string | undefined;
    let exhausted = false;
    let examined = 0;
    while (jobs.length < limit && examined < 1000) {
      const page = await this.objects.list(this.bucket, prefix, {
        maxKeys: limit - jobs.length,
        startAfter,
      });
      if (page.keys.length === 0) {
        exhausted = true;
        break;
      }
      for (const key of page.keys) {
        examined += 1;
        lastKey = key;
        const id = key.slice(key.lastIndexOf("/") + 1);
        if (!id) continue;
        const loaded = await this.readJson<JobRecord>(recordKey(id));
        if (!loaded) continue;
        if (opts?.status && loaded.value.status !== opts.status) continue;
        if (opts?.program && loaded.value.program?.name !== opts.program) continue;
        jobs.push(loaded.value);
        if (jobs.length >= limit) break;
      }
      const consumedAll = lastKey === page.keys[page.keys.length - 1];
      if (jobs.length >= limit) {
        exhausted = consumedAll && !page.truncated;
        break;
      }
      if (!page.truncated || !page.nextStartAfter) {
        exhausted = true;
        break;
      }
      startAfter = page.nextStartAfter;
    }
    return { jobs, nextCursor: exhausted || !lastKey ? null : lastKey };
  }

  async claim(workerId: string): Promise<ClaimHit | null> {
    await this.prepare();
    const owned = await this.ownedShards(workerId);
    if (owned.length === 0) return null;
    const counts = await this.readCounts();
    const sig = countsSignature(counts);
    if (sig !== this.countsSig) {
      this.countsSig = sig;
      this.idleRotation = false;
      this.nextReadyAt = null;
    }
    const now = this.clock();
    if (this.nextReadyAt !== null && now >= this.nextReadyAt) {
      this.idleRotation = false;
      this.nextReadyAt = null;
    }
    const inFlight = counts.queued > 0 || counts.running > 0;
    const budget = !inFlight || this.idleRotation ? 1 : owned.length;
    const start = this.shardCursor % owned.length;
    let soonest: number | null = null;
    for (let i = 0; i < budget; i += 1) {
      const shard = owned[(start + i) % owned.length];
      if (shard === undefined) continue;
      const outcome = await this.claimShard(shard, workerId);
      if (outcome.claimed) {
        this.idleRotation = false;
        this.nextReadyAt = null;
        this.shardCursor = start + i;
        return outcome.claimed;
      }
      if (outcome.nextReadyAt !== null && (soonest === null || outcome.nextReadyAt < soonest)) {
        soonest = outcome.nextReadyAt;
      }
    }
    if (budget === owned.length) {
      this.idleRotation = true;
      this.nextReadyAt = soonest;
    }
    this.shardCursor = start + budget;
    return null;
  }

  async heartbeat(id: string, token: string): Promise<JobRecord> {
    const now = this.clock();
    const { before, after } = await this.mutateOwned(id, token, (current) => {
      const expiresAtMs = now + current.visibilityTimeoutSec * 1000;
      return {
        ...current,
        lease: { owner: current.lease?.owner ?? "", token, expiresAt: new Date(expiresAtMs).toISOString() },
        queueReadyAt: expiresAtMs,
        updatedAt: new Date(now).toISOString(),
      };
    });
    await this.afterCommit(before, after);
    return after;
  }

  async succeed(id: string, token: string, outcome: { exitCode: number; isolation: IsolationMode }): Promise<JobRecord> {
    const now = this.clock();
    const { before, after } = await this.mutateOwned(id, token, (current) => ({
      ...current,
      status: "succeeded",
      lease: null,
      queueReadyAt: null,
      exitCode: outcome.exitCode,
      isolation: outcome.isolation,
      lastError: null,
      updatedAt: new Date(now).toISOString(),
    }));
    await this.objects.delete(this.bucket, after.errorKey);
    await this.putAttempt(after, "succeeded", null);
    await this.afterCommit(before, after);
    return after;
  }

  async fail(id: string, token: string, outcome: { exitCode: number | null; isolation: IsolationMode; error: string }): Promise<JobRecord> {
    const now = this.clock();
    const error = outcome.error.slice(0, 2000);
    const { before, after } = await this.mutateOwned(id, token, (current) => {
      const giveUp = current.attempt >= current.maxAttempts;
      return {
        ...current,
        status: giveUp ? "failed" : "queued",
        lease: null,
        queueReadyAt: giveUp ? null : now + this.retryDelayMs(current.attempt),
        exitCode: outcome.exitCode,
        isolation: outcome.isolation,
        lastError: error,
        updatedAt: new Date(now).toISOString(),
      };
    });
    await this.objects.put(this.bucket, after.errorKey, Buffer.from(error));
    await this.putAttempt(after, after.status === "failed" ? "failed" : "queued", error);
    await this.afterCommit(before, after);
    return after;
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
        queueReadyAt: null,
        updatedAt: new Date(now).toISOString(),
      };
      if (await this.cas(loaded, next)) {
        await this.afterCommit(loaded.value, next);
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

  private async prepare(): Promise<void> {
    if (!this.prepared) {
      this.prepared = this.runPrepare().catch((err: unknown) => {
        this.prepared = null;
        throw err;
      });
    }
    await this.prepared;
  }

  private async runPrepare(): Promise<void> {
    await this.migrateLegacyQueue();
    await this.ensureIndex();
  }

  private async migrateLegacyQueue(): Promise<void> {
    let startAfter: string | undefined;
    for (;;) {
      const page = await this.readPage("queue/job_", 100, startAfter);
      if (!page) return;
      for (const key of page.keys) {
        if (key.split("/").length !== 2) continue;
        await this.migrateLegacyKey(key);
      }
      if (!page.truncated || !page.nextStartAfter) return;
      startAfter = page.nextStartAfter;
    }
  }

  private async migrateLegacyKey(key: string): Promise<void> {
    const jobId = key.slice("queue/".length);
    if (!jobId || jobId.includes("/")) return;
    let marker: { value: QueueMarker; etag: string } | null;
    try {
      marker = await this.readJson<QueueMarker>(key);
    } catch (err) {
      if (!queueFault(err)) throw err;
      return;
    }
    if (!marker) return;
    const readyAt = Number.isFinite(marker.value.readyAt) ? marker.value.readyAt : this.clock();
    await this.putJson(queueObjectKey(jobId, readyAt, this.shardCount), { readyAt } satisfies QueueMarker);
    await this.deleteQuiet(key);
    const loaded = await this.readJson<JobRecord>(recordKey(jobId));
    if (!loaded) return;
    if ((loaded.value.queueReadyAt ?? null) === readyAt) return;
    await this.cas(loaded, { ...loaded.value, queueReadyAt: readyAt });
  }

  private async ensureIndex(): Promise<void> {
    try {
      await this.backfillIndex();
    } catch (err) {
      if (!queueFault(err)) throw err;
    }
  }

  private async backfillIndex(): Promise<void> {
    const marker = await this.objects.get(this.bucket, INDEX_READY);
    if (marker) return;
    const counts = emptyCounts();
    let startAfter: string | undefined;
    for (;;) {
      const page = await this.objects.list(this.bucket, "jobs/", { maxKeys: 200, startAfter });
      for (const key of page.keys) {
        if (!key.endsWith("/record.json")) continue;
        const loaded = await this.readJson<JobRecord>(key);
        if (!loaded) continue;
        await this.syncIndex(null, loaded.value);
        counts[loaded.value.status] += 1;
      }
      if (!page.truncated || !page.nextStartAfter) break;
      startAfter = page.nextStartAfter;
    }
    try {
      await this.putJson(COUNTS_KEY, { schema: 1, ...counts } satisfies StoredCounts, { ifNoneMatch: "*" });
    } catch (err) {
      if (!(err instanceof PreconditionFailed)) throw err;
    }
    await this.putJson(INDEX_READY, { schema: 1, at: new Date(this.clock()).toISOString() });
  }

  private async claimShard(shard: number, workerId: string): Promise<ShardScan> {
    const prefix = `queue/${formatShard(shard, this.shardCount)}/`;
    let startAfter: string | undefined;
    for (;;) {
      const page = await this.readPage(prefix, CLAIM_PAGE, startAfter);
      if (!page) return { claimed: null, nextReadyAt: null };
      if (page.keys.length === 0) return { claimed: null, nextReadyAt: null };
      for (const key of page.keys) {
        const parsed = parseQueueKey(key);
        if (!parsed) continue;
        if (parsed.readyAt > this.clock()) return { claimed: null, nextReadyAt: parsed.readyAt };
        const claimed = await this.tryClaimKey(parsed, key, workerId);
        if (claimed) return { claimed, nextReadyAt: null };
      }
      if (!page.truncated || !page.nextStartAfter) return { claimed: null, nextReadyAt: null };
      startAfter = page.nextStartAfter;
    }
  }

  private async tryClaimKey(parsed: { readyAt: number; jobId: string }, key: string, workerId: string): Promise<ClaimHit | null> {
    const loaded = await this.readJson<JobRecord>(recordKey(parsed.jobId)).catch((err: unknown) => {
      if (queueFault(err)) return null;
      throw err;
    });
    if (!loaded) {
      if (await this.objectPresent(recordKey(parsed.jobId))) return null;
      await this.deleteQuiet(key);
      return null;
    }
    const now = this.clock();
    if (isTerminal(loaded.value.status)) {
      await this.deleteQuiet(key);
      return null;
    }
    if (!claimable(loaded.value, now)) {
      await this.healQueue(loaded.value, parsed.readyAt);
      return null;
    }
    const nextAttempt = loaded.value.attempt + 1;
    if (nextAttempt > loaded.value.maxAttempts) {
      const next: JobRecord = {
        ...loaded.value,
        status: "failed",
        lease: null,
        queueReadyAt: null,
        lastError: loaded.value.lastError ?? "超过最大重试次数",
        updatedAt: new Date(now).toISOString(),
      };
      if (!(await this.cas(loaded, next))) return null;
      await this.commitQuiet(loaded.value, next, parsed.readyAt);
      return null;
    }
    const token = randomBytes(16).toString("hex");
    const expiresAtMs = now + loaded.value.visibilityTimeoutSec * 1000;
    const next: JobRecord = {
      ...loaded.value,
      status: "running",
      attempt: nextAttempt,
      lease: { owner: workerId, token, expiresAt: new Date(expiresAtMs).toISOString() },
      queueReadyAt: expiresAtMs,
      updatedAt: new Date(now).toISOString(),
    };
    if (!(await this.cas(loaded, next))) return null;
    await this.commitQuiet(loaded.value, next, parsed.readyAt);
    return { job: next, token };
  }

  private async healQueue(job: JobRecord, listedReadyAt: number): Promise<void> {
    let desired = typeof job.queueReadyAt === "number" ? job.queueReadyAt : null;
    if (job.status === "running" && job.lease) {
      const expiresAt = Date.parse(job.lease.expiresAt);
      if (Number.isFinite(expiresAt)) desired = expiresAt;
    }
    await this.relocateQueue(job.id, listedReadyAt, desired);
  }

  private async ownedShards(workerId: string): Promise<number[]> {
    if (!this.liveWorkers) return allShards(this.shardCount);
    const live = [...new Set(await this.liveWorkers())].filter((id) => id.length > 0).sort();
    const self = workerObjectId(workerId);
    const sig = `${self}|${this.shardCount}|${live.join("|")}`;
    if (sig !== this.ownershipSig) {
      this.ownershipSig = sig;
      this.idleRotation = false;
      this.nextReadyAt = null;
    }
    if (this.ownedCache?.sig === sig) return this.ownedCache.shards;
    const shards = shardsForWorker(self, live, this.shardCount);
    this.ownedCache = { sig, shards };
    return shards;
  }

  private async commitQuiet(before: JobRecord, after: JobRecord, listedReadyAt?: number): Promise<void> {
    try {
      await this.afterCommit(before, after, listedReadyAt);
    } catch (err) {
      if (!queueFault(err)) throw err;
    }
  }

  private async readPage(prefix: string, maxKeys: number, startAfter?: string) {
    try {
      return await this.objects.list(this.bucket, prefix, { maxKeys, startAfter });
    } catch (err) {
      if (!queueFault(err)) throw err;
      return null;
    }
  }

  /** 对象还在，只是这次没读出来。这种 key 留着，下一轮再试。 */
  private async objectPresent(key: string): Promise<boolean> {
    try {
      return (await this.objects.get(this.bucket, key)) !== null;
    } catch (err) {
      if (queueFault(err)) return true;
      throw err;
    }
  }

  private async deleteQuiet(key: string): Promise<void> {
    try {
      await this.objects.delete(this.bucket, key);
    } catch (err) {
      if (!queueFault(err)) throw err;
    }
  }

  private async afterCommit(before: JobRecord, after: JobRecord, listedReadyAt?: number): Promise<void> {
    await this.syncIndex(before, after);
    await this.bumpCounts(before.status, after.status);
    await this.relocateQueue(after.id, readyAtOf(before), readyAtOf(after), listedReadyAt);
  }

  private async relocateQueue(jobId: string, from: number | null, to: number | null, listedReadyAt?: number): Promise<void> {
    if (to !== null && to !== from) {
      await this.putJson(queueObjectKey(jobId, to, this.shardCount), { readyAt: to } satisfies QueueMarker);
    }
    const drop = new Set<number>();
    if (from !== null && from !== to) drop.add(from);
    if (listedReadyAt !== undefined && listedReadyAt !== to) drop.add(listedReadyAt);
    for (const readyAt of drop) {
      await this.objects.delete(this.bucket, queueObjectKey(jobId, readyAt, this.shardCount));
    }
  }

  private async syncIndex(before: JobRecord | null, after: JobRecord | null): Promise<void> {
    const prev = new Set(before ? indexKeysFor(before) : []);
    const next = new Set(after ? indexKeysFor(after) : []);
    for (const key of next) {
      if (!prev.has(key)) await this.putJson(key, { id: after?.id ?? "" });
    }
    for (const key of prev) {
      if (!next.has(key)) await this.objects.delete(this.bucket, key);
    }
  }

  private async ensureIndexed(job: JobRecord): Promise<void> {
    for (const key of indexKeysFor(job)) {
      const existing = await this.objects.get(this.bucket, key);
      if (!existing) await this.putJson(key, { id: job.id });
    }
  }

  private async bumpCounts(from: JobStatus | null, to: JobStatus | null): Promise<void> {
    if (from === to) return;
    for (let attempt = 0; attempt < 8; attempt += 1) {
      const loaded = await this.readJson<StoredCounts>(COUNTS_KEY);
      const counts = normalizeCounts(loaded?.value);
      if (from) counts[from] = Math.max(0, counts[from] - 1);
      if (to) counts[to] += 1;
      try {
        const next = { schema: 1 as const, ...counts };
        if (loaded) await this.putJson(COUNTS_KEY, next, { ifMatch: loaded.etag });
        else await this.putJson(COUNTS_KEY, next, { ifNoneMatch: "*" });
        return;
      } catch (err) {
        if (!(err instanceof PreconditionFailed)) throw err;
      }
    }
    throw new LeaseLost("计数没有写进去");
  }

  private async readCounts(): Promise<JobCounts> {
    const loaded = await this.readJson<StoredCounts>(COUNTS_KEY);
    return normalizeCounts(loaded?.value);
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
    const readyAt = readyAtOf(job) ?? this.clock();
    const key = queueObjectKey(job.id, readyAt, this.shardCount);
    const existing = await this.objects.get(this.bucket, key);
    if (!existing) await this.putJson(key, { readyAt } satisfies QueueMarker);
  }

  private async mutateOwned(
    id: string,
    token: string,
    mutate: (job: JobRecord) => JobRecord,
  ): Promise<{ before: JobRecord; after: JobRecord }> {
    for (let i = 0; i < 5; i += 1) {
      const loaded = await this.readJson<JobRecord>(recordKey(id));
      if (!loaded || loaded.value.status !== "running" || loaded.value.lease?.token !== token) {
        throw new LeaseLost();
      }
      const next = mutate(loaded.value);
      if (await this.cas(loaded, next)) return { before: loaded.value, after: next };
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

export function shardOf(jobId: string, shardCount = DEFAULT_SHARD_COUNT): number {
  const count = normalizeShardCount(shardCount);
  const digest = createHash("sha256").update(jobId).digest();
  return digest.readUInt32BE(0) % count;
}

export function formatShard(shard: number, shardCount = DEFAULT_SHARD_COUNT): string {
  const width = Math.max(4, String(normalizeShardCount(shardCount) - 1).length);
  return Math.max(0, shard).toString(10).padStart(width, "0");
}

export function formatReadyAt(readyAt: number): string {
  const n = Number.isFinite(readyAt) ? Math.max(0, Math.floor(readyAt)) : 0;
  return n.toString(10).padStart(READY_WIDTH, "0");
}

export function queueObjectKey(jobId: string, readyAt: number, shardCount = DEFAULT_SHARD_COUNT): string {
  return `queue/${formatShard(shardOf(jobId, shardCount), shardCount)}/${formatReadyAt(readyAt)}/${jobId}`;
}

/** 最高随机权重。节点消失时只把它名下的分片交出去。 */
export function shardOwner(shard: number, workerIds: readonly string[]): string | null {
  let best: string | null = null;
  let bestScore = 0;
  for (const id of workerIds) {
    const score = fnv1a(`${shard}:${id}`);
    if (best === null || score > bestScore || (score === bestScore && id < best)) {
      best = id;
      bestScore = score;
    }
  }
  return best;
}

export function shardsForWorker(workerId: string, liveWorkerIds: readonly string[], shardCount = DEFAULT_SHARD_COUNT): number[] {
  const count = normalizeShardCount(shardCount);
  const live = [...new Set(liveWorkerIds)].filter((id) => id.length > 0).sort();
  if (!live.includes(workerId)) return [];
  const owned: number[] = [];
  for (let shard = 0; shard < count; shard += 1) {
    if (shardOwner(shard, live) === workerId) owned.push(shard);
  }
  return owned;
}

function allShards(shardCount: number): number[] {
  return Array.from({ length: shardCount }, (_, shard) => shard);
}

function fnv1a(text: string): number {
  let hash = 0x811c9dc5;
  for (let i = 0; i < text.length; i += 1) {
    hash ^= text.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return hash >>> 0;
}

function parseQueueKey(key: string): { readyAt: number; jobId: string } | null {
  const parts = key.split("/");
  if (parts.length !== 4 || parts[0] !== "queue") return null;
  const readyPart = parts[2];
  const jobId = parts[3];
  if (!readyPart || !jobId || !/^\d{16}$/.test(readyPart)) return null;
  const readyAt = Number(readyPart);
  if (!Number.isSafeInteger(readyAt)) return null;
  return { readyAt, jobId };
}

function normalizeShardCount(value: number | undefined): number {
  if (value === undefined) return DEFAULT_SHARD_COUNT;
  if (!Number.isInteger(value) || value < 1 || value > 65_536) throw new Error("shardCount 要是 1 到 65536 的整数");
  return value;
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
    queueReadyAt: now,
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

function readyAtOf(job: JobRecord): number | null {
  return typeof job.queueReadyAt === "number" ? job.queueReadyAt : null;
}

function indexKeysFor(job: JobRecord): string[] {
  const rev = revStamp(job.createdAt);
  const keys = [`${INDEX_CREATED}${rev}/${job.id}`, `${INDEX_STATUS}${job.status}/${rev}/${job.id}`];
  const name = job.program?.name;
  if (name && !name.includes("/")) {
    keys.push(`${INDEX_PROGRAM}${name}/${rev}/${job.id}`);
    keys.push(`${INDEX_STATUS_PROGRAM}${job.status}/${name}/${rev}/${job.id}`);
  }
  return keys;
}

function listPrefix(opts?: { status?: JobStatus; program?: string }): string {
  if (opts?.status && opts.program) return `${INDEX_STATUS_PROGRAM}${opts.status}/${opts.program}/`;
  if (opts?.status) return `${INDEX_STATUS}${opts.status}/`;
  if (opts?.program) return `${INDEX_PROGRAM}${opts.program}/`;
  return INDEX_CREATED;
}

function revStamp(iso: string): string {
  const ms = Date.parse(iso);
  const value = Number.isFinite(ms) ? Number.MAX_SAFE_INTEGER - ms : Number.MAX_SAFE_INTEGER;
  return Math.max(0, Math.floor(value)).toString(10).padStart(16, "0");
}

function clampLimit(value: number | undefined): number {
  if (value === undefined || !Number.isInteger(value)) return 100;
  return Math.min(200, Math.max(1, value));
}

function emptyCounts(): JobCounts {
  return { queued: 0, running: 0, succeeded: 0, failed: 0, cancelled: 0 };
}

function normalizeCounts(value: Partial<StoredCounts> | undefined): JobCounts {
  const counts = emptyCounts();
  if (!value) return counts;
  for (const status of JOB_STATUSES) {
    const n = value[status];
    counts[status] = typeof n === "number" && Number.isFinite(n) ? Math.max(0, Math.floor(n)) : 0;
  }
  return counts;
}

function countsSignature(counts: JobCounts): string {
  return JOB_STATUSES.map((status) => counts[status]).join(":");
}

/** 副本缺失或存储暂时不可用。跳过这一条，不要让整个领取退出。 */
function queueFault(err: unknown): boolean {
  if (err instanceof StorageError && err.status >= 500) return true;
  return err instanceof SyntaxError;
}
