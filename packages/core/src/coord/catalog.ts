import { createHash } from "node:crypto";
import { hostname } from "node:os";
import { mapLimit } from "../concurrency.js";
import { HttpError, PreconditionFailed, WorkerIdConflict } from "../errors.js";
import { normalizeEtag } from "../s3/etag.js";
import type { ObjectStore } from "../s3/store.js";
import { beatPurpose, type NodeAuth, type NodeProof, type NodeSigner } from "./node-auth.js";

const NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;

export const PROGRAM_RUNTIMES = ["node", "python", "shell", "binary"] as const;
export type ProgramRuntime = (typeof PROGRAM_RUNTIMES)[number];
export type ProgramKind = "agent" | "program";

export type ReleaseManifest = {
  schema: 1;
  name: string;
  version: string;
  kind: ProgramKind;
  runtime: ProgramRuntime;
  entry: string;
  bundle: boolean;
  checksum: string;
  configPath: string | null;
  env: Record<string, string>;
  args: string[];
  publishedAt: string;
};

export type ProgramPointer = {
  schema: 1;
  name: string;
  current: string;
  updatedAt: string;
};

export type ProgramSummary = {
  name: string;
  current: string;
  kind: ProgramKind;
  runtime: ProgramRuntime;
  entry: string;
  args: string[];
  updatedAt: string;
};

export type WorkerBeat = {
  schema: 1;
  id: string;
  hostname: string;
  pid: number;
  seenAt: string;
  currentJob: string | null;
  isolation: "process";
  claimFailures?: number;
  s3dfsOk?: boolean | null;
  s3dfsMs?: number | null;
  startedAt?: string;
  restarts?: number;
  /** 工人声明的能力标签；调度队列按同一组标签匹配任务。 */
  labels?: string[] | null;
  /** 每个工人进程启动时随机生成；同一编号出现两个实例即冲突。 */
  instance?: string;
  active?: number;
  slots?: number;
  intervalMs?: number;
  /** 本机比 s3dfs 服务器快多少毫秒。 */
  skewMs?: number;
  /** 开启节点认证时：节点凭证和对心跳内容的签名。 */
  auth?: NodeProof;
};

export type WorkerBeatExtra = Pick<
  WorkerBeat,
  | "claimFailures"
  | "s3dfsOk"
  | "s3dfsMs"
  | "startedAt"
  | "restarts"
  | "labels"
  | "instance"
  | "active"
  | "slots"
  | "intervalMs"
  | "skewMs"
> & { hostname?: string; pid?: number; takeover?: boolean };

export type WorkerClaim = { instance: string; hostname: string; pid: number; startedAt: string };

export type PublishInput = {
  name: string;
  version: string;
  kind: ProgramKind;
  runtime: ProgramRuntime;
  entry: string;
  bundle: boolean;
  artifact: Buffer;
  configPath: string | null;
  configText: string | null;
  env: Record<string, string>;
  args: string[];
};

const STALE_MS = 30_000;
const WORKERS_CACHE_MS = 2000;
const RETIRE_MS = 3_600_000;

export type WorkerRow = WorkerBeat & {
  stale: boolean;
  drain: boolean;
  /** 开启节点认证后心跳没通过核对的原因；这样的工人按离线算。 */
  authError?: string;
};
export type RetiredWorker = WorkerBeat & { retiredAt: string };

export type CatalogOptions = {
  /** 工人清单在进程里缓存多久；并发读取共用一次扫描。 */
  workersCacheMs?: number;
  /** 心跳多久没更新就移到 workers-retired/。 */
  retireMs?: number;
  /** 核对别人的心跳。 */
  auth?: NodeAuth;
  /** 给本机心跳签名。 */
  signer?: NodeSigner;
};

export class Catalog {
  private beats = new Map<string, { etag: string; beat: WorkerBeat }>();
  private snapshot: { at: number; rows: WorkerRow[] } | null = null;
  private scanning: Promise<WorkerRow[]> | null = null;

  constructor(
    private objects: ObjectStore,
    private bucket: string,
    private clock: () => number = () => Date.now(),
    private options: CatalogOptions = {},
  ) {}

  async publish(input: PublishInput): Promise<ReleaseManifest> {
    const name = checkName(input.name, "程序名");
    const version = checkName(input.version, "版本");
    const entry = checkEntry(input.entry);
    if (input.configPath) checkRel(input.configPath, "configPath");
    const key = releaseManifestKey(name, version);
    const existing = await this.objects.get(this.bucket, key);
    if (existing) throw new HttpError(409, `版本已存在: ${name}@${version}`, "Conflict");
    const now = new Date(this.clock()).toISOString();
    const manifest: ReleaseManifest = {
      schema: 1,
      name,
      version,
      kind: input.kind,
      runtime: input.runtime,
      entry,
      bundle: input.bundle,
      checksum: sha256(input.artifact),
      configPath: input.configPath,
      env: input.env,
      args: input.args,
      publishedAt: now,
    };
    await this.objects.put(this.bucket, artifactKey(name, version), input.artifact, { ifNoneMatch: "*" });
    if (input.configText !== null) {
      await this.objects.put(this.bucket, configKey(name, version), Buffer.from(input.configText), { ifNoneMatch: "*" });
    }
    await this.putJson(key, manifest, { ifNoneMatch: "*" });
    const pointer: ProgramPointer = { schema: 1, name, current: version, updatedAt: now };
    await this.putJson(pointerKey(name), pointer);
    return manifest;
  }

  async listPrograms(): Promise<ProgramSummary[]> {
    const keys = await this.listKeys("bin/");
    const summaries: ProgramSummary[] = [];
    for (const key of keys) {
      const parts = key.split("/");
      if (parts.length !== 3 || parts[2] !== "manifest.json") continue;
      const pointer = await this.readJson<ProgramPointer>(key);
      if (!pointer) continue;
      const release = await this.readJson<ReleaseManifest>(releaseManifestKey(pointer.value.name, pointer.value.current));
      if (!release) continue;
      summaries.push({
        name: pointer.value.name,
        current: pointer.value.current,
        kind: release.value.kind,
        runtime: release.value.runtime,
        entry: release.value.entry,
        args: release.value.args,
        updatedAt: pointer.value.updatedAt,
      });
    }
    summaries.sort((a, b) => (a.name < b.name ? -1 : 1));
    return summaries;
  }

  async getProgram(name: string): Promise<{ pointer: ProgramPointer; release: ReleaseManifest } | null> {
    const pointer = await this.readJson<ProgramPointer>(pointerKey(checkName(name, "程序名")));
    if (!pointer) return null;
    const release = await this.readJson<ReleaseManifest>(releaseManifestKey(pointer.value.name, pointer.value.current));
    if (!release) return null;
    return { pointer: pointer.value, release: release.value };
  }

  async getRelease(name: string, version: string): Promise<ReleaseManifest | null> {
    const loaded = await this.readJson<ReleaseManifest>(
      releaseManifestKey(checkName(name, "程序名"), checkName(version, "版本")),
    );
    return loaded?.value ?? null;
  }

  async listVersions(name: string): Promise<ReleaseManifest[]> {
    const safe = checkName(name, "程序名");
    const keys = await this.listKeys(`bin/${safe}/releases/`);
    const rows: ReleaseManifest[] = [];
    for (const key of keys) {
      if (!key.endsWith("/manifest.json")) continue;
      const loaded = await this.readJson<ReleaseManifest>(key);
      if (loaded) rows.push(loaded.value);
    }
    rows.sort((a, b) => (a.publishedAt < b.publishedAt ? 1 : -1));
    return rows;
  }

  async readArtifact(name: string, version: string): Promise<Buffer> {
    const obj = await this.objects.get(this.bucket, artifactKey(checkName(name, "程序名"), checkName(version, "版本")));
    if (!obj) throw new HttpError(404, "程序包不存在", "NotFound");
    return obj.body;
  }

  async writeConfig(name: string, version: string, text: string): Promise<void> {
    await this.objects.put(
      this.bucket,
      configKey(checkName(name, "程序名"), checkName(version, "版本")),
      Buffer.from(text),
    );
  }

  async readConfig(name: string, version: string): Promise<string | null> {
    const obj = await this.objects.get(this.bucket, configKey(checkName(name, "程序名"), checkName(version, "版本")));
    return obj ? obj.body.toString("utf8") : null;
  }

  async putKv(namespace: string, key: string, body: Buffer): Promise<void> {
    await this.objects.put(this.bucket, kvKey(namespace, key), body);
  }

  async getKv(namespace: string, key: string): Promise<Buffer | null> {
    const obj = await this.objects.get(this.bucket, kvKey(namespace, key));
    return obj ? obj.body : null;
  }

  async deleteKv(namespace: string, key: string): Promise<void> {
    await this.objects.delete(this.bucket, kvKey(namespace, key));
  }

  async listKv(namespace: string, prefix = ""): Promise<{ key: string; size: number }[]> {
    const ns = checkName(namespace, "namespace");
    const base = `kv/${ns}/`;
    const keys = await this.listKeys(base);
    const rows = [];
    for (const full of keys) {
      const rel = full.slice(base.length);
      if (!rel || (prefix && !rel.startsWith(prefix))) continue;
      const obj = await this.objects.get(this.bucket, full);
      rows.push({ key: rel, size: obj?.body.length ?? 0 });
    }
    rows.sort((a, b) => (a.key < b.key ? -1 : 1));
    return rows;
  }

  async putData(key: string, body: Buffer): Promise<void> {
    await this.objects.put(this.bucket, checkDataKey(key), body);
  }

  /** 已有对象时不覆盖，调用方把后写的内容放到 conflicts。 */
  async putDataNew(key: string, body: Buffer): Promise<boolean> {
    try {
      await this.objects.put(this.bucket, checkDataKey(key), body, { ifNoneMatch: "*" });
      return true;
    } catch (err) {
      if (err instanceof PreconditionFailed) return false;
      throw err;
    }
  }

  async getData(key: string): Promise<Buffer | null> {
    const obj = await this.objects.get(this.bucket, checkDataKey(key));
    return obj ? obj.body : null;
  }

  async listData(prefix = "data/"): Promise<string[]> {
    const safe = prefix.startsWith("data/") ? prefix : `data/${prefix}`;
    if (safe.includes("..")) throw new HttpError(400, "数据前缀不合法");
    return this.listKeys(safe);
  }

  async worker(id: string): Promise<WorkerBeat | null> {
    const loaded = await this.readJson<WorkerBeat>(workerKey(id));
    return loaded?.value ?? null;
  }

  /** 启动前确认编号没被另一台在线的工人占着。同一主机上旧进程已退出时可以接手。 */
  async claimWorkerId(id: string, me: WorkerClaim, alive: (pid: number) => boolean = pidAlive): Promise<void> {
    const existing = await this.worker(id);
    if (!existing || !existing.instance || existing.instance === me.instance) return;
    if (this.isStale(existing) || (await this.beatAuthError(existing)) !== undefined) return;
    if (existing.hostname === me.hostname && existing.pid !== me.pid && !alive(existing.pid)) return;
    throw new WorkerIdConflict(occupied(id, existing));
  }

  async beat(id: string, currentJob: string | null, extra?: WorkerBeatExtra): Promise<WorkerBeat> {
    const key = workerKey(id);
    const startedAt = extra?.startedAt ?? new Date(this.clock()).toISOString();
    if (extra?.instance && !extra.takeover) {
      const existing = (await this.readJson<WorkerBeat>(key))?.value;
      if (
        existing?.instance &&
        existing.instance !== extra.instance &&
        !this.isStale(existing) &&
        yieldsTo(existing, startedAt, extra.instance) &&
        (await this.beatAuthError(existing)) === undefined
      ) {
        throw new WorkerIdConflict(occupied(id, existing));
      }
    }
    const beat: WorkerBeat = {
      schema: 1,
      id: safeWorkerId(id),
      hostname: extra?.hostname ?? hostname(),
      pid: extra?.pid ?? process.pid,
      seenAt: new Date(this.clock()).toISOString(),
      currentJob,
      isolation: "process",
      claimFailures: extra?.claimFailures ?? 0,
      s3dfsOk: extra?.s3dfsOk ?? null,
      s3dfsMs: extra?.s3dfsMs ?? null,
      startedAt,
      restarts: extra?.restarts ?? 0,
      labels: extra?.labels ?? null,
      ...(extra?.instance ? { instance: extra.instance } : {}),
      ...(extra?.active !== undefined ? { active: extra.active } : {}),
      ...(extra?.slots !== undefined ? { slots: extra.slots } : {}),
      ...(extra?.intervalMs !== undefined ? { intervalMs: extra.intervalMs } : {}),
      skewMs: extra?.skewMs ?? 0,
    };
    const proof = this.options.signer?.proof(beatPurpose(beat as unknown as Record<string, unknown>));
    if (proof) beat.auth = proof;
    await this.putJson(key, beat);
    return beat;
  }

  async workers(): Promise<WorkerRow[]> {
    const cacheMs = this.options.workersCacheMs ?? WORKERS_CACHE_MS;
    const now = this.clock();
    if (this.snapshot && now - this.snapshot.at < cacheMs) {
      return this.snapshot.rows.map((row) => ({ ...row, stale: row.authError !== undefined || this.isStale(row) }));
    }
    if (!this.scanning) {
      this.scanning = this.scanWorkers().finally(() => {
        this.scanning = null;
      });
    }
    return this.scanning;
  }

  async retiredWorkers(): Promise<RetiredWorker[]> {
    const keys = await this.listKeys("workers-retired/");
    const loaded = await mapLimit(keys, 12, async (key) => (await this.readJson<RetiredWorker>(key))?.value ?? null);
    return loaded.filter((row): row is RetiredWorker => row !== null).sort((a, b) => (a.id < b.id ? -1 : 1));
  }

  /** 列一次前缀；ETag 没变的心跳用缓存，排空标记看键在不在。 */
  private async scanWorkers(): Promise<WorkerRow[]> {
    const listed = await this.listWithEtags("workers/");
    const drained = new Set<string>();
    const heartbeats: { key: string; etag: string | undefined }[] = [];
    for (const [key, etag] of listed) {
      const match = /^workers\/([^/]+)\/(heartbeat\.json|drain)$/.exec(key);
      if (!match) continue;
      if (match[2] === "drain") drained.add(match[1]!);
      else heartbeats.push({ key, etag });
    }
    const loaded = await mapLimit(heartbeats, 12, async ({ key, etag }) => {
      const cached = this.beats.get(key);
      if (cached && etag && cached.etag === etag) return { key, beat: cached.beat };
      const read = await this.readJson<WorkerBeat>(key);
      if (!read) return null;
      this.beats.set(key, { etag: normalizeEtag(read.etag), beat: read.value });
      return { key, beat: read.value };
    });
    const live = new Set(heartbeats.map((item) => item.key));
    for (const key of this.beats.keys()) if (!live.has(key)) this.beats.delete(key);
    const retireMs = this.options.retireMs ?? RETIRE_MS;
    const rows: WorkerRow[] = [];
    for (const item of loaded) {
      if (!item) continue;
      const seen = Date.parse(item.beat.seenAt);
      if (Number.isFinite(seen) && this.clock() - seen > retireMs) {
        await this.retire(item.key, item.beat);
        continue;
      }
      const authError = await this.beatAuthError(item.beat);
      rows.push({
        ...item.beat,
        stale: authError !== undefined || this.isStale(item.beat),
        drain: drained.has(item.beat.id),
        ...(authError !== undefined ? { authError } : {}),
      });
    }
    rows.sort((a, b) => (a.id < b.id ? -1 : 1));
    this.snapshot = { at: this.clock(), rows };
    return rows;
  }

  private async retire(key: string, beat: WorkerBeat): Promise<void> {
    const retired: RetiredWorker = { ...beat, retiredAt: new Date(this.clock()).toISOString() };
    await this.putJson(`workers-retired/${safeWorkerId(beat.id)}.json`, retired);
    await this.objects.delete(this.bucket, key);
    this.beats.delete(key);
  }

  private async listWithEtags(prefix: string): Promise<[string, string | undefined][]> {
    const out: [string, string | undefined][] = [];
    let startAfter: string | undefined;
    for (;;) {
      const page = await this.objects.list(this.bucket, prefix, { maxKeys: 1000, startAfter });
      for (const key of page.keys) out.push([key, page.etags?.[key]]);
      if (!page.truncated || !page.nextStartAfter || out.length > 20000) break;
      startAfter = page.nextStartAfter;
    }
    return out;
  }

  /** 每次扫描都重新核对，吊销不必等心跳变化。 */
  private async beatAuthError(beat: WorkerBeat): Promise<string | undefined> {
    const auth = this.options.auth;
    if (!auth || this.isStale(beat)) return undefined;
    const result = await auth.check(beat.auth, beatPurpose(beat as unknown as Record<string, unknown>), beat.id);
    return result.ok ? undefined : result.reason;
  }

  private isStale(beat: WorkerBeat): boolean {
    const seen = Date.parse(beat.seenAt);
    return !Number.isFinite(seen) || this.clock() - seen > STALE_MS;
  }

  private async putJson(key: string, value: unknown, conditions?: { ifNoneMatch?: string }): Promise<void> {
    await this.objects.put(this.bucket, key, Buffer.from(JSON.stringify(value)), conditions);
  }

  private async readJson<T>(key: string): Promise<{ value: T; etag: string } | null> {
    const obj = await this.objects.get(this.bucket, key);
    if (!obj) return null;
    return { value: JSON.parse(obj.body.toString("utf8")) as T, etag: obj.etag };
  }

  private async listKeys(prefix: string): Promise<string[]> {
    const keys: string[] = [];
    let startAfter: string | undefined;
    for (;;) {
      const page = await this.objects.list(this.bucket, prefix, { maxKeys: 500, startAfter });
      keys.push(...page.keys);
      if (!page.truncated || !page.nextStartAfter || keys.length > 20000) break;
      startAfter = page.nextStartAfter;
    }
    return keys;
  }
}

function safeWorkerId(id: string): string {
  return id.replace(/[^\w.-]/g, "_").slice(0, 120) || "worker";
}

function workerKey(id: string): string {
  return `workers/${safeWorkerId(id)}/heartbeat.json`;
}

/** 两个实例撞编号时，后启动的让出；同时启动时按实例号定。 */
function yieldsTo(existing: WorkerBeat, startedAt: string, instance: string): boolean {
  const theirs = existing.startedAt ?? "";
  if (theirs !== startedAt) return theirs < startedAt;
  return (existing.instance ?? "") < instance;
}

function occupied(id: string, existing: WorkerBeat): string {
  return `工人编号 ${id} 已被 ${existing.hostname} 上的进程 ${existing.pid} 占用（${existing.startedAt ?? "启动时间未知"} 启动）`;
}

function pidAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return (err as NodeJS.ErrnoException).code === "EPERM";
  }
}

export function sha256(body: Buffer): string {
  return createHash("sha256").update(body).digest("hex");
}

function pointerKey(name: string): string {
  return `bin/${name}/manifest.json`;
}

function releaseManifestKey(name: string, version: string): string {
  return `bin/${name}/releases/${version}/manifest.json`;
}

function artifactKey(name: string, version: string): string {
  return `bin/${name}/releases/${version}/artifact`;
}

function configKey(name: string, version: string): string {
  return `bin/${name}/releases/${version}/config`;
}

function kvKey(namespace: string, key: string): string {
  const ns = checkName(namespace, "namespace");
  checkRel(key, "key");
  return `kv/${ns}/${key}`;
}

function checkDataKey(key: string): string {
  if (!key.startsWith("data/") || key.includes("\0")) throw new HttpError(400, "数据 key 要以 data/ 开头");
  checkRel(key.slice("data/".length), "key");
  return key;
}

export function checkName(value: string, label: string): string {
  if (!NAME.test(value)) throw new HttpError(400, `${label} 只能是字母、数字、点、下划线和短横线`);
  return value;
}

function checkEntry(value: string): string {
  if (!value || value.length > 200 || value.includes("\0") || value.includes("/") || value.includes("\\") || value === "." || value === "..") {
    throw new HttpError(400, "entry 只能是文件名");
  }
  return value;
}

function checkRel(value: string, label: string): void {
  if (!value || value.length > 512 || value.startsWith("/") || value.includes("\0")) {
    throw new HttpError(400, `${label} 不合法`);
  }
  for (const part of value.split("/")) {
    if (!part || part === "." || part === "..") throw new HttpError(400, `${label} 不合法`);
  }
}
