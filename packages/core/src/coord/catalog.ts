import { createHash } from "node:crypto";
import { hostname } from "node:os";
import { mapLimit } from "../concurrency.js";
import { HttpError, PreconditionFailed, WorkerIdConflict } from "../errors.js";
import type { ObjectStore } from "../s3/store.js";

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

export class Catalog {
  constructor(
    private objects: ObjectStore,
    private bucket: string,
    private clock: () => number = () => Date.now(),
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
    if (this.isStale(existing)) return;
    if (existing.hostname === me.hostname && existing.pid !== me.pid && !alive(existing.pid)) return;
    throw new WorkerIdConflict(occupied(id, existing));
  }

  async beat(id: string, currentJob: string | null, extra?: WorkerBeatExtra): Promise<WorkerBeat> {
    const key = workerKey(id);
    const startedAt = extra?.startedAt ?? new Date(this.clock()).toISOString();
    if (extra?.instance && !extra.takeover) {
      const existing = (await this.readJson<WorkerBeat>(key))?.value;
      if (existing?.instance && existing.instance !== extra.instance && !this.isStale(existing) && yieldsTo(existing, startedAt, extra.instance)) {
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
    await this.putJson(key, beat);
    return beat;
  }

  async workers(): Promise<(WorkerBeat & { stale: boolean })[]> {
    const keys = (await this.listKeys("workers/")).filter((key) => key.endsWith("/heartbeat.json"));
    const loaded = await mapLimit(keys, 12, async (key) => {
      const loaded = await this.readJson<WorkerBeat>(key);
      return loaded ? loaded.value : null;
    });
    const rows = [];
    for (const value of loaded) {
      if (!value) continue;
      rows.push({ ...value, stale: this.isStale(value) });
    }
    rows.sort((a, b) => (a.id < b.id ? -1 : 1));
    return rows;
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
