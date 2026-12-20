import { timingSafeEqual } from "node:crypto";
import { probeS3dfs } from "../boot.js";
import { HttpError } from "../errors.js";
import { Catalog, PROGRAM_RUNTIMES, type ProgramKind, type ProgramRuntime } from "../coord/catalog.js";
import type { CronStore } from "../coord/cron.js";
import type { NodeAuth } from "../coord/node-auth.js";
import type { JobStore } from "../coord/store.js";
import type { IsolationMode, JobStatus } from "../model.js";
import { publicJob } from "./public.js";
import { parseSubmit } from "./validate.js";

export type AppDeps = {
  jobs: JobStore;
  catalog: Catalog;
  isolation: IsolationMode;
  note: string;
  bucket: string;
  endpoint: string;
  publicUrl: string;
  /** 连不上 s3dfs 时用的临时存储。重启就没了。 */
  fallback?: boolean;
  /** 空字符串表示开发模式，不检查调用方。 */
  token?: string;
  cron?: CronStore;
  /** 开启节点认证时才有。 */
  nodeAuth?: NodeAuth;
};

export type Incoming = {
  method: string;
  pathname: string;
  searchParams: URLSearchParams;
  body: unknown;
  parseError: boolean;
  authorization: string | null;
  tokenHeader: string | null;
};

export type HttpResult = {
  status: number;
  body?: unknown;
  text?: string;
  contentType?: string;
};

export async function handleRequest(deps: AppDeps, req: Incoming): Promise<HttpResult> {
  try {
    return await route(deps, req);
  } catch (err) {
    if (err instanceof HttpError) return json(err.status, { error: err.message, code: err.code });
    console.error(err);
    return json(500, { error: "内部错误", code: "Internal" });
  }
}

export function createApp(deps: AppDeps): { request: (input: string, init?: RequestInit) => Promise<Response> } {
  return {
    async request(input: string, init?: RequestInit): Promise<Response> {
      const url = new URL(input, "http://127.0.0.1");
      const headers = new Headers(init?.headers);
      let body: unknown;
      let parseError = false;
      if (init?.body != null && init.body !== "") {
        const raw = typeof init.body === "string" ? init.body : new TextDecoder().decode(init.body as ArrayBuffer);
        if (raw) {
          try {
            body = JSON.parse(raw) as unknown;
          } catch {
            parseError = true;
          }
        }
      }
      const result = await handleRequest(deps, {
        method: (init?.method ?? "GET").toUpperCase(),
        pathname: url.pathname,
        searchParams: url.searchParams,
        body,
        parseError,
        authorization: headers.get("authorization"),
        tokenHeader: headers.get("x-stardust-token"),
      });
      if (result.status === 204) return new Response(null, { status: 204 });
      if (result.text !== undefined) {
        return new Response(result.text, {
          status: result.status,
          headers: { "content-type": result.contentType ?? "text/plain; charset=utf-8" },
        });
      }
      return new Response(JSON.stringify(result.body ?? null), {
        status: result.status,
        headers: { "content-type": "application/json; charset=utf-8" },
      });
    },
  };
}

async function route(deps: AppDeps, req: Incoming): Promise<HttpResult> {
  const method = req.method.toUpperCase();
  const path = req.pathname.replace(/\/+$/, "") || "/";
  if (method === "GET" && path === "/favicon.ico") return { status: 204 };
  if (method === "GET" && path === "/health") {
    return json(200, {
      ok: true,
      product: "星际尘埃",
      service: "stardust",
      bucket: deps.bucket,
      endpoint: deps.endpoint,
      isolation: deps.isolation,
      note: deps.note,
      publicUrl: deps.publicUrl,
      auth: Boolean(deps.token),
      nodeAuth: Boolean(deps.nodeAuth),
      fallback: Boolean(deps.fallback),
    });
  }
  if (!authorized(deps.token ?? "", req)) return json(401, { error: "需要令牌", code: "Unauthorized" });
  if (req.parseError) return json(400, { error: "JSON 解析失败", code: "BadRequest" });

  if (method === "GET" && path === "/") {
    return json(200, { product: "星际尘埃", service: "stardust", console: deps.publicUrl });
  }
  if (method === "GET" && path === "/v1/overview") return overview(deps);
  if (method === "GET" && path === "/v1/programs") return json(200, { programs: await deps.catalog.listPrograms() });
  const programConfig = path.match(/^\/v1\/programs\/([^/]+)\/config$/);
  if (method === "GET" && programConfig) return programConfigOf(deps, decodeURIComponent(programConfig[1] ?? ""), req.searchParams.get("version"));
  const program = path.match(/^\/v1\/programs\/([^/]+)$/);
  if (program) {
    const name = decodeURIComponent(program[1] ?? "");
    if (method === "GET") return programDetail(deps, name);
    if (method === "PUT") {
      const manifest = await deps.catalog.publish(parsePublish(name, req.body));
      return json(201, { manifest });
    }
  }
  if (method === "GET" && path === "/v1/jobs") return listJobs(deps, req);
  if (method === "POST" && path === "/v1/jobs") return submitJob(deps, req.body);
  const jobAttempts = path.match(/^\/v1\/jobs\/([^/]+)\/attempts$/);
  if (method === "GET" && jobAttempts) {
    const id = decodeURIComponent(jobAttempts[1] ?? "");
    await requireJob(deps.jobs, id);
    return json(200, { attempts: await deps.jobs.attempts(id) });
  }
  const jobLog = path.match(/^\/v1\/jobs\/([^/]+)\/log$/);
  if (method === "GET" && jobLog) {
    const job = await requireJob(deps.jobs, decodeURIComponent(jobLog[1] ?? ""));
    return json(200, { text: (await deps.jobs.readText(job.logKey)) ?? "" });
  }
  const jobResult = path.match(/^\/v1\/jobs\/([^/]+)\/result$/);
  if (method === "GET" && jobResult) {
    const job = await requireJob(deps.jobs, decodeURIComponent(jobResult[1] ?? ""));
    return json(200, { text: (await deps.jobs.readText(job.resultKey)) ?? "" });
  }
  const jobCancel = path.match(/^\/v1\/jobs\/([^/]+)\/cancel$/);
  if (method === "POST" && jobCancel) {
    const id = decodeURIComponent(jobCancel[1] ?? "");
    if (!(await deps.jobs.get(id))) return json(404, { error: "任务不存在", code: "NotFound" });
    return json(200, { job: publicJob(await deps.jobs.cancel(id)) });
  }
  const jobResubmit = path.match(/^\/v1\/jobs\/([^/]+)\/resubmit$/);
  if (method === "POST" && jobResubmit) return resubmit(deps, decodeURIComponent(jobResubmit[1] ?? ""), req.body);
  const job = path.match(/^\/v1\/jobs\/([^/]+)$/);
  if (method === "GET" && job) {
    const found = await deps.jobs.get(decodeURIComponent(job[1] ?? ""));
    if (!found) return json(404, { error: "任务不存在", code: "NotFound" });
    return json(200, { job: publicJob(found) });
  }
  if (method === "GET" && path === "/v1/workers") {
    if (req.searchParams.get("retired") === "1") return json(200, { workers: await deps.catalog.retiredWorkers() });
    return json(200, { workers: await deps.catalog.workers() });
  }
  const workerDrain = path.match(/^\/v1\/workers\/([^/]+)\/drain$/);
  if (workerDrain) {
    const id = decodeURIComponent(workerDrain[1] ?? "");
    if (method === "POST") {
      await deps.jobs.setDrain(id, true);
      return json(200, { id, drain: true });
    }
    if (method === "DELETE") {
      await deps.jobs.setDrain(id, false);
      return json(200, { id, drain: false });
    }
  }
  const nodeRoute = path.match(/^\/v1\/nodes\/([^/]+)\/(credential|revoke)$/);
  if (nodeRoute) return nodeAction(deps, method, decodeURIComponent(nodeRoute[1] ?? ""), nodeRoute[2] ?? "", req.body);
  if (path === "/v1/cron") {
    if (!deps.cron) return json(404, { error: "没有定时任务", code: "NotFound" });
    if (method === "GET") return json(200, { crons: await deps.cron.list() });
    if (method === "POST") {
      const raw = req.body as Record<string, unknown>;
      const id = typeof raw?.id === "string" && raw.id ? raw.id : `cron_${Date.now().toString(36)}`;
      const intervalSec = typeof raw?.intervalSec === "number" ? raw.intervalSec : 60;
      if (!Number.isInteger(intervalSec) || intervalSec < 1 || intervalSec > 86_400) {
        return json(400, { error: "intervalSec 要是 1 到 86400 的整数", code: "BadRequest" });
      }
      const dailyAt = typeof raw?.dailyAt === "string" ? raw.dailyAt : null;
      if (dailyAt && !/^([01]\d|2[0-3]):[0-5]\d$/.test(dailyAt)) {
        return json(400, { error: "dailyAt 要是 UTC 的 HH:MM", code: "BadRequest" });
      }
      const cron = {
        schema: 1 as const,
        id,
        intervalSec,
        shell: typeof raw?.shell === "string" ? raw.shell : null,
        command: Array.isArray(raw?.command) ? raw.command.filter((item) => typeof item === "string") : null,
        program: typeof raw?.program === "string" ? raw.program : null,
        lastRunAt: 0,
        dailyAt,
        weekdays: raw?.weekdays === true,
      };
      if ([cron.shell, cron.command, cron.program].filter(Boolean).length !== 1) {
        return json(400, { error: "program、shell、command 要且只能给一个", code: "BadRequest" });
      }
      await deps.cron.save(cron);
      return json(201, { cron });
    }
  }
  const cronOne = path.match(/^\/v1\/cron\/([^/]+)$/);
  if (cronOne && method === "DELETE") {
    if (!deps.cron) return json(404, { error: "没有定时任务", code: "NotFound" });
    await deps.cron.remove(decodeURIComponent(cronOne[1] ?? ""));
    return json(200, { ok: true });
  }
  if (method === "GET" && path === "/v1/data") return json(200, { keys: await deps.catalog.listData(req.searchParams.get("prefix") || "data/") });
  if (path === "/v1/data/object") return dataObject(deps, method, req);
  const kvItem = path.match(/^\/v1\/kv\/([^/]+)\/item$/);
  if (kvItem) return kvItemRoute(deps, method, decodeURIComponent(kvItem[1] ?? ""), req);
  const kv = path.match(/^\/v1\/kv\/([^/]+)$/);
  if (method === "GET" && kv) {
    const namespace = decodeURIComponent(kv[1] ?? "");
    return json(200, { namespace, items: await deps.catalog.listKv(namespace, req.searchParams.get("prefix") ?? "") });
  }
  return json(404, { error: "路径不存在", code: "NotFound" });
}

async function nodeAction(deps: AppDeps, method: string, id: string, action: string, body: unknown): Promise<HttpResult> {
  const auth = deps.nodeAuth;
  if (!auth) return json(409, { error: "节点认证未开启（没配 STARDUST_NODE_CA）", code: "NodeAuthOff" });
  if (action === "credential" && method === "GET") {
    const credential = await auth.readCredential(id);
    return credential ? json(200, { credential }) : json(404, { error: `${id} 没有节点凭证`, code: "NotFound" });
  }
  if (action === "credential" && method === "PUT") {
    const nodeId = (body as { nodeId?: unknown } | null)?.nodeId;
    if (nodeId !== id) return json(400, { error: "凭证里的编号和路径不一致", code: "BadRequest" });
    try {
      return json(200, { credential: await auth.putCredential(body) });
    } catch (err) {
      return json(400, { error: err instanceof Error ? err.message : "凭证不对", code: "BadCredential" });
    }
  }
  if (action === "revoke" && method === "POST") {
    const at = (body as { at?: unknown } | null)?.at;
    const revokedAt = typeof at === "number" && Number.isFinite(at) ? at : Date.now();
    await auth.revoke(id, revokedAt);
    return json(200, { id, revokedAt });
  }
  return json(405, { error: "不支持的方法", code: "MethodNotAllowed" });
}

function authorized(expected: string, req: Incoming): boolean {
  if (!expected) return true;
  const bearer = req.authorization?.startsWith("Bearer ") ? req.authorization.slice("Bearer ".length) : "";
  return safeEqual(bearer, expected) || safeEqual(req.tokenHeader ?? "", expected);
}

function safeEqual(given: string, expected: string): boolean {
  const a = Buffer.from(given);
  const b = Buffer.from(expected);
  if (a.length !== b.length) {
    timingSafeEqual(b, b);
    return false;
  }
  return timingSafeEqual(a, b);
}

let s3Cache: { at: number; endpoint: string; ok: boolean; ms: number } | null = null;

async function s3Status(endpoint: string): Promise<{ ok: boolean; ms: number }> {
  if (s3Cache && s3Cache.endpoint === endpoint && Date.now() - s3Cache.at < 15_000) return s3Cache;
  const probe = await probeS3dfs(endpoint, 2000);
  s3Cache = { at: Date.now(), endpoint, ok: probe.ok, ms: probe.ms };
  return s3Cache;
}

async function overview(deps: AppDeps): Promise<HttpResult> {
  const counts = await deps.jobs.counts();
  const jobs = await deps.jobs.list({ limit: 8 });
  const workers = await deps.catalog.workers();
  const programs = await deps.catalog.listPrograms();
  const queue = await deps.jobs.queueDepth();
  const s3dfs = await s3Status(deps.endpoint);
  return json(200, {
    counts,
    workers: {
      total: workers.length,
      alive: workers.filter((row) => !row.stale).length,
      claimFailures: workers.reduce((sum, row) => sum + (row.claimFailures ?? 0), 0),
      restarts: workers.reduce((sum, row) => sum + (row.restarts ?? 0), 0),
    },
    queue,
    s3dfs: { ok: s3dfs.ok, ms: s3dfs.ms },
    programs: programs.length,
    recent: jobs.slice(0, 8).map(publicJob),
  });
}

async function programDetail(deps: AppDeps, name: string): Promise<HttpResult> {
  const found = await deps.catalog.getProgram(name);
  if (!found) return json(404, { error: "程序不存在", code: "NotFound" });
  const versions = await deps.catalog.listVersions(found.pointer.name);
  return json(200, { ...found, versions });
}

async function programConfigOf(deps: AppDeps, name: string, version: string | null): Promise<HttpResult> {
  const found = await deps.catalog.getProgram(name);
  if (!found) return json(404, { error: "程序不存在", code: "NotFound" });
  const use = version || found.release.version;
  const text = (await deps.catalog.readConfig(found.pointer.name, use)) ?? "";
  return json(200, { version: use, text });
}

async function listJobs(deps: AppDeps, req: Incoming): Promise<HttpResult> {
  const status = req.searchParams.get("status");
  const program = req.searchParams.get("program");
  const limit = Number(req.searchParams.get("limit") ?? 100);
  if (status && !["queued", "running", "succeeded", "failed", "cancelled"].includes(status)) {
    throw new HttpError(400, "status 不合法");
  }
  const jobs = await deps.jobs.list({
    status: status as JobStatus | undefined,
    program: program || undefined,
    namespace: req.searchParams.get("namespace") || undefined,
    limit: Number.isInteger(limit) ? Math.min(200, Math.max(1, limit)) : 100,
  });
  return json(200, { jobs: jobs.map(publicJob) });
}

async function submitJob(deps: AppDeps, body: unknown): Promise<HttpResult> {
  const input = parseSubmit(body ?? failJson());
  if (input.program) {
    const found = input.program.version
      ? await deps.catalog.getRelease(input.program.name, input.program.version)
      : await deps.catalog.getProgram(input.program.name);
    if (!found) throw new HttpError(404, `程序不存在: ${input.program.name}`, "NotFound");
  }
  const result = await deps.jobs.submit(input);
  return json(result.created ? 201 : 200, { job: publicJob(result.job), created: result.created });
}

async function resubmit(deps: AppDeps, id: string, body: unknown): Promise<HttpResult> {
  const job = await deps.jobs.get(id);
  if (!job) return json(404, { error: "任务不存在", code: "NotFound" });
  const raw = body && typeof body === "object" ? (body as Record<string, unknown>) : {};
  const idempotencyKey = typeof raw.idempotencyKey === "string" && raw.idempotencyKey
    ? raw.idempotencyKey
    : `resubmit-${job.id}-${Date.now().toString(36)}`;
  const payloadText = job.payloadKey ? await deps.jobs.readText(job.payloadKey) : null;
  const result = await deps.jobs.submit({
    idempotencyKey,
    shell: job.shell,
    command: job.command,
    program: job.program,
    args: job.args,
    llm: job.llm ? { ...job.llm, apiKey: await deps.jobs.secretFor(job.id) } : null,
    caller: job.caller,
    callbackUrl: job.callbackUrl,
    label: job.label,
    memoryMaxMb: job.memoryMaxMb,
    cpuMaxSec: job.cpuMaxSec,
    env: job.env,
    timeoutSec: job.timeoutSec,
    maxAttempts: job.maxAttempts,
    visibilityTimeoutSec: job.visibilityTimeoutSec,
    payloadText,
    priority: job.priority,
    delaySec: 0,
  });
  return json(result.created ? 201 : 200, { job: publicJob(result.job), created: result.created });
}

async function dataObject(deps: AppDeps, method: string, req: Incoming): Promise<HttpResult> {
  if (method === "GET") {
    const key = req.searchParams.get("key");
    if (!key) throw new HttpError(400, "缺少 key");
    const body = await deps.catalog.getData(key);
    if (!body) return json(404, { error: "对象不存在", code: "NotFound" });
    return json(200, { key, text: body.toString("utf8") });
  }
  if (method === "PUT") {
    const body = objectBody(req.body);
    const key = requiredKey(body.key, "key");
    const text = typeof body.text === "string" ? body.text : "";
    if (text.length > 1_000_000) throw new HttpError(400, "内容太长");
    await deps.catalog.putData(key, Buffer.from(text));
    return json(200, { key });
  }
  return json(404, { error: "路径不存在", code: "NotFound" });
}

async function kvItemRoute(deps: AppDeps, method: string, namespace: string, req: Incoming): Promise<HttpResult> {
  if (method === "GET" || method === "DELETE") {
    const key = req.searchParams.get("key");
    if (!key) throw new HttpError(400, "缺少 key");
    if (method === "DELETE") {
      await deps.catalog.deleteKv(namespace, key);
      return json(200, { key, deleted: true });
    }
    const body = await deps.catalog.getKv(namespace, key);
    if (!body) return json(404, { error: "键不存在", code: "NotFound" });
    return json(200, { key, text: body.toString("utf8") });
  }
  if (method === "PUT") {
    const body = objectBody(req.body);
    const key = requiredKey(body.key, "key");
    const text = typeof body.text === "string" ? body.text : "";
    if (text.length > 1_000_000) throw new HttpError(400, "内容太长");
    await deps.catalog.putKv(namespace, key, Buffer.from(text));
    return json(200, { key });
  }
  return json(404, { error: "路径不存在", code: "NotFound" });
}

function failJson(): never {
  throw new HttpError(400, "JSON 解析失败");
}

function objectBody(body: unknown): Record<string, unknown> {
  if (body === undefined) throw new HttpError(400, "JSON 解析失败");
  if (!body || typeof body !== "object") throw new HttpError(400, "请求体要是 JSON 对象");
  return body as Record<string, unknown>;
}

function json(status: number, body: unknown): HttpResult {
  return { status, body };
}

function parsePublish(name: string, body: unknown) {
  if (!body || typeof body !== "object") throw new HttpError(400, "请求体要是 JSON 对象");
  const raw = body as Record<string, unknown>;
  const version = str(raw.version, "version");
  const kind = raw.kind === "agent" || raw.kind === "program" ? (raw.kind as ProgramKind) : null;
  if (!kind) throw new HttpError(400, "kind 要是 agent 或 program");
  const runtime = PROGRAM_RUNTIMES.includes(raw.runtime as ProgramRuntime) ? (raw.runtime as ProgramRuntime) : null;
  if (!runtime) throw new HttpError(400, "runtime 要是 node、python、shell 或 binary");
  const entry = str(raw.entry, "entry");
  let artifact: Buffer | null = null;
  if (typeof raw.artifactText === "string") artifact = Buffer.from(raw.artifactText);
  else if (typeof raw.artifactBase64 === "string") artifact = Buffer.from(raw.artifactBase64, "base64");
  if (!artifact || artifact.length === 0) throw new HttpError(400, "需要 artifactText 或 artifactBase64");
  if (artifact.length > 20_000_000) throw new HttpError(400, "程序包超过 20MB");
  const env = raw.env === undefined ? {} : asEnv(raw.env);
  const args = Array.isArray(raw.args) ? raw.args.map((item) => str(item, "args")) : [];
  return {
    name,
    version,
    kind,
    runtime,
    entry,
    bundle: raw.bundle === true,
    artifact,
    configPath: typeof raw.configPath === "string" ? raw.configPath : null,
    configText: typeof raw.configText === "string" ? raw.configText : null,
    env,
    args,
  };
}

function asEnv(value: unknown): Record<string, string> {
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new HttpError(400, "env 要是对象");
  const out: Record<string, string> = {};
  for (const [key, item] of Object.entries(value as Record<string, unknown>)) {
    if (typeof item !== "string") throw new HttpError(400, `env ${key} 要是字符串`);
    out[key] = item;
  }
  return out;
}

function str(value: unknown, name: string): string {
  if (typeof value !== "string" || value.length < 1 || value.length > 200) throw new HttpError(400, `${name} 不合法`);
  return value;
}

function requiredKey(value: unknown, name: string): string {
  if (typeof value !== "string" || !value) throw new HttpError(400, `缺少 ${name}`);
  return value;
}

async function requireJob(jobs: JobStore, id: string) {
  const job = await jobs.get(id);
  if (!job) throw new HttpError(404, "任务不存在", "NotFound");
  return job;
}
