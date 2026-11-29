import { readFile } from "node:fs/promises";
import { Hono } from "hono";
import { HttpError } from "../errors.js";
import { Catalog, PROGRAM_RUNTIMES, type ProgramKind, type ProgramRuntime } from "../coord/catalog.js";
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
};

let pageCache: string | undefined;
const cachePage = process.env.NODE_ENV === "production";

export function createApp(deps: AppDeps): Hono {
  const app = new Hono();

  app.onError((err, c) => {
    if (err instanceof HttpError) return c.json({ error: err.message, code: err.code }, err.status as 400);
    console.error(err);
    return c.json({ error: "内部错误", code: "Internal" }, 500);
  });

  app.get("/favicon.ico", (c) => c.body(null, 204));

  app.get("/health", (c) =>
    c.json({
      ok: true,
      product: "星际尘埃",
      service: "stardust",
      bucket: deps.bucket,
      endpoint: deps.endpoint,
      isolation: deps.isolation,
      note: deps.note,
      publicUrl: deps.publicUrl,
    }),
  );

  app.get("/", async (c) => {
    if (!cachePage || !pageCache) {
      pageCache = await readFile(new URL("../web/index.html", import.meta.url), "utf8");
    }
    return c.html(pageCache);
  });

  app.get("/v1/overview", async (c) => {
    const jobs = await deps.jobs.list({ limit: 200 });
    const counts: Record<JobStatus, number> = { queued: 0, running: 0, succeeded: 0, failed: 0, cancelled: 0 };
    for (const job of jobs) counts[job.status] += 1;
    const workers = await deps.catalog.workers();
    const programs = await deps.catalog.listPrograms();
    return c.json({
      counts,
      workers: { total: workers.length, alive: workers.filter((row) => !row.stale).length },
      programs: programs.length,
      recent: jobs.slice(0, 8).map(publicJob),
    });
  });

  app.get("/v1/programs", async (c) => c.json({ programs: await deps.catalog.listPrograms() }));

  app.get("/v1/programs/:name", async (c) => {
    const found = await deps.catalog.getProgram(c.req.param("name"));
    if (!found) return c.json({ error: "程序不存在", code: "NotFound" }, 404);
    const versions = await deps.catalog.listVersions(found.pointer.name);
    return c.json({ ...found, versions });
  });

  app.get("/v1/programs/:name/config", async (c) => {
    const version = c.req.query("version");
    const found = await deps.catalog.getProgram(c.req.param("name"));
    if (!found) return c.json({ error: "程序不存在", code: "NotFound" }, 404);
    const use = version || found.release.version;
    const text = (await deps.catalog.readConfig(found.pointer.name, use)) ?? "";
    return c.json({ version: use, text });
  });

  app.put("/v1/programs/:name", async (c) => {
    const body = await c.req.json().catch(() => {
      throw new HttpError(400, "JSON 解析失败");
    });
    const manifest = await deps.catalog.publish(parsePublish(c.req.param("name"), body));
    return c.json({ manifest }, 201);
  });

  app.get("/v1/jobs", async (c) => {
    const status = c.req.query("status");
    const program = c.req.query("program");
    const limit = Number(c.req.query("limit") ?? 100);
    if (status && !["queued", "running", "succeeded", "failed", "cancelled"].includes(status)) {
      throw new HttpError(400, "status 不合法");
    }
    const jobs = await deps.jobs.list({
      status: status as JobStatus | undefined,
      program: program || undefined,
      limit: Number.isInteger(limit) ? Math.min(200, Math.max(1, limit)) : 100,
    });
    return c.json({ jobs: jobs.map(publicJob) });
  });

  app.post("/v1/jobs", async (c) => {
    const input = parseSubmit(await c.req.json().catch(() => {
      throw new HttpError(400, "JSON 解析失败");
    }));
    if (input.program) {
      const found = input.program.version
        ? await deps.catalog.getRelease(input.program.name, input.program.version)
        : await deps.catalog.getProgram(input.program.name);
      if (!found) throw new HttpError(404, `程序不存在: ${input.program.name}`, "NotFound");
    }
    const result = await deps.jobs.submit(input);
    return c.json({ job: publicJob(result.job), created: result.created }, result.created ? 201 : 200);
  });

  app.get("/v1/jobs/:id", async (c) => {
    const job = await deps.jobs.get(c.req.param("id"));
    if (!job) return c.json({ error: "任务不存在", code: "NotFound" }, 404);
    return c.json({ job: publicJob(job) });
  });

  app.get("/v1/jobs/:id/attempts", async (c) => {
    await requireJob(deps.jobs, c.req.param("id"));
    return c.json({ attempts: await deps.jobs.attempts(c.req.param("id")) });
  });

  app.get("/v1/jobs/:id/log", async (c) => {
    const job = await requireJob(deps.jobs, c.req.param("id"));
    return c.json({ text: (await deps.jobs.readText(job.logKey)) ?? "" });
  });

  app.get("/v1/jobs/:id/result", async (c) => {
    const job = await requireJob(deps.jobs, c.req.param("id"));
    return c.json({ text: (await deps.jobs.readText(job.resultKey)) ?? "" });
  });

  app.post("/v1/jobs/:id/cancel", async (c) => {
    const id = c.req.param("id");
    if (!(await deps.jobs.get(id))) return c.json({ error: "任务不存在", code: "NotFound" }, 404);
    const job = await deps.jobs.cancel(id);
    return c.json({ job: publicJob(job) });
  });

  app.post("/v1/jobs/:id/resubmit", async (c) => {
    const job = await deps.jobs.get(c.req.param("id"));
    if (!job) return c.json({ error: "任务不存在", code: "NotFound" }, 404);
    const body = await c.req.json().catch(() => ({}));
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
      llm: job.llm,
      env: job.env,
      timeoutSec: job.timeoutSec,
      maxAttempts: job.maxAttempts,
      visibilityTimeoutSec: job.visibilityTimeoutSec,
      payloadText,
    });
    return c.json({ job: publicJob(result.job), created: result.created }, result.created ? 201 : 200);
  });

  app.get("/v1/workers", async (c) => c.json({ workers: await deps.catalog.workers() }));

  app.get("/v1/data", async (c) => {
    const prefix = c.req.query("prefix") || "data/";
    return c.json({ keys: await deps.catalog.listData(prefix) });
  });

  app.get("/v1/data/object", async (c) => {
    const key = c.req.query("key");
    if (!key) throw new HttpError(400, "缺少 key");
    const body = await deps.catalog.getData(key);
    if (!body) return c.json({ error: "对象不存在", code: "NotFound" }, 404);
    return c.json({ key, text: body.toString("utf8") });
  });

  app.put("/v1/data/object", async (c) => {
    const body = await readJson(c);
    const key = requiredKey(body.key, "key");
    const text = typeof body.text === "string" ? body.text : "";
    if (text.length > 1_000_000) throw new HttpError(400, "内容太长");
    await deps.catalog.putData(key, Buffer.from(text));
    return c.json({ key });
  });

  app.get("/v1/kv/:namespace", async (c) => {
    const prefix = c.req.query("prefix") ?? "";
    return c.json({ namespace: c.req.param("namespace"), items: await deps.catalog.listKv(c.req.param("namespace"), prefix) });
  });

  app.get("/v1/kv/:namespace/item", async (c) => {
    const key = c.req.query("key");
    if (!key) throw new HttpError(400, "缺少 key");
    const body = await deps.catalog.getKv(c.req.param("namespace"), key);
    if (!body) return c.json({ error: "键不存在", code: "NotFound" }, 404);
    return c.json({ key, text: body.toString("utf8") });
  });

  app.put("/v1/kv/:namespace/item", async (c) => {
    const body = await readJson(c);
    const key = requiredKey(body.key, "key");
    const text = typeof body.text === "string" ? body.text : "";
    if (text.length > 1_000_000) throw new HttpError(400, "内容太长");
    await deps.catalog.putKv(c.req.param("namespace"), key, Buffer.from(text));
    return c.json({ key });
  });

  app.delete("/v1/kv/:namespace/item", async (c) => {
    const key = c.req.query("key");
    if (!key) throw new HttpError(400, "缺少 key");
    await deps.catalog.deleteKv(c.req.param("namespace"), key);
    return c.json({ key, deleted: true });
  });

  return app;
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

async function readJson(c: { req: { json: () => Promise<unknown> } }): Promise<Record<string, unknown>> {
  const body = await c.req.json().catch(() => {
    throw new HttpError(400, "JSON 解析失败");
  });
  if (!body || typeof body !== "object") throw new HttpError(400, "请求体要是 JSON 对象");
  return body as Record<string, unknown>;
}

async function requireJob(jobs: JobStore, id: string) {
  const job = await jobs.get(id);
  if (!job) throw new HttpError(404, "任务不存在", "NotFound");
  return job;
}
