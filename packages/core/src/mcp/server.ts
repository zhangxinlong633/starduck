import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { z } from "zod";
import { publicJob, redactConfigText } from "../api/public.js";
import { parseSubmit } from "../api/validate.js";
import type { Catalog } from "../coord/catalog.js";
import type { JobStore } from "../coord/store.js";
import { HttpError } from "../errors.js";

const INSTRUCTIONS = [
  "这是星际尘埃的调度接口。它提交和查询任务，不自己保存对象。",
  "任务放在 s3dfs。worker 另进程领走并 fork。这里不执行命令。",
  "提交用 submit_job。program、shell、command 给一个。args 是程序参数，提示词作为一项。",
  "llmBaseUrl、llmModel、llmApiKey 只覆盖这一次任务的模型。占位密钥会被丢掉。返回结果里没有密钥。",
  "日志、结果、程序配置、数据目录和 KV 都是调度平面上的读接口。",
].join("");

const readOnly = { readOnlyHint: true, destructiveHint: false, idempotentHint: true, openWorldHint: true };
const write = { readOnlyHint: false, destructiveHint: false, idempotentHint: false, openWorldHint: true };
const remove = { readOnlyHint: false, destructiveHint: true, idempotentHint: true, openWorldHint: true };

function textResult(value: unknown): { content: [{ type: "text"; text: string }] } {
  return { content: [{ type: "text", text: JSON.stringify(value, null, 2) }] };
}

function toolError(err: unknown): { isError: true; content: [{ type: "text"; text: string }] } {
  const status = err instanceof HttpError ? err.status : 500;
  const code = err instanceof HttpError ? err.code : "Error";
  const message = err instanceof Error ? err.message : String(err);
  return { isError: true, content: [{ type: "text", text: JSON.stringify({ ok: false, status, code, message }) }] };
}

function str(args: Record<string, unknown>, name: string): string {
  const value = args[name];
  return typeof value === "string" ? value : "";
}

function optStr(args: Record<string, unknown>, name: string): string | undefined {
  const value = args[name];
  return typeof value === "string" && value ? value : undefined;
}

function optNum(args: Record<string, unknown>, name: string): number | undefined {
  const value = args[name];
  return typeof value === "number" ? value : undefined;
}

export function createStardustMcpServer(jobs: JobStore, catalog: Catalog): McpServer {
  const server = new McpServer({ name: "stardust", version: "0.1.0" }, { instructions: INSTRUCTIONS });

  const tool = (
    name: string,
    description: string,
    inputSchema: Record<string, z.ZodType>,
    annotations: { readOnlyHint: boolean; destructiveHint: boolean; idempotentHint: boolean; openWorldHint: boolean },
    run: (args: Record<string, unknown>) => Promise<unknown>,
  ): void => {
    server.registerTool(name, { description, inputSchema, annotations }, async (args) => {
      try {
        return textResult(await run(args as Record<string, unknown>));
      } catch (err) {
        return toolError(err);
      }
    });
  };

  tool("list_jobs", "列出最近的任务。可按 status 和 program 筛选。", {
    status: z.enum(["queued", "running", "succeeded", "failed", "cancelled"]).optional(),
    program: z.string().optional(),
    limit: z.number().int().min(1).max(200).optional(),
  }, readOnly, async (args) => ({
    jobs: (await jobs.list({
      status: optStr(args, "status") as "queued" | undefined,
      program: optStr(args, "program"),
      limit: optNum(args, "limit"),
    })).map(publicJob),
  }));

  tool(
    "submit_job",
    "提交一条任务。program、shell、command 只能给一个。args 不要把 LLM 地址塞进来。llmApiKey 留空或占位符时沿用程序配置。",
    {
      idempotencyKey: z.string().describe("同一把键再提交会返回原来的任务"),
      program: z.string().optional(),
      programVersion: z.string().optional(),
      args: z.array(z.string()).optional().describe("程序参数。一句提示词就是一项"),
      shell: z.string().optional(),
      command: z.array(z.string()).optional(),
      llmBaseUrl: z.string().optional(),
      llmModel: z.string().optional(),
      llmApiKey: z.string().optional(),
      env: z.record(z.string(), z.string()).optional(),
      timeoutSec: z.number().int().optional(),
      maxAttempts: z.number().int().optional(),
      visibilityTimeoutSec: z.number().int().optional(),
      payloadText: z.string().optional(),
      priority: z.number().int().optional().describe("和 FreeBSD nice 一样，-20 到 20，越小越先跑"),
      delaySec: z.number().int().optional().describe("延迟这么多秒再跑"),
    },
    write,
    async (args) => {
      const input = parseSubmit({
        idempotencyKey: str(args, "idempotencyKey"),
        program: optStr(args, "program"),
        programVersion: optStr(args, "programVersion"),
        args: Array.isArray(args.args) ? args.args : undefined,
        shell: optStr(args, "shell"),
        command: Array.isArray(args.command) ? args.command : undefined,
        llmBaseUrl: optStr(args, "llmBaseUrl"),
        llmModel: optStr(args, "llmModel"),
        llmApiKey: optStr(args, "llmApiKey"),
        env: args.env,
        timeoutSec: optNum(args, "timeoutSec"),
        maxAttempts: optNum(args, "maxAttempts"),
        visibilityTimeoutSec: optNum(args, "visibilityTimeoutSec"),
        payloadText: optStr(args, "payloadText"),
        priority: optNum(args, "priority"),
        delaySec: optNum(args, "delaySec"),
      });
      if (input.program) {
        const found = input.program.version
          ? await catalog.getRelease(input.program.name, input.program.version)
          : await catalog.getProgram(input.program.name);
        if (!found) throw new HttpError(404, `程序不存在: ${input.program.name}`, "NotFound");
      }
      const result = await jobs.submit(input);
      return { job: publicJob(result.job), created: result.created };
    },
  );

  tool("get_job", "查询一条任务。不含 API key。", { id: z.string() }, readOnly, async (args) => {
    const job = await jobs.get(str(args, "id"));
    if (!job) throw new HttpError(404, "任务不存在", "NotFound");
    return { job: publicJob(job) };
  });

  tool("get_job_log", "读任务日志。", { id: z.string() }, readOnly, async (args) => {
    const job = await requireJob(jobs, str(args, "id"));
    return { text: (await jobs.readText(job.logKey)) ?? "" };
  });

  tool("get_job_result", "读任务结果。", { id: z.string() }, readOnly, async (args) => {
    const job = await requireJob(jobs, str(args, "id"));
    return { text: (await jobs.readText(job.resultKey)) ?? "" };
  });

  tool("get_job_attempts", "读每一轮尝试。", { id: z.string() }, readOnly, async (args) => {
    await requireJob(jobs, str(args, "id"));
    return { attempts: await jobs.attempts(str(args, "id")) };
  });

  tool("cancel_job", "取消一条还没结束的任务。", { id: z.string() }, remove, async (args) => {
    const id = str(args, "id");
    if (!(await jobs.get(id))) throw new HttpError(404, "任务不存在", "NotFound");
    return { job: publicJob(await jobs.cancel(id)) };
  });

  tool("resubmit_job", "按原任务再排一条。可以换一把幂等键。", {
    id: z.string(),
    idempotencyKey: z.string().optional(),
  }, write, async (args) => {
    const job = await jobs.get(str(args, "id"));
    if (!job) throw new HttpError(404, "任务不存在", "NotFound");
    const payloadText = job.payloadKey ? await jobs.readText(job.payloadKey) : null;
    const result = await jobs.submit({
      idempotencyKey: optStr(args, "idempotencyKey") ?? `resubmit-${job.id}-${Date.now().toString(36)}`,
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
      priority: job.priority,
    });
    return { job: publicJob(result.job), created: result.created };
  });

  tool("list_programs", "列出已登记的程序和当前版本。", {}, readOnly, async () => ({
    programs: await catalog.listPrograms(),
  }));

  tool("get_program", "读一个程序的当前版本和历史版本。", { name: z.string() }, readOnly, async (args) => {
    const found = await catalog.getProgram(str(args, "name"));
    if (!found) throw new HttpError(404, "程序不存在", "NotFound");
    const versions = await catalog.listVersions(found.pointer.name);
    return { ...found, versions };
  });

  tool("get_program_config", "读程序配置。api_key 会打成占位，不返回原文。", {
    name: z.string(),
    version: z.string().optional(),
  }, readOnly, async (args) => {
    const found = await catalog.getProgram(str(args, "name"));
    if (!found) throw new HttpError(404, "程序不存在", "NotFound");
    const version = optStr(args, "version") ?? found.release.version;
    const text = (await catalog.readConfig(found.pointer.name, version)) ?? "";
    return { version, text: redactConfigText(text) };
  });

  tool("list_workers", "列出节点心跳。超过 30 秒没有心跳算超时。", {}, readOnly, async () => ({
    workers: await catalog.workers(),
  }));

  tool("list_data", "列出 data/ 下面的对象。", {
    prefix: z.string().optional(),
  }, readOnly, async (args) => ({
    keys: await catalog.listData(optStr(args, "prefix") ?? "data/"),
  }));

  tool("get_data", "读一个 data/ 对象的文本。", { key: z.string() }, readOnly, async (args) => {
    const key = str(args, "key");
    const body = await catalog.getData(key);
    if (!body) throw new HttpError(404, "对象不存在", "NotFound");
    return { key, text: body.toString("utf8") };
  });

  tool("put_data", "写一个 data/ 对象。", {
    key: z.string(),
    text: z.string(),
  }, write, async (args) => {
    const key = str(args, "key");
    await catalog.putData(key, Buffer.from(str(args, "text")));
    return { key };
  });

  tool("list_kv", "列出一个 KV namespace。", {
    namespace: z.string(),
    prefix: z.string().optional(),
  }, readOnly, async (args) => ({
    namespace: str(args, "namespace"),
    items: await catalog.listKv(str(args, "namespace"), optStr(args, "prefix") ?? ""),
  }));

  tool("get_kv", "读一个 KV。", {
    namespace: z.string(),
    key: z.string(),
  }, readOnly, async (args) => {
    const key = str(args, "key");
    const body = await catalog.getKv(str(args, "namespace"), key);
    if (!body) throw new HttpError(404, "键不存在", "NotFound");
    return { key, text: body.toString("utf8") };
  });

  tool("put_kv", "写一个 KV。所有节点看见同一份。", {
    namespace: z.string(),
    key: z.string(),
    text: z.string(),
  }, write, async (args) => {
    const key = str(args, "key");
    await catalog.putKv(str(args, "namespace"), key, Buffer.from(str(args, "text")));
    return { key };
  });

  tool("delete_kv", "删除一个 KV。", {
    namespace: z.string(),
    key: z.string(),
  }, remove, async (args) => {
    const key = str(args, "key");
    await catalog.deleteKv(str(args, "namespace"), key);
    return { key, deleted: true };
  });

  return server;
}

async function requireJob(jobs: JobStore, id: string) {
  const job = await jobs.get(id);
  if (!job) throw new HttpError(404, "任务不存在", "NotFound");
  return job;
}
