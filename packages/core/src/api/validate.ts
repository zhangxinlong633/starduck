import { HttpError } from "../errors.js";
import { isPlaceholderApiKey } from "../neo/llm.js";
import type { LlmSettings, ProgramRef, SubmitInput } from "../model.js";
import { namespaceName } from "../namespace.js";

const ENV_NAME = /^[A-Za-z_][A-Za-z0-9_]*$/;
const NAME = /^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$/;

export function parseSubmit(body: unknown): SubmitInput {
  if (!body || typeof body !== "object") throw new HttpError(400, "请求体要是 JSON 对象");
  const raw = body as Record<string, unknown>;
  const idempotencyKey = requiredString(raw.idempotencyKey, "idempotencyKey", 1, 200);
  const shell = optionalString(raw.shell, "shell", 4000);
  const command = optionalCommand(raw.command);
  const program = parseProgram(raw);
  const chosen = [shell !== null, command !== null, program !== null].filter(Boolean).length;
  if (chosen !== 1) throw new HttpError(400, "program、shell、command 要且只能给一个");
  return {
    idempotencyKey,
    shell,
    command,
    program,
    args: optionalArgs(raw.args),
    llm: parseLlm(raw),
    env: parseEnv(raw.env),
    timeoutSec: optionalInt(raw.timeoutSec, "timeoutSec", 1, 3600, 30),
    maxAttempts: optionalInt(raw.maxAttempts, "maxAttempts", 1, 10, 3),
    visibilityTimeoutSec: optionalInt(raw.visibilityTimeoutSec, "visibilityTimeoutSec", 5, 3600, 60),
    payloadText: optionalString(raw.payloadText, "payloadText", 1_000_000),
    priority: optionalInt(raw.priority, "priority", -20, 20, 0),
    delaySec: optionalInt(raw.delaySec, "delaySec", 0, 86_400, 0),
    caller: optionalName(raw.caller, "caller"),
    dependsOn: optionalIds(raw.dependsOn),
    callbackUrl: optionalUrl(raw.callbackUrl),
    label: optionalName(raw.label, "label"),
    memoryMaxMb: optionalIntOrNull(raw.memoryMaxMb, "memoryMaxMb", 1, 65536),
    cpuMaxSec: optionalIntOrNull(raw.cpuMaxSec, "cpuMaxSec", 1, 86_400),
    namespace: readNamespace(raw.namespace),
  };
}

function readNamespace(value: unknown): string | null {
  if (value === undefined || value === null || value === "") return null;
  if (typeof value !== "string") throw new HttpError(400, "namespace 要是字符串");
  try {
    return namespaceName(value);
  } catch (err) {
    throw new HttpError(400, err instanceof Error ? err.message : "namespace 不合法");
  }
}

function parseProgram(raw: Record<string, unknown>): ProgramRef | null {
  const versionField = optionalString(raw.programVersion, "programVersion", 64);
  if (typeof raw.program === "string") {
    if (!NAME.test(raw.program)) throw new HttpError(400, "program 名字不合法");
    if (versionField && !NAME.test(versionField)) throw new HttpError(400, "program 版本不合法");
    return { name: raw.program, version: versionField };
  }
  if (raw.program === undefined || raw.program === null) {
    if (versionField) throw new HttpError(400, "programVersion 要和 program 一起给");
    return null;
  }
  if (typeof raw.program !== "object" || Array.isArray(raw.program)) throw new HttpError(400, "program 要是名字或对象");
  const obj = raw.program as Record<string, unknown>;
  const name = requiredString(obj.name, "program.name", 1, 64);
  if (!NAME.test(name)) throw new HttpError(400, "program 名字不合法");
  const version = optionalString(obj.version, "program.version", 64) ?? versionField;
  if (version && !NAME.test(version)) throw new HttpError(400, "program 版本不合法");
  return { name, version };
}

function parseLlm(raw: Record<string, unknown>): LlmSettings | null {
  const baseUrl = optionalString(raw.llmBaseUrl, "llmBaseUrl", 500);
  const model = optionalString(raw.llmModel, "llmModel", 200);
  const apiKey = optionalString(raw.llmApiKey, "llmApiKey", 2000);
  if (!baseUrl && !model && !apiKey) return null;
  if (baseUrl && !/^https?:\/\//.test(baseUrl)) throw new HttpError(400, "LLM 地址要以 http:// 或 https:// 开头");
  return {
    baseUrl,
    model,
    apiKey: apiKey && !isPlaceholderApiKey(apiKey) ? apiKey : null,
  };
}

function optionalArgs(value: unknown): string[] {
  if (value === undefined || value === null) return [];
  if (!Array.isArray(value) || value.length > 32) throw new HttpError(400, "args 要是最多 32 个字符串");
  return value.map((item, index) => {
    if (typeof item !== "string" || item.length < 1 || item.length > 1000) throw new HttpError(400, `args[${index}] 不合法`);
    return item;
  });
}

function parseEnv(value: unknown): Record<string, string> {
  if (value === undefined) return {};
  if (!value || typeof value !== "object" || Array.isArray(value)) throw new HttpError(400, "env 要是对象");
  const out: Record<string, string> = {};
  const entries = Object.entries(value as Record<string, unknown>);
  if (entries.length > 32) throw new HttpError(400, "env 最多 32 项");
  for (const [key, item] of entries) {
    if (!ENV_NAME.test(key) || key === "__proto__" || key === "prototype") {
      throw new HttpError(400, `env 名字不合法: ${key}`);
    }
    if (typeof item !== "string" || item.includes("\0") || item.length > 2000) {
      throw new HttpError(400, `env ${key} 要是字符串`);
    }
    out[key] = item;
  }
  return out;
}

function optionalCommand(value: unknown): string[] | null {
  if (value === undefined || value === null) return null;
  if (!Array.isArray(value) || value.length < 1 || value.length > 32) {
    throw new HttpError(400, "command 要是 1 到 32 个字符串");
  }
  return value.map((item, index) => {
    if (typeof item !== "string" || item.length < 1 || item.length > 1000) {
      throw new HttpError(400, `command[${index}] 不合法`);
    }
    return item;
  });
}

function requiredString(value: unknown, name: string, min: number, max: number): string {
  if (typeof value !== "string" || value.length < min || value.length > max || value.includes("\0")) {
    throw new HttpError(400, `${name} 长度要在 ${min} 和 ${max} 之间`);
  }
  return value;
}

function optionalString(value: unknown, name: string, max: number): string | null {
  if (value === undefined || value === null) return null;
  if (typeof value !== "string" || value.length > max) throw new HttpError(400, `${name} 太长`);
  return value;
}

function optionalName(value: unknown, name: string): string | null {
  if (value === undefined || value === null || value === "") return null;
  if (typeof value !== "string" || !NAME.test(value)) throw new HttpError(400, `${name} 不合法`);
  return value;
}

function optionalIds(value: unknown): string[] {
  if (value === undefined || value === null) return [];
  if (!Array.isArray(value) || value.length > 16) throw new HttpError(400, "dependsOn 最多 16 个任务");
  return value.map((item, index) => {
    if (typeof item !== "string" || !/^job_[A-Za-z0-9_]+$/.test(item)) throw new HttpError(400, `dependsOn[${index}] 不合法`);
    return item;
  });
}

function optionalUrl(value: unknown): string | null {
  if (value === undefined || value === null || value === "") return null;
  if (typeof value !== "string" || value.length > 500 || !/^https?:\/\//.test(value)) {
    throw new HttpError(400, "callbackUrl 要以 http:// 或 https:// 开头");
  }
  return value;
}

function optionalIntOrNull(value: unknown, name: string, min: number, max: number): number | null {
  if (value === undefined || value === null) return null;
  return optionalInt(value, name, min, max, min);
}

function optionalInt(value: unknown, name: string, min: number, max: number, fallback: number): number {
  if (value === undefined || value === null) return fallback;
  if (typeof value !== "number" || !Number.isInteger(value) || value < min || value > max) {
    throw new HttpError(400, `${name} 要是 ${min} 到 ${max} 的整数`);
  }
  return value;
}
