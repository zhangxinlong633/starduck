import { readFile } from "node:fs/promises";
import path from "node:path";
import type { LlmSettings } from "../model.js";

export type { LlmSettings };

export type ModelFields = {
  provider: string | null;
  baseUrl: string | null;
  name: string | null;
  apiKey: string | null;
};

const PLACEHOLDER = /^(your[_-]|placeholder|changeme|example|xxx+$)/i;

/** 示例配置里的占位符不能当成可用密钥，也不能覆盖已经写上的真密钥。 */
export function isPlaceholderApiKey(value: string | null | undefined): boolean {
  if (value == null) return true;
  const text = value.trim();
  if (!text) return true;
  if (PLACEHOLDER.test(text)) return true;
  if (/your[_-][a-z0-9_-]*key/i.test(text)) return true;
  if (/^<.*>$/.test(text)) return true;
  return false;
}

export function readModelFields(config: string): ModelFields {
  const block = objectBody(config, "model");
  if (!block) return { provider: null, baseUrl: null, name: null, apiKey: null };
  return {
    provider: field(block, "provider"),
    baseUrl: field(block, "base_url"),
    name: field(block, "name"),
    apiKey: field(block, "api_key"),
  };
}

/**
 * 以登记配置为底，只覆盖这次任务给出的地址、模型名和有效密钥。
 * dataDir 会替换 __DATA__。返回的 apiKey 只有在它能用来调用时才非空。
 */
export function applyLlmOverride(
  config: string,
  override: LlmSettings | null,
  dataDir?: string,
): { text: string; model: string | null; apiKey: string | null } {
  const current = readModelFields(config);
  const baseUrl = filled(override?.baseUrl) ?? current.baseUrl;
  const model = filled(override?.model) ?? current.name;
  const overrideKey = override?.apiKey && !isPlaceholderApiKey(override.apiKey) ? override.apiKey.trim() : null;
  const configKey = !isPlaceholderApiKey(current.apiKey) ? current.apiKey!.trim() : null;
  const apiKey = overrideKey ?? configKey;
  let text = config;
  const span = objectSpan(text, "model");
  if (span) {
    let body = text.slice(span.bodyStart, span.end);
    if (filled(override?.baseUrl)) body = setField(body, "base_url", override!.baseUrl!.trim());
    if (filled(override?.model)) body = setField(body, "name", override!.model!.trim());
    if (overrideKey) body = setField(body, "api_key", overrideKey);
    text = text.slice(0, span.bodyStart) + body + text.slice(span.end);
  }
  if (dataDir) text = text.split("__DATA__").join(dataDir);
  return { text, model: model?.trim() || null, apiKey };
}

/** 用本机 NeoAgent 配置覆盖示例里的 model 和 capability_matrix。其它段落保持示例。 */
export function overlayLocalNeoConfig(example: string, local: string): string {
  let text = replaceObject(example, local, "model");
  text = replaceObject(text, local, "capability_matrix");
  return text;
}

export async function loadNeoConfigText(root: string, env: NodeJS.ProcessEnv = process.env): Promise<{ text: string; fromLocal: boolean }> {
  const example = await readFile(path.join(root, "examples/neo/stardust.json5"), "utf8");
  const src = env.NEO_SRC || "/tmp/NeoAgent";
  try {
    const local = await readFile(path.join(src, "config/config.json5"), "utf8");
    return { text: overlayLocalNeoConfig(example, local), fromLocal: true };
  } catch {
    return { text: example, fromLocal: false };
  }
}

function filled(value: string | null | undefined): string | null {
  if (value == null) return null;
  const text = value.trim();
  return text ? text : null;
}

function field(body: string, name: string): string | null {
  const matched = new RegExp(`(?:^|[,{\\n])\\s*${name}\\s*:\\s*("(?:\\\\.|[^"\\\\])*"|'(?:\\\\.|[^'\\\\])*')`).exec(body);
  const token = matched?.[1];
  if (!token) return null;
  return unquote(token);
}

function unquote(token: string): string {
  const quote = token[0];
  const inner = token.slice(1, -1);
  if (quote === '"') {
    try {
      return JSON.parse(token) as string;
    } catch {
      return inner;
    }
  }
  return inner.replace(/\\'/g, "'").replace(/\\\\/g, "\\");
}

function setField(body: string, name: string, value: string): string {
  const re = new RegExp(`(^|[,{\\n])(\\s*${name}\\s*:\\s*)("(?:\\\\.|[^"\\\\])*"|'(?:\\\\.|[^'\\\\])*')`);
  const literal = JSON.stringify(value);
  if (re.test(body)) return body.replace(re, `$1$2${literal}`);
  return body.replace(/^(\s*\{)/, `$1\n    ${name}: ${literal},`);
}

function replaceObject(target: string, source: string, key: string): string {
  const incoming = objectSlice(source, key);
  if (!incoming) return target;
  const current = objectSpan(target, key);
  if (!current) return insertBeforeRootEnd(target, incoming);
  return target.slice(0, current.keyStart) + incoming + target.slice(current.end);
}

function insertBeforeRootEnd(text: string, insertion: string): string {
  const end = text.lastIndexOf("}");
  if (end < 0) return `${text}\n${insertion}\n`;
  const lead = text.slice(0, end).replace(/\s*$/, "");
  const sep = lead.endsWith(",") || lead.endsWith("{") ? "\n" : ",\n";
  return `${lead}${sep}  ${insertion.trim()}\n${text.slice(end)}`;
}

function objectBody(source: string, key: string): string | null {
  const span = objectSpan(source, key);
  if (!span) return null;
  return source.slice(span.bodyStart, span.end);
}

function objectSlice(source: string, key: string): string | null {
  const span = objectSpan(source, key);
  if (!span) return null;
  return source.slice(span.keyStart, span.end);
}

function objectSpan(source: string, key: string): { keyStart: number; bodyStart: number; end: number } | null {
  const re = new RegExp(`(?:^|[\\n,{])\\s*(${key}\\s*:)`);
  const matched = re.exec(source);
  const label = matched?.[1];
  if (!matched || matched.index === undefined || !label) return null;
  const keyStart = matched.index + matched[0].length - label.length;
  let i = keyStart + label.length;
  while (i < source.length && /\s/.test(source.charAt(i))) i += 1;
  if (source.charAt(i) !== "{") return null;
  return { keyStart, bodyStart: i, end: scanObjectEnd(source, i) };
}

function scanObjectEnd(source: string, open: number): number {
  let depth = 0;
  let mode: "code" | "line" | "block" | "str" = "code";
  let quote = "";
  for (let i = open; i < source.length; i += 1) {
    const c = source[i];
    const next = source[i + 1];
    if (mode === "line") {
      if (c === "\n") mode = "code";
      continue;
    }
    if (mode === "block") {
      if (c === "*" && next === "/") {
        mode = "code";
        i += 1;
      }
      continue;
    }
    if (mode === "str") {
      if (c === "\\") {
        i += 1;
        continue;
      }
      if (c === quote) mode = "code";
      continue;
    }
    if (c === "/" && next === "/") {
      mode = "line";
      i += 1;
      continue;
    }
    if (c === "/" && next === "*") {
      mode = "block";
      i += 1;
      continue;
    }
    if (c === '"' || c === "'") {
      mode = "str";
      quote = c;
      continue;
    }
    if (c === "{") depth += 1;
    if (c === "}") {
      depth -= 1;
      if (depth === 0) return i + 1;
    }
  }
  throw new Error("配置里的括号不匹配");
}
