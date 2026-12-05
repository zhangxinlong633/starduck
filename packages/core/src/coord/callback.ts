import { lookup } from "node:dns/promises";
import { isIP } from "node:net";
import { HttpError } from "../errors.js";

const BLOCKED_NAMES = new Set(["localhost", "localhost.localdomain", "metadata.google.internal"]);

export function callbackAllowList(raw: string | undefined): string[] {
  if (!raw) return [];
  return raw.split(",").map((item) => item.trim().toLowerCase()).filter(Boolean);
}

/** 内网、本机和元数据地址默认拒绝。允许名单里的主机名可以例外，169.254.169.254 始终拒绝。 */
export async function assertCallbackUrl(raw: string, allow: string[]): Promise<void> {
  let url: URL;
  try {
    url = new URL(raw);
  } catch {
    throw new HttpError(400, "callbackUrl 不是合法地址");
  }
  if (url.protocol !== "http:" && url.protocol !== "https:") throw new HttpError(400, "callbackUrl 要以 http:// 或 https:// 开头");
  if (url.username || url.password) throw new HttpError(400, "callbackUrl 不能带账号");
  const host = url.hostname.replace(/^\[|\]$/g, "").toLowerCase();
  const allowed = new Set(allow.map((item) => item.toLowerCase()));
  if (allowed.size > 0 && !allowed.has(host)) throw new HttpError(400, "callbackUrl 不在允许名单里");
  if (BLOCKED_NAMES.has(host) && !allowed.has(host)) throw new HttpError(400, "callbackUrl 不能指向本机或元数据地址");
  const addresses = isIP(host) ? [host] : (await lookup(host, { all: true })).map((item) => item.address);
  for (const address of addresses) {
    const kind = addressClass(address);
    if (kind === "metadata") throw new HttpError(400, "callbackUrl 不能指向元数据地址");
    if (kind === "private" && !allowed.has(host)) throw new HttpError(400, "callbackUrl 不能指向内网或本机");
  }
}

export async function postCallback(url: string, body: unknown, allow: string[]): Promise<boolean> {
  await assertCallbackUrl(url, allow);
  const payload = JSON.stringify(body);
  for (let attempt = 0; attempt < 3; attempt += 1) {
    try {
      const res = await fetch(url, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: payload,
        signal: AbortSignal.timeout(3000),
      });
      if (res.ok) return true;
    } catch {
      // 下一轮再试。三次都失败也不改任务状态。
    }
    if (attempt < 2) await new Promise((resolve) => setTimeout(resolve, 200));
  }
  return false;
}

function addressClass(ip: string): "metadata" | "private" | "public" {
  const value = ip.toLowerCase();
  if (value.startsWith("169.254.") || value === "169.254.169.254") return "metadata";
  if (value === "::1" || value === "0.0.0.0" || value === "::") return "private";
  if (value.startsWith("127.") || value.startsWith("10.") || value.startsWith("192.168.")) return "private";
  if (value.startsWith("fe80:") || value.startsWith("fc") || value.startsWith("fd")) return "private";
  const parts = value.split(".").map((item) => Number(item));
  if (parts.length === 4 && parts[0] === 172 && parts[1]! >= 16 && parts[1]! <= 31) return "private";
  if (value.startsWith("169.254.")) return "metadata";
  return "public";
}
