import { access } from "node:fs/promises";
import { constants } from "node:fs";
import { homedir } from "node:os";
import path from "node:path";

/**
 * dleveldb 是可选的本机热 KV。没有它也能跑。
 * 找到二进制时只把路径告诉子进程，不在这里建库、也不把它当成跨节点的事实来源。
 */
export async function dleveldbEnv(env: NodeJS.ProcessEnv = process.env): Promise<Record<string, string>> {
  if (env.STARDUST_DLEVELDB === "0") return {};
  let bin = env.STARDUST_DLEVELDB_BIN || "";
  if (!bin) bin = (await findBin(env.PATH ?? "")) ?? "";
  const dir = env.STARDUST_DLEVELDB && env.STARDUST_DLEVELDB !== "0"
    ? env.STARDUST_DLEVELDB
    : bin
      ? path.join(homedir(), ".stardust", "dleveldb")
      : "";
  if (!dir && !bin) return {};
  const out: Record<string, string> = {};
  if (dir) out.STARDUST_DLEVELDB = dir;
  if (bin) out.STARDUST_DLEVELDB_BIN = bin;
  return out;
}

async function findBin(pathValue: string): Promise<string | null> {
  for (const dir of pathValue.split(":")) {
    if (!dir) continue;
    const candidate = path.join(dir, "dleveldb");
    try {
      await access(candidate, constants.X_OK);
      return candidate;
    } catch {
      continue;
    }
  }
  return null;
}
