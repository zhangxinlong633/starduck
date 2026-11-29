import { spawn } from "node:child_process";
import { access, readFile } from "node:fs/promises";
import path from "node:path";
import type { Catalog } from "../coord/catalog.js";
import { loadNeoConfigText } from "../neo/llm.js";

export const NEO_PROGRAM = "neo";
export const NEO_VERSION = "1.0.0-sample";

/**
 * 桶里还没有 bin/neo 时，打一次包并登记。
 * NEO_SRC/config/config.json5 存在时，用它覆盖已登记配置里的模型和能力，密钥只进桶，不进仓库。
 */
export async function seedNeoProgram(catalog: Catalog, root = process.cwd()): Promise<boolean> {
  const { text: configText, fromLocal } = await loadNeoConfigText(root);
  const existing = await catalog.getProgram(NEO_PROGRAM);
  if (fromLocal) console.error("bin/neo 使用 NEO_SRC/config/config.json5 里的模型和能力配置");
  if (existing) {
    if (fromLocal) await catalog.writeConfig(existing.pointer.name, existing.release.version, configText);
    return false;
  }
  const tarball = path.join(root, "examples/neo/bundle.tgz");
  try {
    await access(tarball);
  } catch {
    await packNeo(root);
  }
  const artifact = await readFile(tarball);
  await catalog.publish({
    name: NEO_PROGRAM,
    version: NEO_VERSION,
    kind: "agent",
    runtime: "shell",
    entry: "run.sh",
    bundle: true,
    artifact,
    configPath: "config/stardust.json5",
    configText,
    env: {},
    args: ["dag", "run", "show_time"],
  });
  return true;
}

function packNeo(root: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const child = spawn("sh", [path.join(root, "scripts/pack-neo.sh")], {
      cwd: root,
      stdio: ["ignore", "ignore", "inherit"],
    });
    child.on("error", reject);
    child.on("exit", (code) => {
      if (code === 0) resolve();
      else reject(new Error(`pack-neo.sh 退出码 ${code ?? 1}`));
    });
  });
}
