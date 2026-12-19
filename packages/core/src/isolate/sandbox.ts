import { realpathSync } from "node:fs";
import { homedir } from "node:os";
import path from "node:path";

/**
 * macOS Seatbelt。fork 仍会复制父进程。
 * 在 exec 之前套上默认拒绝：家目录不能读，任务目录以外不能写。
 * 规则按书写顺序，后写的覆盖先写的。
 */
export function seatbeltWrap(workspace: string, command: string, args: string[]): { file: string; args: string[] } {
  if (process.platform !== "darwin") return { file: command, args };
  let root = workspace;
  try {
    root = realpathSync(workspace);
  } catch {
    root = workspace;
  }
  const profile = seatbeltProfile(root, [command, process.execPath, ...args]);
  return { file: "/usr/bin/sandbox-exec", args: ["-p", profile, command, ...args] };
}

export function seatbeltProfile(workspace: string, binaries: string[]): string {
  const home = realpathOr(homedir()) ?? homedir();
  const allowRead = new Set<string>();
  for (const binary of binaries) {
    const root = installRoot(binary);
    if (root) allowRead.add(root);
  }
  allowRead.add(workspace);
  const reads = [...allowRead].map((item) => `(subpath ${quote(item)})`).join(" ");
  return `(version 1)
(deny default)
(allow process*)
(allow signal)
(allow sysctl-read)
(allow mach-lookup)
(allow ipc-posix*)
(allow file-ioctl)
(allow file-read-metadata)
(allow network-outbound)
(allow file-read*)
(deny file-read* (subpath ${quote(home)}))
(deny file-write*)
(allow file-read* file-write* ${reads})
(allow file-write-data (literal "/dev/dtracehelper") (literal "/dev/null"))
`;
}

function installRoot(binary: string): string | null {
  const real = realpathOr(binary);
  if (!real) return null;
  const dir = path.dirname(real);
  const root = path.basename(dir) === "bin" ? path.dirname(dir) : dir;
  if (root === "/" || root.split("/").length < 3) return null;
  return root;
}

function realpathOr(target: string): string | null {
  try {
    return realpathSync(target);
  } catch {
    return null;
  }
}

function quote(value: string): string {
  return `"${value.replace(/\\/g, "\\\\").replace(/"/g, '\\"')}"`;
}
