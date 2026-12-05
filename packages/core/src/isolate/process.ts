import { spawn, type ChildProcess } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import type { RunRequest, RunResult } from "./types.js";

const LOG_LIMIT = 256_000;

/**
 * 每个任务 fork/exec 一个子进程。
 * shell 用 /bin/sh -c。command 数组直接 exec，所以子进程可以是 shell、Python 或任意二进制。
 * 不继承 worker 的环境变量，只把 PATH 传下去，方便在 macOS 上找到本机命令。
 */
export class ProcessIsolate {
  readonly name = "process" as const;

  async run(req: RunRequest): Promise<RunResult> {
    const owned = !req.workspace;
    const dir = req.workspace ?? (await mkdtemp(path.join(tmpdir(), "stardust-")));
    try {
      const payloadPath = path.join(dir, "payload");
      const resultPath = path.join(dir, "result");
      await writeFile(payloadPath, req.payload ?? Buffer.alloc(0));
      const stdout: Buffer[] = [];
      const stderr: Buffer[] = [];
      let timedOut = false;
      const child = spawn(commandOf(req), argsOf(req), {
        cwd: dir,
        env: taskEnv(req, payloadPath, resultPath),
        stdio: ["ignore", "pipe", "pipe"],
      });
      applyLimits(child, req.job.memoryMaxMb, req.job.cpuMaxSec);
      const killer = () => child.kill("SIGKILL");
      if (req.signal.aborted) killer();
      else req.signal.addEventListener("abort", killer, { once: true });
      const timer = setTimeout(() => {
        timedOut = true;
        killer();
      }, req.job.timeoutSec * 1000);
      child.stdout?.on("data", (buf: Buffer) => {
        stdout.push(buf);
        req.onLog(buf.toString("utf8"));
      });
      child.stderr?.on("data", (buf: Buffer) => {
        stderr.push(buf);
        req.onLog(buf.toString("utf8"));
      });
      const exitCode = await new Promise<number>((resolve, reject) => {
        child.on("error", (err: NodeJS.ErrnoException) => {
          if (err.code === "ENOENT") resolve(127);
          else reject(err);
        });
        child.on("exit", (code) => resolve(code ?? 1));
      });
      clearTimeout(timer);
      req.signal.removeEventListener("abort", killer);
      const outText = Buffer.concat(stdout).toString("utf8");
      const errText = Buffer.concat(stderr).toString("utf8");
      const log = clip(timedOut ? `${outText}${errText}\n任务超时\n` : `${outText}${errText}`);
      let result = Buffer.alloc(0);
      try {
        result = await readFile(resultPath);
      } catch {
        result = Buffer.alloc(0);
      }
      if (result.length === 0) result = Buffer.from(outText);
      return {
        exitCode: timedOut ? 124 : exitCode,
        timedOut,
        isolation: "process",
        log,
        result,
      };
    } finally {
      if (owned) await rm(dir, { recursive: true, force: true });
    }
  }
}

function applyLimits(child: ChildProcess, memoryMaxMb: number | null, cpuMaxSec: number | null): void {
  if (process.platform !== "linux" || !child.pid) return;
  if (!memoryMaxMb && !cpuMaxSec) return;
  const args = ["--pid", String(child.pid)];
  if (memoryMaxMb) args.push(`--as=${memoryMaxMb * 1024 * 1024}`);
  if (cpuMaxSec) args.push(`--cpu=${cpuMaxSec}`);
  const limiter = spawn("prlimit", args, { stdio: "ignore" });
  limiter.on("error", () => undefined);
  limiter.unref();
}

function commandOf(req: RunRequest): string {
  const shell = req.shell !== undefined ? req.shell : req.job.shell;
  if (shell !== null) return "/bin/sh";
  const command = req.command !== undefined ? req.command : req.job.command;
  return command?.[0] ?? "/bin/false";
}

function argsOf(req: RunRequest): string[] {
  const shell = req.shell !== undefined ? req.shell : req.job.shell;
  if (shell !== null) return ["-c", shell];
  const command = req.command !== undefined ? req.command : req.job.command;
  return command?.slice(1) ?? [];
}

export function taskEnv(req: RunRequest, payloadPath: string, resultPath: string): NodeJS.ProcessEnv {
  const pathValue = [process.env.PATH, "/opt/homebrew/bin", "/usr/local/bin", "/usr/bin", "/bin"].filter(Boolean).join(":");
  return {
    PATH: pathValue,
    HOME: path.dirname(payloadPath),
    TMPDIR: path.dirname(payloadPath),
    STARDUST_JOB_ID: req.job.id,
    STARDUST_ATTEMPT: String(req.job.attempt),
    STARDUST_PAYLOAD: payloadPath,
    STARDUST_RESULT: resultPath,
    ...req.extraEnv,
    ...req.job.env,
  };
}

function clip(text: string): string {
  if (text.length <= LOG_LIMIT) return text;
  return `${text.slice(0, LOG_LIMIT)}\n…日志被截断\n`;
}
