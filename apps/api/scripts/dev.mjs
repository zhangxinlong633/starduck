import { spawn } from "node:child_process";
import { existsSync, rmSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const dist = join(root, "dist", "main.js");
if (existsSync(join(root, "dist"))) rmSync(join(root, "dist"), { recursive: true, force: true });
const first = spawn("tsc", ["-p", "tsconfig.build.json"], { cwd: root, stdio: "inherit" });
const code = await new Promise((resolve) => first.on("exit", resolve));
if (code !== 0 || !existsSync(dist)) process.exit(code || 1);
const app = spawn("bun", ["--watch", dist], { cwd: root, stdio: "inherit", env: process.env });
const stop = () => app.kill("SIGTERM");
process.on("SIGINT", stop);
process.on("SIGTERM", stop);
await new Promise((resolve) => app.on("exit", resolve));
