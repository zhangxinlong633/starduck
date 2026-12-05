import { execFile } from "node:child_process";
import { chmod, mkdir, mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { Catalog, sha256, type ReleaseManifest } from "../coord/catalog.js";
import type { JobRecord } from "../model.js";
import { applyLlmOverride } from "../neo/llm.js";
import { dleveldbEnv } from "./dlevel.js";

const exec = promisify(execFile);

export type PreparedRun = {
  shell: string | null;
  command: string[] | null;
  env: Record<string, string>;
  workspace: string;
  sync: () => Promise<string[]>;
  cleanup: () => Promise<void>;
};

export async function prepareRun(opts: {
  catalog: Catalog;
  job: JobRecord;
  cacheRoot: string;
  s3Endpoint: string;
  bucket: string;
  kvUrl: string;
}): Promise<PreparedRun> {
  const workspace = await mkdtemp(path.join(tmpdir(), "stardust-job-"));
  const dataDir = path.join(workspace, "data");
  const jobDir = path.join(workspace, "job");
  const appDir = path.join(workspace, "app");
  await mkdir(dataDir, { recursive: true });
  await mkdir(jobDir, { recursive: true });
  await mkdir(appDir, { recursive: true });

  const programName = opts.job.program?.name ?? null;
  const sharedPrefix = programName ? `data/${programName}/` : null;
  if (sharedPrefix) await downloadPrefix(opts.catalog, sharedPrefix, dataDir);
  if (opts.job.attempt > 1) await downloadPrefix(opts.catalog, `data/jobs/${opts.job.id}/`, jobDir);

  let shell = opts.job.shell;
  let command = opts.job.command;
  let release: ReleaseManifest | null = null;
  let programDir = "";
  if (opts.job.program) {
    const version = opts.job.program.version;
    const loaded = version
      ? await opts.catalog.getRelease(opts.job.program.name, version)
      : (await opts.catalog.getProgram(opts.job.program.name))?.release ?? null;
    if (!loaded) throw new Error(`程序不存在: ${opts.job.program.name}${version ? `@${version}` : ""}`);
    release = loaded;
    programDir = await materialize(opts.catalog, loaded, opts.cacheRoot);
    const entry = path.join(programDir, loaded.entry);
    await chmod(entry, 0o755).catch(() => undefined);
    const args = opts.job.args.length > 0 ? opts.job.args : loaded.args;
    command = launch(loaded, entry, args);
    shell = null;
  }

  const hot = await dleveldbEnv();
  const env: Record<string, string> = {
    STARDUST_DATA: dataDir,
    STARDUST_JOB_DATA: jobDir,
    STARDUST_WORK: appDir,
    STARDUST_S3_ENDPOINT: opts.s3Endpoint,
    STARDUST_BUCKET: opts.bucket,
    STARDUST_KV_URL: opts.kvUrl,
    STARDUST_KV_NAMESPACE: programName ?? "default",
    ...hot,
    ...(release?.env ?? {}),
  };
  if (release) {
    env.STARDUST_PROGRAM = release.name;
    env.STARDUST_PROGRAM_VERSION = release.version;
    env.STARDUST_PROGRAM_DIR = programDir;
    const configText = await readProgramConfig(opts.catalog, release, programDir);
    if (configText !== null) {
      const merged = applyLlmOverride(configText, opts.job.llm, dataDir);
      const runtime = path.join(workspace, "runtime.json5");
      await writeFile(runtime, merged.text);
      env.NEO_CONFIG = runtime;
      env.STARDUST_CONFIG = runtime;
      if (merged.model) env.NEO_MODEL = merged.model;
      if (merged.apiKey) env.NEO_API_KEY = merged.apiKey;
    } else if (release.configPath) {
      env.STARDUST_CONFIG = path.join(programDir, release.configPath);
    }
  }

  return {
    shell,
    command,
    env,
    workspace,
    sync: async () => {
      const conflicts: string[] = [];
      if (sharedPrefix) conflicts.push(...(await uploadDir(opts.catalog, dataDir, sharedPrefix, opts.job.id)));
      await uploadDir(opts.catalog, jobDir, `data/jobs/${opts.job.id}/`);
      return conflicts;
    },
    cleanup: () => rm(workspace, { recursive: true, force: true }),
  };
}

async function readProgramConfig(catalog: Catalog, release: ReleaseManifest, programDir: string): Promise<string | null> {
  const sidecar = await catalog.readConfig(release.name, release.version);
  if (sidecar !== null) return sidecar;
  if (!release.configPath) return null;
  try {
    return await readFile(path.join(programDir, release.configPath), "utf8");
  } catch {
    return null;
  }
}

function launch(release: ReleaseManifest, entry: string, args: string[]): string[] {
  if (release.runtime === "shell") return ["/bin/sh", entry, ...args];
  if (release.runtime === "node") return [process.execPath, entry, ...args];
  if (release.runtime === "python") return ["python3", entry, ...args];
  return [entry, ...args];
}

async function materialize(catalog: Catalog, release: ReleaseManifest, cacheRoot: string): Promise<string> {
  const dest = path.join(cacheRoot, "bin", release.name, release.version);
  const stamp = path.join(dest, ".checksum");
  let cached = "";
  try {
    cached = (await readFile(stamp, "utf8")).trim();
  } catch {
    cached = "";
  }
  if (cached === release.checksum) return dest;
  await rm(dest, { recursive: true, force: true });
  await mkdir(dest, { recursive: true });
  const artifact = await catalog.readArtifact(release.name, release.version);
  const sum = sha256(artifact);
  if (sum !== release.checksum) throw new Error(`程序包校验失败: ${release.name}@${release.version}`);
  if (release.bundle) {
    const tarPath = path.join(dest, ".artifact.tgz");
    await writeFile(tarPath, artifact);
    await exec("tar", ["-xzf", tarPath, "-C", dest]);
    await rm(tarPath, { force: true });
  } else {
    await writeFile(path.join(dest, release.entry), artifact);
  }
  const sidecar = await catalog.readConfig(release.name, release.version);
  if (sidecar !== null && !release.configPath) {
    await writeFile(path.join(dest, "config"), sidecar);
  }
  await writeFile(stamp, release.checksum);
  return dest;
}

async function downloadPrefix(catalog: Catalog, prefix: string, dest: string): Promise<void> {
  const keys = await catalog.listData(prefix);
  for (const key of keys) {
    if (!key.startsWith(prefix) || key.endsWith("/")) continue;
    const rel = key.slice(prefix.length);
    if (!rel || rel.split("/").includes("..")) continue;
    const body = await catalog.getData(key);
    if (!body) continue;
    const file = path.join(dest, rel);
    await mkdir(path.dirname(file), { recursive: true });
    await writeFile(file, body);
  }
}

async function uploadDir(catalog: Catalog, dir: string, prefix: string, mergeJobId?: string): Promise<string[]> {
  const conflicts: string[] = [];
  const files = await walkFiles(dir);
  for (const file of files) {
    const rel = path.relative(dir, file).split(path.sep).join("/");
    if (!rel || rel.split("/").includes("..")) continue;
    const body = await readFile(file);
    if (!mergeJobId) {
      await catalog.putData(`${prefix}${rel}`, body);
      continue;
    }
    const created = await catalog.putDataNew(`${prefix}${rel}`, body);
    if (!created) {
      const key = `${prefix}conflicts/${mergeJobId}/${rel}`;
      await catalog.putData(key, body);
      conflicts.push(key);
    }
  }
  return conflicts;
}

async function walkFiles(dir: string): Promise<string[]> {
  let entries;
  try {
    entries = await readdir(dir, { withFileTypes: true });
  } catch {
    return [];
  }
  const out: string[] = [];
  for (const entry of entries) {
    if (entry.isSymbolicLink()) continue;
    const full = path.join(dir, entry.name);
    if (entry.isDirectory()) out.push(...(await walkFiles(full)));
    else if (entry.isFile()) out.push(full);
  }
  return out;
}
