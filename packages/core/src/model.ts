export const JOB_STATUSES = ["queued", "running", "succeeded", "failed", "cancelled"] as const;
export type JobStatus = (typeof JOB_STATUSES)[number];
export type IsolationMode = "process";

export type JobLease = {
  owner: string;
  token: string;
  expiresAt: string;
};

export type ProgramRef = {
  name: string;
  version: string | null;
};

export type LlmSettings = {
  baseUrl: string | null;
  model: string | null;
  apiKey: string | null;
};

export type JobRecord = {
  schema: 1;
  id: string;
  idempotencyKey: string;
  status: JobStatus;
  shell: string | null;
  command: string[] | null;
  program: ProgramRef | null;
  args: string[];
  llm: LlmSettings | null;
  env: Record<string, string>;
  timeoutSec: number;
  maxAttempts: number;
  attempt: number;
  visibilityTimeoutSec: number;
  createdAt: string;
  updatedAt: string;
  lease: JobLease | null;
  lastError: string | null;
  exitCode: number | null;
  isolation: IsolationMode | null;
  payloadKey: string | null;
  logKey: string;
  resultKey: string;
  errorKey: string;
  queueKey: string | null;
  priority: number;
  notBefore: string | null;
  caller: string | null;
  dependsOn: string[];
  callbackUrl: string | null;
  label: string | null;
  memoryMaxMb: number | null;
  cpuMaxSec: number | null;
  namespace?: string | null;
  conflicts?: string[];
};

export type SubmitInput = {
  idempotencyKey: string;
  shell: string | null;
  command: string[] | null;
  program: ProgramRef | null;
  args: string[];
  llm: LlmSettings | null;
  env: Record<string, string>;
  timeoutSec: number;
  maxAttempts: number;
  visibilityTimeoutSec: number;
  payloadText: string | null;
  priority?: number;
  delaySec?: number;
  caller?: string | null;
  dependsOn?: string[];
  callbackUrl?: string | null;
  label?: string | null;
  memoryMaxMb?: number | null;
  cpuMaxSec?: number | null;
  namespace?: string | null;
};

export type IdempotencyRecord = {
  schema: 1;
  jobId: string;
  idempotencyKey: string;
  createdAt: string;
};

export type QueueMarker = {
  readyAt: number;
};

export type AttemptRecord = {
  schema: 1;
  attempt: number;
  status: "succeeded" | "failed" | "queued";
  exitCode: number | null;
  error: string | null;
  at: string;
};

export function isTerminal(status: JobStatus): boolean {
  return status === "succeeded" || status === "failed" || status === "cancelled";
}

export function claimable(job: JobRecord, now: number): boolean {
  if (job.status === "queued") return true;
  if (job.status !== "running") return false;
  if (!job.lease) return true;
  return Date.parse(job.lease.expiresAt) <= now;
}
