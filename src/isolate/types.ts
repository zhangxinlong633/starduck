import type { IsolationMode, JobRecord } from "../model.js";

export type RunRequest = {
  job: JobRecord;
  payload: Buffer | null;
  signal: AbortSignal;
  onLog: (chunk: string) => void;
  shell?: string | null;
  command?: string[] | null;
  extraEnv?: Record<string, string>;
  workspace?: string;
};

export type RunResult = {
  exitCode: number;
  timedOut: boolean;
  isolation: IsolationMode;
  log: string;
  result: Buffer;
};

export interface Isolate {
  readonly name: IsolationMode;
  run(req: RunRequest): Promise<RunResult>;
}
