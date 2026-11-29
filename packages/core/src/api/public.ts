import type { JobRecord } from "../model.js";

/** 任务接口和 MCP 都不把密钥交回去。调度进程自己的记录里仍然留着。 */
export function publicJob(job: JobRecord): JobRecord {
  if (!job.llm?.apiKey) return job;
  return { ...job, llm: { ...job.llm, apiKey: null } };
}

export function redactConfigText(text: string): string {
  return text.replace(/api_key\s*:\s*(?:"[^"]*"|'[^']*')/g, 'api_key: "••••"');
}
