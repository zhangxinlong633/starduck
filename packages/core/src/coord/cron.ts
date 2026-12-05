import type { JobStore } from "./store.js";
import type { ObjectStore } from "../s3/store.js";

export type CronJob = {
  schema: 1;
  id: string;
  intervalSec: number;
  shell: string | null;
  command: string[] | null;
  program: string | null;
  lastRunAt: number;
};

export class CronStore {
  constructor(
    private objects: ObjectStore,
    private bucket: string,
  ) {}

  async save(job: CronJob): Promise<void> {
    await this.objects.put(this.bucket, key(job.id), Buffer.from(JSON.stringify(job)));
  }

  async remove(id: string): Promise<void> {
    await this.objects.delete(this.bucket, key(id));
  }

  async list(): Promise<CronJob[]> {
    const page = await this.objects.list(this.bucket, "cron/", { maxKeys: 200 });
    const rows: CronJob[] = [];
    for (const item of page.keys) {
      const obj = await this.objects.get(this.bucket, item);
      if (!obj) continue;
      try {
        rows.push(JSON.parse(obj.body.toString("utf8")) as CronJob);
      } catch {
        continue;
      }
    }
    return rows;
  }

  async tick(now: number, jobs: JobStore): Promise<number> {
    let started = 0;
    for (const cron of await this.list()) {
      if (now - cron.lastRunAt < cron.intervalSec * 1000) continue;
      const slot = Math.floor(now / (cron.intervalSec * 1000));
      await jobs.submit({
        idempotencyKey: `cron/${cron.id}/${slot}`,
        shell: cron.shell,
        command: cron.command,
        program: cron.program ? { name: cron.program, version: null } : null,
        args: [],
        llm: null,
        env: {},
        timeoutSec: 30,
        maxAttempts: 1,
        visibilityTimeoutSec: 60,
        payloadText: null,
        caller: `cron:${cron.id}`,
      });
      cron.lastRunAt = now;
      await this.save(cron);
      started += 1;
    }
    return started;
  }
}

function key(id: string): string {
  return `cron/${id}.json`;
}
