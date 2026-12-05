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
  /** `HH:MM`，按 UTC。有它时不再看 intervalSec。 */
  dailyAt?: string | null;
  /** 为 true 时跳过 UTC 周六和周日。 */
  weekdays?: boolean;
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
      if (cron.weekdays && weekend(now)) continue;
      const daily = cron.dailyAt ?? null;
      if (daily) {
        if (!dailyDue(daily, now, cron.lastRunAt)) continue;
      } else if (now - cron.lastRunAt < cron.intervalSec * 1000) continue;
      const slot = daily ? new Date(now).toISOString().slice(0, 10) : Math.floor(now / (cron.intervalSec * 1000));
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

function weekend(now: number): boolean {
  const day = new Date(now).getUTCDay();
  return day === 0 || day === 6;
}

function dailyDue(dailyAt: string, now: number, lastRunAt: number): boolean {
  const match = /^(\d{2}):(\d{2})$/.exec(dailyAt);
  if (!match) return false;
  const hour = Number(match[1]);
  const minute = Number(match[2]);
  if (hour > 23 || minute > 59) return false;
  const date = new Date(now);
  const minutes = date.getUTCHours() * 60 + date.getUTCMinutes();
  if (minutes < hour * 60 + minute) return false;
  const day = date.toISOString().slice(0, 10);
  const lastDay = lastRunAt > 0 ? new Date(lastRunAt).toISOString().slice(0, 10) : "";
  return day !== lastDay;
}
