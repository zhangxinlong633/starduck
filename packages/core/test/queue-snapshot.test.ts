import { describe, expect, it } from "bun:test";
import { ChordQueue } from "../src/queue/chord.js";
import type { QueueItem } from "../src/queue/memory.js";
import type { JobRecord } from "../src/model.js";
import { MemoryObjectStore } from "../src/s3/store.js";

function job(id: string, status: JobRecord["status"] = "queued"): JobRecord {
  return {
    schema: 1,
    id,
    idempotencyKey: id,
    status,
    shell: "echo hi",
    command: null,
    program: null,
    args: [],
    llm: null,
    env: {},
    timeoutSec: 30,
    maxAttempts: 1,
    attempt: status === "running" ? 1 : 0,
    visibilityTimeoutSec: 30,
    createdAt: "2026-12-03T00:00:00.000Z",
    updatedAt: "2026-12-03T00:00:00.000Z",
    lease: status === "running" ? { owner: "node1", token: "t", expiresAt: "2099-01-01T00:00:00.000Z" } : null,
    lastError: null,
    exitCode: null,
    isolation: null,
    payloadKey: null,
    logKey: `jobs/${id}/log`,
    resultKey: `jobs/${id}/result`,
    errorKey: `jobs/${id}/error`,
    queueKey: null,
    priority: 0,
    notBefore: null,
    caller: null,
    dependsOn: [],
    callbackUrl: null,
    label: null,
    memoryMaxMb: null,
    cpuMaxSec: null,
  };
}

describe("队列快照", () => {
  it("停机快照在新进程里能领回来，正在跑的任务重新排队", async () => {
    const peers = [{ id: "node1", url: "http://127.0.0.1:19770" }];
    const objects = new MemoryObjectStore();
    await objects.ensureBucket("stardust");
    const running = job("job_run", "running");
    const waiting = job("job_wait");
    await objects.put("stardust", "jobs/job_run/record.json", Buffer.from(JSON.stringify(running)));
    await objects.put("stardust", "jobs/job_wait/record.json", Buffer.from(JSON.stringify(waiting)));

    const first = new ChordQueue(peers, "node1");
    await first.listen(19770, "127.0.0.1");
    const held: QueueItem = { id: running.id, job: running, etag: "stale", kind: "wakeup", readyAt: 0 };
    const queued: QueueItem = { id: waiting.id, job: waiting, etag: "stale", kind: "wakeup", readyAt: 0 };
    await first.push(held, 0);
    await first.push(queued, 0);
    expect(await first.persist(objects, "stardust")).toBe(2);
    await first.close();

    const second = new ChordQueue(peers, "node1");
    await second.listen(19770, "127.0.0.1");
    expect(await second.restore(objects, "stardust", 1_700_000_000_000)).toBe(2);
    const ids: string[] = [];
    for (;;) {
      const item = await second.pop(1_700_000_000_000);
      if (!item) break;
      ids.push(item.id);
      await second.ack(item.id);
    }
    expect(ids.sort()).toEqual(["job_run", "job_wait"]);
    const record = await objects.get("stardust", "jobs/job_run/record.json");
    expect(JSON.parse(record!.body.toString("utf8")).status).toBe("queued");
    await second.close();
  });
});
