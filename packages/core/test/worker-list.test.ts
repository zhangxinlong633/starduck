import { describe, expect, it } from "bun:test";
import { Catalog } from "../src/coord/catalog.js";
import { JobStore } from "../src/coord/store.js";
import { MemoryObjectStore, type ListPage, type PutConditions, type StoredObject } from "../src/s3/store.js";
import { parseListObjects } from "../src/s3/xml.js";

class CountingStore extends MemoryObjectStore {
  gets = 0;
  lists = 0;
  override async get(bucket: string, key: string): Promise<StoredObject | null> {
    this.gets += 1;
    return super.get(bucket, key);
  }
  override async list(bucket: string, prefix: string, opts?: { maxKeys?: number; startAfter?: string }): Promise<ListPage> {
    this.lists += 1;
    return super.list(bucket, prefix, opts);
  }
  override async put(bucket: string, key: string, body: Buffer, conditions?: PutConditions) {
    return super.put(bucket, key, body, conditions);
  }
  reset(): void {
    this.gets = 0;
    this.lists = 0;
  }
}

async function fleet(count: number, now: () => number, opts: { workersCacheMs?: number; retireMs?: number } = {}) {
  const objects = new CountingStore();
  await objects.ensureBucket("stardust");
  const writer = new Catalog(objects, "stardust", now);
  for (let i = 0; i < count; i += 1) await writer.beat(`w-${String(i).padStart(3, "0")}`, null);
  const reader = new Catalog(objects, "stardust", now, opts);
  objects.reset();
  return { objects, writer, reader };
}

describe("工人清单", () => {
  it("列表里带 ETag", () => {
    const xml = `<ListBucketResult><IsTruncated>false</IsTruncated>
      <Contents><Key>workers/a/heartbeat.json</Key><ETag>"aa"</ETag></Contents>
      <Contents><Key>workers/a/drain</Key><ETag>&quot;bb&quot;</ETag></Contents></ListBucketResult>`;
    expect(parseListObjects(xml).etags).toEqual({ "workers/a/heartbeat.json": "aa", "workers/a/drain": "bb" });
  });

  it("200 台：缓存期内重复读不再访问存储，并发读只扫一次", async () => {
    let now = 1_000_000;
    const { objects, reader } = await fleet(200, () => now, { workersCacheMs: 2000 });
    const rows = await Promise.all(Array.from({ length: 10 }, () => reader.workers()));
    expect(rows.every((list) => list.length === 200)).toBe(true);
    expect(objects.lists).toBe(1);
    expect(objects.gets).toBe(200);
    objects.reset();
    now += 1000;
    await reader.workers();
    expect(objects.lists + objects.gets).toBe(0);
  });

  it("过了缓存期只重读变过的心跳", async () => {
    let now = 1_000_000;
    const { objects, writer, reader } = await fleet(200, () => now, { workersCacheMs: 2000 });
    await reader.workers();
    now += 3000;
    for (let i = 0; i < 5; i += 1) await writer.beat(`w-${String(i).padStart(3, "0")}`, "job");
    objects.reset();
    const rows = await reader.workers();
    expect(objects.lists).toBe(1);
    expect(objects.gets).toBe(5);
    expect(rows.filter((row) => row.currentJob === "job").length).toBe(5);
  });

  it("排空状态从列表推出，不逐台读取", async () => {
    let now = 1_000_000;
    const { objects, reader } = await fleet(3, () => now);
    const jobs = new JobStore({ objects, bucket: "stardust" });
    await jobs.setDrain("w-001", true);
    objects.reset();
    const rows = await reader.workers();
    expect(rows.find((row) => row.id === "w-001")?.drain).toBe(true);
    expect(rows.find((row) => row.id === "w-000")?.drain).toBe(false);
    expect(objects.gets).toBe(3);
  });

  it("心跳超过退役期的工人移出清单，留在退役记录里", async () => {
    let now = 1_000_000;
    const { objects, writer, reader } = await fleet(2, () => now, { retireMs: 3_600_000 });
    now += 3_600_001;
    await writer.beat("w-000", null);
    const rows = await reader.workers();
    expect(rows.map((row) => row.id)).toEqual(["w-000"]);
    expect(await objects.get("stardust", "workers/w-001/heartbeat.json")).toBeNull();
    const retired = await reader.retiredWorkers();
    expect(retired.map((row) => row.id)).toEqual(["w-001"]);
    expect(retired[0]?.retiredAt).toBeDefined();
  });

  it("退役的工人重新上线后回到清单", async () => {
    let now = 1_000_000;
    const { writer, reader } = await fleet(1, () => now, { retireMs: 1000, workersCacheMs: 0 });
    now += 2000;
    expect(await reader.workers()).toEqual([]);
    await writer.beat("w-000", null);
    expect((await reader.workers()).map((row) => row.id)).toEqual(["w-000"]);
  });
});
