import { createServer } from "node:http";
import { describe, expect, it } from "bun:test";
import { openRuntime, probeS3dfs } from "../src/boot.js";
import { loadConfig } from "../src/config.js";
import type { JobRecord } from "../src/model.js";
import { ChordQueue, replicaOf, successor } from "../src/queue/chord.js";
import type { QueueItem } from "../src/queue/memory.js";

function item(id: string): QueueItem {
  return { id, job: { id } as JobRecord, etag: "e", kind: "wakeup", readyAt: 0 };
}

describe("队列副本和令牌", () => {
  it("主键不在时从后继领走，两边都不在时返回空", async () => {
    const peers = [
      { id: "a", url: "http://127.0.0.1:19781" },
      { id: "b", url: "http://127.0.0.1:19782" },
    ];
    const owner = successor(peers, "ule/rt");
    const replica = replicaOf(peers, "ule/rt")!;
    const primary = new ChordQueue(peers, owner.id);
    const secondary = new ChordQueue(peers, replica.id);
    await primary.listen(owner.id === "a" ? 19781 : 19782, "127.0.0.1");
    await secondary.listen(replica.id === "a" ? 19781 : 19782, "127.0.0.1");
    const client = new ChordQueue(peers, "client");
    await client.push(item("job_fail"), 0);
    await primary.close();

    const taken = await client.pop(0);
    expect(taken?.id).toBe("job_fail");
    await secondary.close();
    expect(await client.pop(0)).toBeNull();
  });

  it("没写快照时，主键起来能从后继把任务拿回来", async () => {
    const peers = [
      { id: "a", url: "http://127.0.0.1:19783" },
      { id: "b", url: "http://127.0.0.1:19784" },
    ];
    const owner = successor(peers, "ule/rt");
    const replica = replicaOf(peers, "ule/rt")!;
    const primary = new ChordQueue(peers, owner.id);
    const secondary = new ChordQueue(peers, replica.id);
    const ownerPort = owner.id === "a" ? 19783 : 19784;
    await primary.listen(ownerPort, "127.0.0.1");
    await secondary.listen(replica.id === "a" ? 19783 : 19784, "127.0.0.1");
    const client = new ChordQueue(peers, "client");
    await client.push(item("job_back"), 0);
    await primary.close();

    const restarted = new ChordQueue(peers, owner.id);
    await restarted.listen(ownerPort, "127.0.0.1");
    expect(await restarted.adoptFromReplica(0)).toBe(1);
    expect((await client.pop(0))?.id).toBe("job_back");
    await restarted.close();
    await secondary.close();
  });

  it("队列口带上和 API 一样的令牌", async () => {
    const peers = [{ id: "solo", url: "http://127.0.0.1:19785" }];
    const queue = new ChordQueue(peers, "solo", undefined, "queue-token");
    await queue.listen(19785, "127.0.0.1");
    const denied = await fetch("http://127.0.0.1:19785/queue/pop", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ now: 0, policy: "ule/rt" }),
    });
    expect(denied.status).toBe(401);
    const authed = new ChordQueue(peers, "other", undefined, "queue-token");
    await authed.push(item("job_tok"), 0);
    expect((await authed.pop(0))?.id).toBe("job_tok");
    await queue.close();
  });
});

describe("上线配置", () => {
  it("没设保留时间时默认留 7 天，显式 0 是一直留着", () => {
    expect(loadConfig({}).retentionSec).toBe(7 * 24 * 3600);
    expect(loadConfig({ STARDUST_RETENTION_SEC: "0" }).retentionSec).toBe(0);
    expect(loadConfig({ STARDUST_TOKEN: "abc" }).mcpToken).toBe("abc");
  });

  it("生产模式没有令牌就不起进程", async () => {
    await expect(openRuntime({ STARDUST_REQUIRE_S3DFS: "1", S3DFS_API_URL: "http://127.0.0.1:9" })).rejects.toThrow(
      "STARDUST_TOKEN",
    );
  });

  it("503 但索引正常时算连得上", async () => {
    const server = createServer((_req, res) => {
      res.writeHead(503, { "content-type": "application/json" });
      res.end(JSON.stringify({ indexOk: true }));
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", () => resolve()));
    const address = server.address();
    const port = typeof address === "object" && address ? address.port : 0;
    const probe = await probeS3dfs(`http://127.0.0.1:${port}`, 2000);
    expect(probe.ok).toBe(true);
    expect(probe.indexOk).toBe(true);
    const down = await probeS3dfs("http://127.0.0.1:1", 200);
    expect(down.ok).toBe(false);
    await new Promise<void>((resolve) => server.close(() => resolve()));
  });
});

describe("队列对端热更新", () => {
  it("加一台后，不归本机的条目连同已领走的租约交给新持有方，后继补上副本", async () => {
    const a = { id: "qa", url: "http://127.0.0.1:19791" };
    const b = { id: "qb", url: "http://127.0.0.1:19792" };
    const solo = new ChordQueue([a], a.id);
    await solo.listen(19791, "127.0.0.1");
    const client = new ChordQueue([a], "client");
    const job = (id: string, kind: "wakeup" | "slice"): QueueItem => ({
      id,
      job: { id, visibilityTimeoutSec: 60 } as JobRecord,
      etag: "e",
      kind,
      readyAt: 0,
    });
    await client.push(job("rt1", "wakeup"), 0);
    await client.push(job("rt2", "wakeup"), 0);
    await client.push(job("ts1", "slice"), 0);
    const leased = await solo.pop(0);
    expect(leased).not.toBeNull();

    const both = [a, b];
    const joined = new ChordQueue(both, b.id);
    await joined.listen(19792, "127.0.0.1");
    expect(solo.setPeers(both)).toBe(true);
    expect(solo.setPeers([b, a])).toBe(false);
    client.setPeers(both);
    expect(successor(both, "ule/rt").id).toBe(b.id);
    expect((await solo.handoff(0)).moved).toBe(3);
    await joined.handoff(0);

    // 两台时每个策略在持有方和后继上各一份；本机只该留自己持有或做副本的。
    const depth = await client.depth();
    expect(depth.unreachable).toEqual([]);
    expect(depth.depth).toBe(3);
    expect(depth.leased).toBe(1);

    const ids: string[] = [];
    for (let i = 0; i < 3; i += 1) {
      const next = await client.pop(0);
      if (next) ids.push(next.id);
    }
    expect(ids.sort()).toEqual(["rt1", "rt2", "ts1"].filter((id) => id !== leased!.id).sort());
    // 已领走的那条到租约时间才回来，不会马上被别人领走。
    expect(await client.pop(30_000)).toBeNull();
    expect((await client.pop(61_000))?.id).toBe(leased!.id);
    await solo.close();
    await joined.close();
  });

  it("两边对端不一致时请求不会来回转", async () => {
    const a = { id: "ha", url: "http://127.0.0.1:19793" };
    const b = { id: "hb", url: "http://127.0.0.1:19794" };
    // a 只认 b，b 只认 a：各自都以为对方是持有方。
    const qa = new ChordQueue([b], a.id);
    const qb = new ChordQueue([a], b.id);
    await qa.listen(19793, "127.0.0.1");
    await qb.listen(19794, "127.0.0.1");
    const client = new ChordQueue([a], "client");
    await client.push(item("loop1"), 0);
    expect((await client.pop(0))?.id).toBe("loop1");
    await qa.close();
    await qb.close();
  });

  it("从对端文件读，坏文件保持原样", async () => {
    const { mkdtempSync, writeFileSync } = await import("node:fs");
    const { join } = await import("node:path");
    const { tmpdir } = await import("node:os");
    const { readQueuePeersFile } = await import("../src/queue/chord.js");
    const dir = mkdtempSync(join(tmpdir(), "peers-"));
    const file = join(dir, "peers");
    writeFileSync(file, "a=http://h1:9750/\nb=http://h2:9750\n");
    expect(readQueuePeersFile(file)).toEqual([
      { id: "a", url: "http://h1:9750" },
      { id: "b", url: "http://h2:9750" },
    ]);
    writeFileSync(file, "garbage");
    expect(readQueuePeersFile(file)).toBeNull();
    expect(readQueuePeersFile(join(dir, "missing"))).toBeNull();
  });
});
