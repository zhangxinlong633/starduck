import { generateKeyPairSync, type KeyObject } from "node:crypto";
import { describe, expect, it } from "bun:test";
import { Catalog } from "../src/coord/catalog.js";
import { NodeAuth, NodeSigner, issueCredential, publicKeyToBase64, signProof } from "../src/coord/node-auth.js";
import type { JobRecord } from "../src/model.js";
import { ChordQueue } from "../src/queue/chord.js";
import type { QueueItem } from "../src/queue/memory.js";
import { MemoryObjectStore } from "../src/s3/store.js";

const DAY = 86_400_000;

function keys(): { privateKey: KeyObject; publicKey: KeyObject } {
  return generateKeyPairSync("ed25519");
}

async function cluster(now: () => number = () => Date.now()) {
  const objects = new MemoryObjectStore();
  await objects.ensureBucket("stardust");
  const ca = keys();
  const auth = new NodeAuth(objects, "stardust", ca.publicKey, now, { revokedRefreshMs: 0 });
  /** 生成节点密钥，CA 签发凭证并登记，返回这台的 signer。 */
  const approve = async (nodeId: string, issuedAt = now()) => {
    const node = keys();
    await auth.putCredential(
      issueCredential(ca.privateKey, {
        nodeId,
        publicKey: publicKeyToBase64(node.publicKey),
        issuedAt,
        expiresAt: issuedAt + DAY,
      }),
    );
    const signer = new NodeSigner(auth, nodeId, node.privateKey, now);
    await signer.refresh(true);
    return signer;
  };
  return { objects, ca, auth, approve };
}

function item(id: string): QueueItem {
  return { id, job: { id } as JobRecord, etag: "e", kind: "wakeup", readyAt: 0 };
}

describe("节点凭证", () => {
  it("本集群 CA 签发、没过期才有效；别的 CA 签的、过期的都被拒", async () => {
    const { auth, approve, ca } = await cluster();
    const good = await approve("n1");
    expect((await good.refresh()).ok).toBe(true);

    const other = keys();
    const forged = issueCredential(other.privateKey, {
      nodeId: "n2",
      publicKey: publicKeyToBase64(keys().publicKey),
      issuedAt: Date.now(),
      expiresAt: Date.now() + DAY,
    });
    expect(await auth.checkCredential(forged)).toMatchObject({ ok: false, reason: expect.stringContaining("CA") });
    await expect(auth.putCredential(forged)).rejects.toThrow("CA");

    const expired = issueCredential(ca.privateKey, {
      nodeId: "n3",
      publicKey: publicKeyToBase64(keys().publicKey),
      issuedAt: Date.now() - 2 * DAY,
      expiresAt: Date.now() - DAY,
    });
    expect(await auth.checkCredential(expired)).toMatchObject({ ok: false, reason: expect.stringContaining("过期") });
  });

  it("吊销只作废之前签发的凭证，重新批准后照常可用", async () => {
    let t = 1_000_000;
    const { auth, approve } = await cluster(() => t);
    const before = await approve("n1");
    t += 10;
    await auth.revoke("n1", t);
    expect(await before.refresh(true)).toMatchObject({ ok: false });
    t += 10;
    const after = await approve("n1");
    expect((await after.refresh(true)).ok).toBe(true);
  });

  it("签名用的私钥和凭证里的公钥不配对时被拒", async () => {
    const { auth, approve } = await cluster();
    const real = await approve("n1");
    const stolen = real.proof("pop\nule/ts")!;
    const thief = keys();
    const replayed = signProof(thief.privateKey, stolen.credential, "pop\nule/ts", Date.now());
    expect(await auth.check(stolen, "pop\nule/ts")).toMatchObject({ ok: true, nodeId: "n1" });
    expect(await auth.check(replayed, "pop\nule/ts")).toMatchObject({ ok: false, reason: "请求签名不对" });
    expect(await auth.check(stolen, "pop\nule/rt")).toMatchObject({ ok: false });
  });

  it("另一台机器拿着同一编号的凭证，本机 signer 报编号被占", async () => {
    const { auth, approve } = await cluster();
    await approve("n1");
    const mine = new NodeSigner(auth, "n1", keys().privateKey);
    expect(await mine.refresh(true)).toMatchObject({ ok: false, reason: expect.stringContaining("不是本机密钥") });
  });
});

describe("领取要凭证", () => {
  it("没批准的不能领，批准的能领，吊销后 10 秒内被拒", async () => {
    const { auth, approve } = await cluster();
    const peers = [{ id: "q", url: "http://127.0.0.1:19791" }];
    const owner = new ChordQueue(peers, "q");
    owner.auth = { verifier: auth };
    await owner.listen(19791, "127.0.0.1");
    try {
      const submitter = new ChordQueue(peers, "api");
      await submitter.push(item("job_a"), 0);
      await submitter.push(item("job_b"), 0);

      const stranger = new ChordQueue(peers, "stranger");
      await expect(stranger.pop(0)).rejects.toThrow("没有节点凭证");

      const worker = new ChordQueue(peers, "n1");
      const signer = await approve("n1");
      worker.auth = { signer };
      expect((await worker.pop(0))?.id).toBe("job_a");

      await auth.revoke("n1", Date.now());
      const started = Date.now();
      await expect(worker.pop(0)).rejects.toThrow("已被吊销");
      expect(Date.now() - started).toBeLessThan(10_000);
    } finally {
      await owner.close();
    }
  });
});

describe("标签和凭证绑定", () => {
  it("声明了凭证外的标签也领不到，改凭证里的标签会让签名失效", async () => {
    const { auth, ca } = await cluster();
    const node = keys();
    const credential = issueCredential(ca.privateKey, {
      nodeId: "n1",
      publicKey: publicKeyToBase64(node.publicKey),
      issuedAt: Date.now(),
      expiresAt: Date.now() + DAY,
      labels: ["cap.small"],
    });
    await auth.putCredential(credential);
    expect(await auth.checkCredential({ ...credential, labels: ["cap.small", "cap.big"] })).toMatchObject({ ok: false });

    const peers = [{ id: "q", url: "http://127.0.0.1:19792" }];
    const owner = new ChordQueue(peers, "q");
    owner.auth = { verifier: auth };
    await owner.listen(19792, "127.0.0.1");
    try {
      const submitter = new ChordQueue(peers, "api");
      await submitter.push({ ...item("job_big"), label: "cap.big" }, 0);
      await submitter.push({ ...item("job_small"), label: "cap.small" }, 0);
      const signer = new NodeSigner(auth, "n1", node.privateKey);
      await signer.refresh(true);
      const worker = new ChordQueue(peers, "n1");
      worker.auth = { signer };
      worker.labels = ["cap.big", "cap.small"];
      expect((await worker.pop(0))?.id).toBe("job_small");
      expect(await worker.pop(0)).toBeNull();
    } finally {
      await owner.close();
    }
  });
});

describe("心跳要凭证", () => {
  it("签名的心跳在线；没签名的、拿 A 的凭证写 B 的心跳都按离线算，并写明原因", async () => {
    const { objects, auth, approve } = await cluster();
    const a = await approve("a");
    await approve("b");
    await new Catalog(objects, "stardust", Date.now, { signer: a }).beat("a", null);
    await new Catalog(objects, "stardust", Date.now, { signer: a }).beat("b", null);
    await new Catalog(objects, "stardust").beat("c", null);

    const rows = await new Catalog(objects, "stardust", Date.now, { auth, workersCacheMs: 0 }).workers();
    const byId = new Map(rows.map((row) => [row.id, row]));
    expect(byId.get("a")).toMatchObject({ stale: false });
    expect(byId.get("a")?.authError).toBeUndefined();
    expect(byId.get("b")).toMatchObject({ stale: true, authError: expect.stringContaining("不是 b") });
    expect(byId.get("c")).toMatchObject({ stale: true, authError: "没有节点凭证" });
  });

  it("吊销后下一次读清单就按离线算", async () => {
    const { objects, auth, approve } = await cluster();
    const a = await approve("a");
    await new Catalog(objects, "stardust", Date.now, { signer: a }).beat("a", null);
    const reader = new Catalog(objects, "stardust", Date.now, { auth, workersCacheMs: 0 });
    expect((await reader.workers())[0]?.stale).toBe(false);
    await auth.revoke("a", Date.now());
    expect((await reader.workers())[0]).toMatchObject({ stale: true, authError: expect.stringContaining("吊销") });
  });

  it("没通过核对的心跳不能把真工人挤下线", async () => {
    const { objects, auth, approve } = await cluster();
    const a = await approve("a");
    await new Catalog(objects, "stardust").beat("a", null, { instance: "fake", startedAt: new Date(0).toISOString() });
    const real = new Catalog(objects, "stardust", Date.now, { auth, signer: a });
    await real.claimWorkerId("a", { instance: "real", hostname: "h", pid: 1, startedAt: new Date().toISOString() });
    await real.beat("a", null, { instance: "real" });
    const rows = await new Catalog(objects, "stardust", Date.now, { auth, workersCacheMs: 0 }).workers();
    expect(rows[0]).toMatchObject({ id: "a", instance: "real", stale: false });
  });
});
