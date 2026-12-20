import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { createServer as createTlsServer } from "node:https";
import { stardustTls, tlsFetch, tlsServerOptions } from "../tls.js";
import { PRI_MIN_BATCH, PRI_MAX_BATCH } from "../coord/ule.js";
import { allowedLabels, type NodeAuth, type NodeSigner } from "../coord/node-auth.js";
import type { JobRecord } from "../model.js";
import type { ObjectStore } from "../s3/store.js";
import { MemoryRunQueue, policyOf, type QueueItem, type QueueKind, type QueuePolicy } from "./memory.js";

type SavedItem = { id: string; kind: QueueKind; readyAt: number; held: boolean };

type Snapshot = { schema: 1; nodeId: string; items: SavedItem[] };

export type QueuePeer = { id: string; url: string };

type RingPeer = QueuePeer & { pos: number };

export function chordPos(name: string): number {
  const digest = createHash("sha256").update(name).digest();
  return digest.readUInt32BE(0);
}

export function ringOf(peers: QueuePeer[]): RingPeer[] {
  return peers
    .map((peer) => ({ ...peer, pos: chordPos(peer.id) }))
    .sort((a, b) => a.pos - b.pos || (a.id < b.id ? -1 : 1));
}

/** key 的后继。节点按 Chord 位置顺时针排列。 */
export function successor(peers: QueuePeer[], key: string): QueuePeer {
  const ring = ringOf(peers);
  if (ring.length === 0) throw new Error("没有队列节点");
  const pos = chordPos(key);
  return ring.find((peer) => peer.pos >= pos) ?? ring[0]!;
}

export function replicaOf(peers: QueuePeer[], key: string): QueuePeer | null {
  const ring = ringOf(peers);
  if (ring.length < 2) return null;
  const primary = successor(peers, key);
  const index = ring.findIndex((peer) => peer.id === primary.id);
  const next = ring[(index + 1) % ring.length]!;
  return next.id === primary.id ? null : next;
}

/** `id=url,id=url`，和 STARDUST_QUEUE_PEERS 同一种写法。 */
export function parseQueuePeers(raw: string | undefined): QueuePeer[] {
  if (!raw) return [];
  return raw
    .split(/[,\n]/)
    .map((part) => part.trim())
    .filter((part) => part.indexOf("=") > 0)
    .map((part) => {
      const eq = part.indexOf("=");
      return { id: part.slice(0, eq).trim(), url: part.slice(eq + 1).trim().replace(/\/$/, "") };
    })
    .filter((peer) => peer.id && /^https?:\/\//.test(peer.url));
}

function peersText(peers: QueuePeer[]): string {
  return ringOf(peers)
    .map((peer) => `${peer.id}=${peer.url}`)
    .join(",");
}

/** 对端视图不一致时请求最多再转一次，之后就地处理，由交接搬到真正的持有方。 */
const MAX_HOPS = 2;

export function policyFor(kind: QueueKind): QueuePolicy {
  return policyOf(kind);
}

/**
 * 队列在尘埃进程的内存里。Chord 只决定 ule/rt、ule/ts、ule/idle 落在哪一台。
 * 副本在后继上。本机是主键时直接改内存，否则发到后继。
 */
const POLICIES = ["ule/rt", "ule/ts", "ule/idle"] as const;

export class ChordQueue {
  labels: string[] | null = null;
  /** 开启节点认证时：signer 给本机的领取签名，verifier 核对别人发来的领取。 */
  auth: { signer?: NodeSigner; verifier?: NodeAuth } = {};
  private server: ReturnType<typeof createServer> | null = null;
  private listening = false;
  /** 每个策略上次补齐副本时的后继，后继换了就把本机持有的条目再抄一份过去。 */
  private copiedTo = new Map<QueuePolicy, string>();
  /** 换对端前本机持有、换完不再持有的策略：哪怕现在是后继，也要先把条目交给新持有方。 */
  private released = new Set<QueuePolicy>();

  constructor(
    private peers: QueuePeer[],
    private selfId: string,
    private local = new MemoryRunQueue(),
    private token = "",
  ) {}

  peerList(): QueuePeer[] {
    return this.peers.map((peer) => ({ ...peer }));
  }

  /** 换一份对端。返回是否真的变了；变了以后要调 handoff 搬走不归本机的条目。 */
  setPeers(peers: QueuePeer[]): boolean {
    if (peers.length === 0 || peersText(peers) === peersText(this.peers)) return false;
    const owned = POLICIES.filter((policy) => this.owns(policy));
    this.peers = peers.map((peer) => ({ ...peer }));
    for (const policy of owned) if (!this.owns(policy)) this.released.add(policy);
    for (const policy of POLICIES) if (this.owns(policy)) this.released.delete(policy);
    return true;
  }

  /**
   * 本机内存里不归本机持有、也不该由本机做副本的条目，交给现在的持有方，
   * 交出去之后本机删掉；持有方的后继换了，把本机持有的条目抄一份给新后继。
   * 交不出去的留着，下次再交。
   */
  async handoff(now: number): Promise<{ moved: number; copied: number }> {
    if (!this.listening) return { moved: 0, copied: 0 };
    const items = await this.local.entries();
    let moved = 0;
    let copied = 0;
    for (const policy of POLICIES) {
      const owner = successor(this.peers, policy);
      const replica = replicaOf(this.peers, policy);
      const rows = items.filter((item) => policyOf(item.kind) === policy);
      if (owner.id === this.selfId) {
        const target = replica && replica.id !== this.selfId ? replica.id : "";
        if (target && this.copiedTo.get(policy) !== target && rows.length > 0) {
          try {
            await this.post(replica!, "adopt", { policy, now, items: rows }, true);
            copied += rows.length;
          } catch {
            continue;
          }
        }
        this.copiedTo.set(policy, target);
        continue;
      }
      this.copiedTo.delete(policy);
      const isReplica = replica?.id === this.selfId;
      if ((isReplica && !this.released.has(policy)) || rows.length === 0) {
        this.released.delete(policy);
        continue;
      }
      try {
        await this.post(owner, "adopt", { policy, now, items: rows });
      } catch {
        continue;
      }
      this.released.delete(policy);
      if (!isReplica) for (const row of rows) await this.local.ack(row.id);
      moved += rows.length;
    }
    return { moved, copied };
  }

  /** 每隔一段时间重读对端文件，变了就切换并交接；文件缺失或写坏时保持原样。 */
  followPeersFile(file: string, intervalMs: number, now: () => number, log: (line: string) => void = console.log): () => void {
    let busy = false;
    const tick = async () => {
      if (busy) return;
      busy = true;
      try {
        const peers = readQueuePeersFile(file);
        if (peers && this.setPeers(peers)) log(`队列对端改为 ${peersText(peers)}`);
        const { moved, copied } = await this.handoff(now());
        if (moved > 0) log(`交给新持有方 ${moved} 个队列任务`);
        if (copied > 0) log(`给新后继补了 ${copied} 个队列副本`);
      } catch (err) {
        log(`队列对端刷新失败：${err instanceof Error ? err.message : err}`);
      } finally {
        busy = false;
      }
    };
    const timer = setInterval(() => void tick(), intervalMs);
    timer.unref?.();
    return () => clearInterval(timer);
  }

  async listen(port: number, host = "0.0.0.0"): Promise<void> {
    if (this.server) return;
    const tls = stardustTls();
    const onRequest = (req: IncomingMessage, res: ServerResponse) => {
      void this.handle(req, res);
    };
    const server = tls ? createTlsServer(tlsServerOptions(tls), onRequest) : createServer(onRequest);
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(port, host, () => resolve());
    });
    this.server = server;
    this.listening = true;
  }

  async close(): Promise<void> {
    const server = this.server;
    this.server = null;
    if (!server) return;
    await new Promise<void>((resolve) => server.close(() => resolve()));
  }

  async push(item: QueueItem, now: number): Promise<void> {
    await this.send(policyFor(item.kind), "push", { item, now });
  }

  async pop(now: number): Promise<QueueItem | null> {
    const labels = this.labels;
    for (const policy of POLICIES) {
      let body: { item?: QueueItem | null; denied?: string } | null = null;
      const auth = this.auth.signer?.proof(popPurpose(policy));
      try {
        body = (await this.send(policy, "pop", { now, policy, labels, auth })) as typeof body;
      } catch {
        body = await this.popFromReplica(policy, now, labels, auth);
      }
      if (body?.denied) throw new Error(`领取被拒绝：${body.denied}`);
      if (body?.item) return body.item;
    }
    return null;
  }

  /** 主键不在时，从后继把还没领走的任务拿回来。 */
  async adoptFromReplica(now: number): Promise<number> {
    if (!this.listening) return 0;
    const have = new Set((await this.local.entries()).map((item) => item.id));
    let adopted = 0;
    for (const policy of POLICIES) {
      if (!this.owns(policy)) continue;
      const replica = replicaOf(this.peers, policy);
      if (!replica) continue;
      try {
        const body = (await this.post(replica, "export", { policy }, true)) as { items?: QueueItem[] };
        for (const item of body.items ?? []) {
          if (have.has(item.id)) continue;
          await this.local.push(item, now);
          have.add(item.id);
          adopted += 1;
        }
      } catch {
        // 后继不在时只靠快照。
      }
    }
    return adopted;
  }

  async depth(): Promise<{ depth: number; leased: number; unreachable: string[] }> {
    let depth = 0;
    let leased = 0;
    const unreachable: string[] = [];
    for (const policy of POLICIES) {
      const owner = successor(this.peers, policy);
      try {
        const body = this.owns(policy)
          ? await this.localDepth(policy)
          : ((await this.post(owner, "depth", { policy })) as { depth: number; leased: number });
        depth += body.depth ?? 0;
        leased += body.leased ?? 0;
      } catch {
        unreachable.push(owner.id);
        const replica = replicaOf(this.peers, policy);
        if (!replica) continue;
        try {
          const body = (await this.post(replica, "depth", { policy }, true)) as { depth: number; leased: number };
          depth += body.depth ?? 0;
          leased += body.leased ?? 0;
        } catch {
          // 主键和后继都不在。
        }
      }
    }
    return { depth, leased, unreachable };
  }

  async nack(item: QueueItem): Promise<void> {
    await this.send(policyFor(item.kind), "nack", { item });
  }

  async ack(id: string): Promise<void> {
    await Promise.all(
      (["ule/rt", "ule/ts", "ule/idle"] as const).map((policy) => this.send(policy, "ack", { id, policy })),
    );
  }

  async extend(id: string, readyAt: number): Promise<void> {
    await Promise.all(
      (["ule/rt", "ule/ts", "ule/idle"] as const).map((policy) => this.send(policy, "extend", { id, readyAt, policy })),
    );
  }

  async persist(objects: ObjectStore, bucket: string): Promise<number> {
    if (!this.listening) return 0;
    const items = await this.local.entries();
    const snapshot: Snapshot = {
      schema: 1,
      nodeId: this.selfId,
      items: items.map((item) => ({
        id: item.id,
        kind: item.kind,
        readyAt: item.readyAt,
        held: item.held,
      })),
    };
    await objects.put(bucket, snapshotKey(this.selfId), Buffer.from(JSON.stringify(snapshot)));
    return snapshot.items.length;
  }

  async restore(objects: ObjectStore, bucket: string, now: number): Promise<number> {
    if (!this.listening) return 0;
    const stored = await objects.get(bucket, snapshotKey(this.selfId));
    if (!stored) return 0;
    let snapshot: Snapshot;
    try {
      snapshot = JSON.parse(stored.body.toString("utf8")) as Snapshot;
    } catch {
      return 0;
    }
    let restored = 0;
    for (const saved of snapshot.items ?? []) {
      const loaded = await readRecord(objects, bucket, saved.id);
      if (!loaded) continue;
      let job = loaded.job;
      let etag = loaded.etag;
      if (job.status === "succeeded" || job.status === "failed" || job.status === "cancelled") continue;
      if (job.status === "running") {
        const owner = job.lease?.owner ?? "";
        const mine = owner === this.selfId || owner.startsWith(`${this.selfId}-`);
        const expires = Date.parse(job.lease?.expiresAt ?? "");
        if (!mine && Number.isFinite(expires) && expires > now) continue;
        const queued: JobRecord = {
          ...job,
          status: "queued",
          lease: null,
          queueKey: null,
          updatedAt: new Date(now).toISOString(),
        };
        try {
          const written = await objects.put(bucket, recordPath(saved.id), Buffer.from(JSON.stringify(queued)), {
            ifMatch: etag,
          });
          job = queued;
          etag = written.etag;
        } catch {
          continue;
        }
      }
      if (job.status !== "queued") continue;
      const readyAt = saved.held || saved.readyAt <= now ? 0 : saved.readyAt;
      await this.push({ id: saved.id, job, etag, kind: saved.kind, readyAt }, now);
      restored += 1;
    }
    return restored + (await this.adoptFromReplica(now));
  }

  private owns(policy: QueuePolicy): boolean {
    return this.listening && successor(this.peers, policy).id === this.selfId;
  }

  private allow(req: IncomingMessage): boolean {
    if (!this.token) return true;
    return sameToken(queueToken(req), this.token);
  }

  private async send(policy: QueuePolicy, op: string, payload: unknown, replicaOnly = false): Promise<unknown> {
    if (replicaOnly) {
      await this.copy(policy, op, payload);
      return { ok: true };
    }
    if (this.owns(policy)) {
      const result = await this.apply(op, payload);
      await this.replicate(policy, op, payload, result);
      return result;
    }
    return this.post(successor(this.peers, policy), op, payload);
  }

  private async replicate(policy: QueuePolicy, op: string, payload: unknown, result: unknown): Promise<void> {
    if (op === "depth" || op === "export") return;
    if (op === "adopt") {
      await this.copy(policy, op, payload);
      return;
    }
    if (op === "pop") {
      const item = (result as { item?: QueueItem | null })?.item;
      if (item) await this.copy(policy, "ack", { id: item.id, policy });
      return;
    }
    await this.copy(policy, op, payload);
  }

  private async popFromReplica(
    policy: QueuePolicy,
    now: number,
    labels: string[] | null,
    auth: unknown,
  ): Promise<{ item?: QueueItem | null; denied?: string } | null> {
    const replica = replicaOf(this.peers, policy);
    if (!replica) return null;
    try {
      return (await this.post(replica, "pop", { now, policy, labels, auth }, true)) as { item?: QueueItem | null };
    } catch {
      return null;
    }
  }

  private async localDepth(policy: QueuePolicy): Promise<{ depth: number; leased: number }> {
    const items = await this.local.entries();
    const rows = items.filter((item) => policyOf(item.kind) === policy);
    return { depth: rows.length, leased: rows.filter((item) => item.held).length };
  }

  private async copy(policy: QueuePolicy, op: string, payload: unknown): Promise<void> {
    const replica = replicaOf(this.peers, policy);
    if (!replica || replica.id === this.selfId) return;
    try {
      await this.post(replica, op, payload, true);
    } catch {
      // 后继暂时不在。主键上的内存队列仍然有效。
    }
  }

  private async apply(op: string, payload: unknown): Promise<unknown> {
    const body = payload as {
      item?: QueueItem;
      now?: number;
      policy?: QueuePolicy;
      labels?: string[] | null;
      id?: string;
      readyAt?: number;
      auth?: unknown;
    };
    if (op === "push" && body.item) {
      await this.local.push(body.item, body.now ?? body.item.readyAt);
      return { ok: true };
    }
    if (op === "adopt") {
      const rows = (payload as { items?: Array<QueueItem & { held?: boolean }> }).items ?? [];
      for (const { held, ...item } of rows) await this.local.adopt(item, Boolean(held), body.now ?? Date.now());
      return { ok: true, adopted: rows.length };
    }
    if (op === "pop") {
      const verifier = this.auth.verifier;
      if (verifier) {
        const checked = await verifier.check(body.auth, popPurpose(body.policy ?? "ule/ts"));
        if (!checked.ok) return { item: null, denied: checked.reason };
        body.labels = allowedLabels(checked.credential, body.labels ?? null);
      }
      const item = await this.local.pop(body.now ?? Date.now(), body.policy, body.labels ?? null);
      return { item };
    }
    if (op === "nack" && body.item) {
      await this.local.nack(body.item);
      return { ok: true };
    }
    if (op === "ack" && body.id) {
      await this.local.ack(body.id);
      return { ok: true };
    }
    if (op === "extend" && body.id && body.readyAt !== undefined) {
      await this.local.extend(body.id, body.readyAt);
      return { ok: true };
    }
    if (op === "depth" && body.policy) return this.localDepth(body.policy);
    if (op === "export" && body.policy) {
      const items = await this.local.entries();
      return {
        items: items
          .filter((item) => !item.held && policyOf(item.kind) === body.policy)
          .map(({ held: _held, ...item }) => item),
      };
    }
    return { ok: false };
  }

  private async handle(req: IncomingMessage, res: ServerResponse): Promise<void> {
    try {
      if (!this.allow(req)) {
        res.writeHead(401, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: "需要令牌" }));
        return;
      }
      const op = (req.url ?? "").replace(/^\/queue\//, "").split("?")[0] ?? "";
      const payload = await readBody(req);
      const copied = req.headers["x-stardust-queue-copy"] === "1";
      const hops = Number(req.headers["x-stardust-queue-hops"] ?? "1") || 1;
      const policy = policyFrom(op, payload);
      if (policy && !this.owns(policy) && !copied && hops < MAX_HOPS && successor(this.peers, policy).id !== this.selfId) {
        const forwarded = await this.post(successor(this.peers, policy), op, payload, false, hops + 1);
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify(forwarded ?? { ok: true }));
        return;
      }
      const result = await this.apply(op, payload);
      if (policy && !copied) await this.replicate(policy, op, payload, result);
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(result ?? { ok: true }));
    } catch (err) {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: err instanceof Error ? err.message : "队列失败" }));
    }
  }

  private async post(peer: QueuePeer, op: string, payload: unknown, copy = false, hops = 1): Promise<unknown> {
    const res = await tlsFetch(`${peer.url}/queue/${op}`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(this.token ? { authorization: `Bearer ${this.token}` } : {}),
        ...(copy ? { "x-stardust-queue-copy": "1" } : {}),
        "x-stardust-queue-hops": String(hops),
      },
      body: JSON.stringify(payload),
    });
    if (!res.ok) throw new Error(`队列 ${peer.id} ${op} ${res.status}`);
    return res.json();
  }
}

function popPurpose(policy: QueuePolicy): string {
  return `pop\n${policy}`;
}

function queueToken(req: IncomingMessage): string {
  const authorization = req.headers.authorization ?? "";
  if (authorization.startsWith("Bearer ")) return authorization.slice("Bearer ".length);
  const header = req.headers["x-stardust-token"];
  return (Array.isArray(header) ? header[0] : header) ?? "";
}

function sameToken(given: string, expected: string): boolean {
  const a = Buffer.from(given);
  const b = Buffer.from(expected);
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i += 1) diff |= a[i]! ^ b[i]!;
  return diff === 0;
}

function policyFrom(op: string, payload: unknown): QueuePolicy | null {
  const body = payload as { item?: QueueItem; policy?: QueuePolicy };
  if (body.policy) return body.policy;
  if (body.item) return policyFor(body.item.kind);
  if (op === "ack" || op === "extend") return "ule/rt";
  return null;
}

function readBody(req: IncomingMessage): Promise<unknown> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => {
      const text = Buffer.concat(chunks).toString("utf8");
      if (!text) return resolve({});
      try {
        resolve(JSON.parse(text));
      } catch (err) {
        reject(err);
      }
    });
    req.on("error", reject);
  });
}

export function readQueuePeersFile(file: string): QueuePeer[] | null {
  try {
    const peers = parseQueuePeers(readFileSync(file, "utf8"));
    return peers.length > 0 ? peers : null;
  } catch {
    return null;
  }
}

export function snapshotKey(nodeId: string): string {
  return `queue/snapshot/${nodeId}.json`;
}

function recordPath(id: string): string {
  return `jobs/${id}/record.json`;
}

async function readRecord(
  objects: ObjectStore,
  bucket: string,
  id: string,
): Promise<{ job: JobRecord; etag: string } | null> {
  const obj = await objects.get(bucket, recordPath(id));
  if (!obj) return null;
  try {
    return { job: JSON.parse(obj.body.toString("utf8")) as JobRecord, etag: obj.etag };
  } catch {
    return null;
  }
}

function kindForPriority(pri: number): QueueKind {
  if (pri >= PRI_MIN_BATCH && pri <= PRI_MAX_BATCH) return "slice";
  return "wakeup";
}
