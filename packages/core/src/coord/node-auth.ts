/**
 * 节点认证。
 *
 * 集群 CA（Ed25519）给每台机器签一张凭证：编号、节点公钥、签发和过期时间。
 * 工人领取任务、写心跳时附上凭证，并用自己的私钥签这次请求；
 * 队列持有方和读心跳的一方用 CA 公钥核对。凭证本身不保密，没有节点私钥用不了。
 * 吊销按“某个时间之前签发的凭证作废”记，重新批准签发的新凭证不受影响。
 * 存放：`nodes/<id>/credential.json`、`nodes/revoked.json`。
 */
import { createHash, createPrivateKey, createPublicKey, sign, verify, type KeyObject } from "node:crypto";
import { readFileSync } from "node:fs";
import { PreconditionFailed } from "../errors.js";
import type { ObjectStore } from "../s3/store.js";

export type NodeCredential = {
  schema: 1;
  nodeId: string;
  /** 节点公钥，base64 的 SPKI DER。 */
  publicKey: string;
  issuedAt: number;
  expiresAt: number;
  /** 允许这台用来领取的标签；不写表示不限。队列持有方会剔掉不在这里的标签。 */
  labels?: string[];
  /** CA 对 credentialMessage 的签名，base64。 */
  sig: string;
};

export type NodeProof = {
  credential: NodeCredential;
  at: number;
  /** 节点私钥对 `<用途>\n<at>` 的签名，base64。 */
  sig: string;
};

export type AuthResult = { ok: true; nodeId: string; credential: NodeCredential } | { ok: false; reason: string };

type Revoked = { schema: 1; revoked: Record<string, number> };

const REVOKED_KEY = "nodes/revoked.json";
const REVOKED_REFRESH_MS = 5000;
const CREDENTIAL_REFRESH_MS = 30_000;
const PENDING_REFRESH_MS = 5000;
/** 请求签名允许的时间差：工人和队列持有方都按 s3dfs 服务器时间算。 */
const MAX_PROOF_AGE_MS = 120_000;

export function credentialMessage(
  c: Pick<NodeCredential, "nodeId" | "publicKey" | "issuedAt" | "expiresAt" | "labels">,
): Buffer {
  const base = `stardust-node-credential\n${c.nodeId}\n${c.publicKey}\n${c.issuedAt}\n${c.expiresAt}`;
  return Buffer.from(c.labels ? `${base}\nlabels:${c.labels.join(",")}` : base);
}

/** 按凭证剔掉不允许的标签；凭证不限标签时原样返回。 */
export function allowedLabels(credential: NodeCredential, labels: string[] | null): string[] | null {
  if (!credential.labels) return labels;
  return (labels ?? []).filter((label) => credential.labels!.includes(label));
}

export function proofMessage(purpose: string, at: number): Buffer {
  return Buffer.from(`stardust-node-proof\n${purpose}\n${at}`);
}

export function publicKeyFromBase64(raw: string): KeyObject {
  return createPublicKey({ key: Buffer.from(raw.trim(), "base64"), format: "der", type: "spki" });
}

export function publicKeyToBase64(key: KeyObject): string {
  return key.export({ format: "der", type: "spki" }).toString("base64");
}

/** CA 签发凭证。Mos 侧调用；stardust 只验证。 */
export function issueCredential(
  caPrivateKey: KeyObject,
  input: { nodeId: string; publicKey: string; issuedAt: number; expiresAt: number; labels?: string[] },
): NodeCredential {
  return { schema: 1, ...input, sig: sign(null, credentialMessage(input), caPrivateKey).toString("base64") };
}

export function signProof(privateKey: KeyObject, credential: NodeCredential, purpose: string, at: number): NodeProof {
  return { credential, at, sig: sign(null, proofMessage(purpose, at), privateKey).toString("base64") };
}

/** 心跳的签名用途：心跳内容（去掉 auth 字段）的摘要。 */
export function beatPurpose(beat: Record<string, unknown>): string {
  const { auth: _auth, ...rest } = beat;
  return `beat\n${createHash("sha256").update(JSON.stringify(rest)).digest("hex")}`;
}

function safeId(id: string): string {
  return id.replace(/[^\w.-]/g, "_").slice(0, 120) || "worker";
}

export function credentialKey(nodeId: string): string {
  return `nodes/${safeId(nodeId)}/credential.json`;
}

function verifySig(key: KeyObject, message: Buffer, sig: string): boolean {
  try {
    return verify(null, message, key, Buffer.from(sig, "base64"));
  } catch {
    return false;
  }
}

function isCredential(value: unknown): value is NodeCredential {
  const c = value as NodeCredential | null;
  return (
    !!c &&
    typeof c.nodeId === "string" &&
    typeof c.publicKey === "string" &&
    typeof c.sig === "string" &&
    Number.isFinite(c.issuedAt) &&
    Number.isFinite(c.expiresAt) &&
    (c.labels === undefined || (Array.isArray(c.labels) && c.labels.every((label) => typeof label === "string")))
  );
}

export class NodeAuth {
  private revoked = new Map<string, number>();
  private revokedLoadedAt = -Infinity;
  private revokedLoading: Promise<void> | null = null;

  constructor(
    private objects: ObjectStore,
    private bucket: string,
    private ca: KeyObject,
    private clock: () => number = () => Date.now(),
    private options: { revokedRefreshMs?: number } = {},
  ) {}

  /** 只看凭证本身：CA 签名、过期、吊销。 */
  async checkCredential(value: unknown, expectNodeId?: string): Promise<AuthResult> {
    if (!isCredential(value)) return { ok: false, reason: "没有节点凭证" };
    if (!verifySig(this.ca, credentialMessage(value), value.sig)) return { ok: false, reason: "凭证不是本集群 CA 签发的" };
    if (expectNodeId !== undefined && safeId(value.nodeId) !== safeId(expectNodeId)) {
      return { ok: false, reason: `凭证属于 ${value.nodeId}，不是 ${expectNodeId}` };
    }
    const now = this.clock();
    if (value.expiresAt <= now) return { ok: false, reason: `${value.nodeId} 的凭证已过期` };
    const revokedAt = (await this.revokedMap()).get(value.nodeId);
    if (revokedAt !== undefined && value.issuedAt <= revokedAt) return { ok: false, reason: `${value.nodeId} 已被吊销` };
    return { ok: true, nodeId: value.nodeId, credential: value };
  }

  /** 凭证有效，且这次请求确实由凭证里的公钥对应的私钥签名、时间新鲜。 */
  async check(proof: unknown, purpose: string, expectNodeId?: string): Promise<AuthResult> {
    const p = proof as NodeProof | null;
    if (!p || typeof p !== "object") return { ok: false, reason: "没有节点凭证" };
    const cred = await this.checkCredential(p.credential, expectNodeId);
    if (!cred.ok) return cred;
    if (!Number.isFinite(p.at) || Math.abs(this.clock() - p.at) > MAX_PROOF_AGE_MS) {
      return { ok: false, reason: "请求签名的时间不对（时钟偏差太大或被重放）" };
    }
    let key: KeyObject;
    try {
      key = publicKeyFromBase64(p.credential.publicKey);
    } catch {
      return { ok: false, reason: "凭证里的公钥不合法" };
    }
    if (typeof p.sig !== "string" || !verifySig(key, proofMessage(purpose, p.at), p.sig)) {
      return { ok: false, reason: "请求签名不对" };
    }
    return cred;
  }

  async readCredential(nodeId: string): Promise<NodeCredential | null> {
    const obj = await this.objects.get(this.bucket, credentialKey(nodeId));
    if (!obj) return null;
    try {
      const value = JSON.parse(obj.body.toString("utf8")) as unknown;
      return isCredential(value) ? value : null;
    } catch {
      return null;
    }
  }

  /** 只收本集群 CA 签发、没过期、没被吊销的凭证。 */
  async putCredential(value: unknown): Promise<NodeCredential> {
    const result = await this.checkCredential(value);
    if (!result.ok) throw new Error(result.reason);
    const cred = value as NodeCredential;
    await this.objects.put(this.bucket, credentialKey(cred.nodeId), Buffer.from(JSON.stringify(cred)));
    return cred;
  }

  /** 吊销 nodeId 在 at 及以前签发的所有凭证。 */
  async revoke(nodeId: string, at: number): Promise<void> {
    for (let attempt = 0; attempt < 16; attempt += 1) {
      const obj = await this.objects.get(this.bucket, REVOKED_KEY);
      const current: Revoked = obj ? (JSON.parse(obj.body.toString("utf8")) as Revoked) : { schema: 1, revoked: {} };
      current.revoked[nodeId] = Math.max(current.revoked[nodeId] ?? 0, at);
      try {
        await this.objects.put(
          this.bucket,
          REVOKED_KEY,
          Buffer.from(JSON.stringify(current)),
          obj ? { ifMatch: obj.etag } : { ifNoneMatch: "*" },
        );
        this.revoked = new Map(Object.entries(current.revoked));
        this.revokedLoadedAt = this.clock();
        await this.objects.delete(this.bucket, credentialKey(nodeId)).catch(() => undefined);
        return;
      } catch (err) {
        if (!(err instanceof PreconditionFailed)) throw err;
        await new Promise((r) => setTimeout(r, Math.random() * 50));
      }
    }
    throw new Error("吊销名单一直在被改，写不进去");
  }

  async revokedMap(): Promise<Map<string, number>> {
    const every = this.options.revokedRefreshMs ?? REVOKED_REFRESH_MS;
    if (this.clock() - this.revokedLoadedAt >= every) {
      this.revokedLoading ??= this.loadRevoked().finally(() => {
        this.revokedLoading = null;
      });
      await this.revokedLoading;
    }
    return this.revoked;
  }

  private async loadRevoked(): Promise<void> {
    try {
      const obj = await this.objects.get(this.bucket, REVOKED_KEY);
      const value = obj ? (JSON.parse(obj.body.toString("utf8")) as Revoked) : { schema: 1, revoked: {} };
      this.revoked = new Map(Object.entries(value.revoked ?? {}));
      this.revokedLoadedAt = this.clock();
    } catch {
      // 读不到时沿用上一份，下次再试。
    }
  }
}

/** 工人这一侧：拿自己的凭证、给请求签名。 */
export class NodeSigner {
  private credential: NodeCredential | null = null;
  private loadedAt = -Infinity;
  private reason = "还没读到节点凭证";
  private valid = false;
  readonly publicKey: string;

  constructor(
    private auth: NodeAuth,
    readonly nodeId: string,
    private privateKey: KeyObject,
    private clock: () => number = () => Date.now(),
  ) {
    this.publicKey = publicKeyToBase64(createPublicKey(privateKey));
  }

  /** 有效凭证每 30 秒重读一次，还没有时每 5 秒；吊销名单按 NodeAuth 的节奏刷新。 */
  async refresh(force = false): Promise<AuthResult> {
    const every = this.valid ? CREDENTIAL_REFRESH_MS : PENDING_REFRESH_MS;
    if (force || this.clock() - this.loadedAt >= every) {
      try {
        this.credential = await this.auth.readCredential(this.nodeId);
        this.loadedAt = this.clock();
      } catch {
        // 读不到时沿用上一份。
      }
    }
    const cred = this.credential;
    this.valid = false;
    if (!cred) {
      this.reason = `${this.nodeId} 还没有被批准（没有节点凭证）`;
      return { ok: false, reason: this.reason };
    }
    if (cred.publicKey !== this.publicKey) {
      this.reason = `${this.nodeId} 的凭证对应的不是本机密钥，可能是另一台机器在用这个编号`;
      return { ok: false, reason: this.reason };
    }
    const result = await this.auth.checkCredential(cred, this.nodeId);
    this.valid = result.ok;
    if (!result.ok) this.reason = result.reason;
    return result;
  }

  get lastReason(): string {
    return this.reason;
  }

  proof(purpose: string): NodeProof | null {
    if (!this.credential) return null;
    return signProof(this.privateKey, this.credential, purpose, this.clock());
  }
}

export function loadPrivateKey(file: string): KeyObject {
  return createPrivateKey(readFileSync(file, "utf8"));
}
