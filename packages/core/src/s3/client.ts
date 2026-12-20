import { tlsFetch } from "../tls.js";
import { PreconditionFailed, StorageError } from "../errors.js";
import { authorizationHeader, sha256Hex } from "./sigv4.js";
import type { ListPage, ObjectStore, PutConditions } from "./store.js";
import { parseListObjects, xmlError } from "./xml.js";

export type S3ClientOptions = {
  endpoint: string;
  accessKey?: string;
  secretKey?: string;
  region?: string;
  fetchImpl?: typeof fetch;
};

/**
 * 路径风格的 S3 客户端，对着 s3dfs 的 Nest API。
 * ETag 原样拿回来再交给 If-Match。s3dfs 的 ETag 是 CRC32，不是 MD5。
 * continuation-token 在 s3dfs 里按 start-after 用（不含这个 key）。
 */
export class S3ObjectStore implements ObjectStore {
  private endpoint: string;
  private accessKey: string;
  private secretKey: string;
  private region: string;
  private fetchImpl: typeof fetch;

  constructor(opts: S3ClientOptions) {
    this.endpoint = opts.endpoint.replace(/\/$/, "");
    this.accessKey = opts.accessKey ?? "";
    this.secretKey = opts.secretKey ?? "";
    this.region = opts.region ?? "us-east-1";
    this.fetchImpl = opts.fetchImpl ?? (tlsFetch as typeof fetch);
  }

  async ensureBucket(bucket: string): Promise<void> {
    const res = await this.request("PUT", bucket, undefined, Buffer.alloc(0), {});
    if (res.status === 200 || res.status === 409) return;
    throw new StorageError(xmlError(await res.text()), res.status);
  }

  async get(bucket: string, key: string): Promise<{ body: Buffer; etag: string } | null> {
    const res = await this.request("GET", bucket, key, undefined, {});
    if (res.status === 404) return null;
    if (res.status !== 200) throw new StorageError(xmlError(await res.text()), res.status);
    const etag = res.headers.get("etag");
    if (!etag) throw new StorageError("响应没有 ETag", res.status);
    return { body: Buffer.from(await res.arrayBuffer()), etag };
  }

  async put(bucket: string, key: string, body: Buffer, conditions?: PutConditions): Promise<{ etag: string }> {
    const headers: Record<string, string> = {};
    if (conditions?.ifMatch) headers["if-match"] = conditions.ifMatch;
    if (conditions?.ifNoneMatch) headers["if-none-match"] = conditions.ifNoneMatch;
    const res = await this.request("PUT", bucket, key, body, headers);
    if (res.status === 412) throw new PreconditionFailed(xmlError(await res.text()));
    if (res.status !== 200) throw new StorageError(xmlError(await res.text()), res.status);
    const etag = res.headers.get("etag");
    if (!etag) throw new StorageError("写入响应没有 ETag", res.status);
    return { etag };
  }

  async delete(bucket: string, key: string): Promise<void> {
    const res = await this.request("DELETE", bucket, key, Buffer.alloc(0), {});
    if (res.status === 204 || res.status === 200 || res.status === 404) return;
    throw new StorageError(xmlError(await res.text()), res.status);
  }

  async list(bucket: string, prefix: string, opts?: { maxKeys?: number; startAfter?: string }): Promise<ListPage> {
    const query = new URLSearchParams();
    query.set("prefix", prefix);
    query.set("max-keys", String(opts?.maxKeys ?? 1000));
    if (opts?.startAfter) query.set("continuation-token", opts.startAfter);
    const res = await this.request("GET", bucket, undefined, undefined, {}, query);
    if (res.status !== 200) throw new StorageError(xmlError(await res.text()), res.status);
    const parsed = parseListObjects(await res.text());
    return {
      keys: parsed.keys,
      etags: parsed.etags,
      truncated: parsed.truncated,
      nextStartAfter: parsed.truncated ? parsed.next : undefined,
    };
  }

  private async request(
    method: string,
    bucket: string,
    key: string | undefined,
    body: Buffer | undefined,
    extra: Record<string, string>,
    query = new URLSearchParams(),
  ): Promise<Response> {
    const path = key === undefined ? `/${bucket}` : `/${bucket}/${key.split("/").map(encodePath).join("/")}`;
    const search = query.size > 0 ? `?${query.toString()}` : "";
    const url = new URL(path + search, this.endpoint);
    const payload = body ?? Buffer.alloc(0);
    const payloadHash = sha256Hex(method === "GET" || method === "HEAD" ? Buffer.alloc(0) : payload);
    const amzDate = new Date().toISOString().replace(/[-:]/g, "").replace(/\.\d{3}Z$/, "Z");
    const signed: Record<string, string> = {
      host: url.host,
      "x-amz-content-sha256": payloadHash,
      "x-amz-date": amzDate,
    };
    const headers: Record<string, string> = {
      "x-amz-content-sha256": payloadHash,
      "x-amz-date": amzDate,
      ...extra,
    };
    if (this.accessKey && this.secretKey) {
      headers.authorization = authorizationHeader({
        accessKey: this.accessKey,
        secret: this.secretKey,
        region: this.region,
        method,
        path: url.pathname,
        query: url.searchParams,
        headers: signed,
        payloadHash,
        amzDate,
      });
    }
    return this.fetchImpl(url, {
      method,
      headers,
      body: method === "GET" || method === "HEAD" ? undefined : new Uint8Array(payload),
    });
  }
}

function encodePath(segment: string): string {
  return encodeURIComponent(segment).replace(/[!'()*]/g, (ch) => `%${ch.charCodeAt(0).toString(16).toUpperCase()}`);
}
