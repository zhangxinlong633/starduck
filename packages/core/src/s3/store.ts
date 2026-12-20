import { PreconditionFailed } from "../errors.js";
import { etagOf, normalizeEtag } from "./etag.js";

export type PutConditions = {
  ifMatch?: string;
  ifNoneMatch?: string;
};

export type StoredObject = {
  body: Buffer;
  etag: string;
};

export type ListPage = {
  keys: string[];
  /** 规范化后的 ETag；存储没给时缺省。 */
  etags?: Record<string, string>;
  truncated: boolean;
  nextStartAfter?: string;
};

/**
 * 对象存储。生产实现走 s3dfs 的 HTTP API。
 * 内存实现只在测试里用，条件写入的规则和 s3dfs 的 If-Match / If-None-Match 对齐。
 */
export interface ObjectStore {
  ensureBucket(bucket: string): Promise<void>;
  get(bucket: string, key: string): Promise<StoredObject | null>;
  put(bucket: string, key: string, body: Buffer, conditions?: PutConditions): Promise<{ etag: string }>;
  delete(bucket: string, key: string): Promise<void>;
  list(bucket: string, prefix: string, opts?: { maxKeys?: number; startAfter?: string }): Promise<ListPage>;
}

type Slot = { body: Buffer; etag: string };

export class MemoryObjectStore implements ObjectStore {
  private buckets = new Set<string>();
  private objects = new Map<string, Slot>();
  private tails = new Map<string, Promise<unknown>>();

  async ensureBucket(bucket: string): Promise<void> {
    this.buckets.add(bucket);
  }

  async get(bucket: string, key: string): Promise<StoredObject | null> {
    this.requireBucket(bucket);
    const slot = this.objects.get(this.id(bucket, key));
    if (!slot) return null;
    return { body: Buffer.from(slot.body), etag: slot.etag };
  }

  async put(bucket: string, key: string, body: Buffer, conditions?: PutConditions): Promise<{ etag: string }> {
    this.requireBucket(bucket);
    const id = this.id(bucket, key);
    return this.lock(id, () => {
      const current = this.objects.get(id);
      assertPreconditions(current?.etag, conditions);
      const etag = etagOf(body);
      this.objects.set(id, { body: Buffer.from(body), etag });
      return { etag };
    });
  }

  async delete(bucket: string, key: string): Promise<void> {
    this.requireBucket(bucket);
    const id = this.id(bucket, key);
    await this.lock(id, () => {
      this.objects.delete(id);
    });
  }

  async list(bucket: string, prefix: string, opts?: { maxKeys?: number; startAfter?: string }): Promise<ListPage> {
    this.requireBucket(bucket);
    const maxKeys = opts?.maxKeys ?? 1000;
    const startAfter = opts?.startAfter;
    const head = `${bucket}\0`;
    const keys = [...this.objects.keys()]
      .filter((id) => id.startsWith(head))
      .map((id) => id.slice(head.length))
      .filter((key) => key.startsWith(prefix) && (startAfter === undefined || key > startAfter))
      .sort();
    const page = keys.slice(0, maxKeys);
    const truncated = keys.length > maxKeys;
    const next = page[page.length - 1];
    const etags = Object.fromEntries(page.map((key) => [key, normalizeEtag(this.objects.get(head + key)!.etag)]));
    return { keys: page, etags, truncated, nextStartAfter: truncated ? next : undefined };
  }

  private requireBucket(bucket: string): void {
    if (!this.buckets.has(bucket)) {
      throw new Error(`桶不存在: ${bucket}`);
    }
  }

  private id(bucket: string, key: string): string {
    return `${bucket}\0${key}`;
  }

  private lock<T>(key: string, fn: () => T): Promise<T> {
    const prev = this.tails.get(key) ?? Promise.resolve();
    const run = prev.then(fn, fn);
    this.tails.set(
      key,
      run.then(
        () => undefined,
        () => undefined,
      ),
    );
    return run;
  }
}

export function assertPreconditions(currentEtag: string | undefined, conditions: PutConditions | undefined): void {
  if (!conditions) return;
  const match = conditions.ifMatch?.trim();
  const none = conditions.ifNoneMatch?.trim();
  if (match && match !== "*" && (!currentEtag || normalizeEtag(match) !== normalizeEtag(currentEtag))) {
    throw new PreconditionFailed("If-Match 不匹配");
  }
  if (match === "*" && !currentEtag) {
    throw new PreconditionFailed("对象不存在");
  }
  if (none === "*" && currentEtag) {
    throw new PreconditionFailed("对象已存在");
  }
}
