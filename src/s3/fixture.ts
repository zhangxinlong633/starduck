import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { PreconditionFailed } from "../errors.js";
import { authorizationHeader, sha256Hex } from "./sigv4.js";
import { MemoryObjectStore, type PutConditions } from "./store.js";

export type Fixture = {
  url: string;
  close: () => Promise<void>;
};

/**
 * 测试用的 S3 协议夹具。底层仍是带 If-Match 的对象表，不是文件系统。
 * 打开密钥时按 s3dfs 的 SigV4 规则验签。
 */
export async function startFixture(opts?: { accessKey?: string; secretKey?: string; region?: string }): Promise<Fixture> {
  const store = new MemoryObjectStore();
  const accessKey = opts?.accessKey ?? "";
  const secretKey = opts?.secretKey ?? "";
  const region = opts?.region ?? "us-east-1";
  const server = createServer(async (req, res) => {
    try {
      await handle(req, res, store, { accessKey, secretKey, region });
    } catch (err) {
      const message = err instanceof Error ? err.message : "error";
      send(res, 500, `<Error><Code>InternalError</Code><Message>${message}</Message></Error>`, "application/xml");
    }
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("夹具没有监听端口");
  return {
    url: `http://127.0.0.1:${address.port}`,
    close: () => closeServer(server),
  };
}

async function handle(
  req: IncomingMessage,
  res: ServerResponse,
  store: MemoryObjectStore,
  auth: { accessKey: string; secretKey: string; region: string },
): Promise<void> {
  const host = req.headers.host ?? "127.0.0.1";
  const url = new URL(req.url ?? "/", `http://${host}`);
  const body = await readBody(req);
  if (auth.accessKey && auth.secretKey) {
    const failure = verify(req, url, body, auth);
    if (failure) {
      send(res, 403, `<Error><Code>SignatureDoesNotMatch</Code><Message>${failure}</Message></Error>`, "application/xml");
      return;
    }
  }
  const parts = url.pathname.split("/").filter(Boolean).map((part) => decodeURIComponent(part));
  const bucket = parts[0];
  const key = parts.length > 1 ? parts.slice(1).join("/") : undefined;
  if (!bucket) {
    send(res, 400, "<Error><Code>InvalidRequest</Code><Message>missing bucket</Message></Error>", "application/xml");
    return;
  }
  const method = (req.method ?? "GET").toUpperCase();
  if (key === undefined && method === "PUT") {
    await store.ensureBucket(bucket);
    send(res, 200, Buffer.alloc(0), "application/xml");
    return;
  }
  if (key === undefined && method === "GET") {
    await store.ensureBucket(bucket);
    const prefix = url.searchParams.get("prefix") ?? "";
    const maxKeys = Number(url.searchParams.get("max-keys") ?? 1000);
    const startAfter = url.searchParams.get("continuation-token") ?? url.searchParams.get("start-after") ?? undefined;
    const page = await store.list(bucket, prefix, { maxKeys, startAfter });
    const contents = page.keys
      .map((item) => `<Contents><Key>${escapeXml(item)}</Key><Size>0</Size></Contents>`)
      .join("");
    const next = page.truncated && page.nextStartAfter ? `<NextContinuationToken>${escapeXml(page.nextStartAfter)}</NextContinuationToken>` : "";
    send(
      res,
      200,
      `<ListBucketResult><IsTruncated>${page.truncated}</IsTruncated>${contents}${next}</ListBucketResult>`,
      "application/xml",
    );
    return;
  }
  if (!key) {
    send(res, 404, "<Error><Code>NoSuchKey</Code><Message>missing key</Message></Error>", "application/xml");
    return;
  }
  await store.ensureBucket(bucket);
  if (method === "GET") {
    const obj = await store.get(bucket, key);
    if (!obj) {
      send(res, 404, "<Error><Code>NoSuchKey</Code><Message>not found</Message></Error>", "application/xml");
      return;
    }
    send(res, 200, obj.body, "application/octet-stream", { etag: obj.etag });
    return;
  }
  if (method === "PUT") {
    const conditions: PutConditions = {};
    const match = header(req, "if-match");
    const none = header(req, "if-none-match");
    if (match) conditions.ifMatch = match;
    if (none) conditions.ifNoneMatch = none;
    try {
      const written = await store.put(bucket, key, body, conditions);
      send(res, 200, Buffer.alloc(0), "application/xml", { etag: written.etag });
    } catch (err) {
      if (err instanceof PreconditionFailed) {
        send(res, 412, "<Error><Code>PreconditionFailed</Code><Message>If-Match failed</Message></Error>", "application/xml");
        return;
      }
      throw err;
    }
    return;
  }
  if (method === "DELETE") {
    await store.delete(bucket, key);
    send(res, 204, Buffer.alloc(0), "application/xml");
    return;
  }
  send(res, 405, "<Error><Code>MethodNotAllowed</Code><Message>no</Message></Error>", "application/xml");
}

function verify(
  req: IncomingMessage,
  url: URL,
  body: Buffer,
  auth: { accessKey: string; secretKey: string; region: string },
): string | null {
  const authorization = header(req, "authorization") ?? "";
  const amzDate = header(req, "x-amz-date") ?? "";
  const payloadHash = header(req, "x-amz-content-sha256") ?? "";
  if (!authorization.startsWith("AWS4-HMAC-SHA256 ")) return "缺少签名";
  if (sha256Hex(req.method === "GET" || req.method === "HEAD" ? Buffer.alloc(0) : body) !== payloadHash) return "正文哈希不一致";
  const expected = authorizationHeader({
    accessKey: auth.accessKey,
    secret: auth.secretKey,
    region: auth.region,
    method: req.method ?? "GET",
    path: url.pathname,
    query: url.searchParams,
    headers: {
      host: header(req, "host") ?? url.host,
      "x-amz-content-sha256": payloadHash,
      "x-amz-date": amzDate,
    },
    payloadHash,
    amzDate,
  });
  const got = /Signature=([0-9a-f]+)/i.exec(authorization)?.[1] ?? "";
  const want = /Signature=([0-9a-f]+)/i.exec(expected)?.[1] ?? "";
  if (got.toLowerCase() !== want.toLowerCase()) return "签名不匹配";
  return null;
}

function header(req: IncomingMessage, name: string): string | undefined {
  const value = req.headers[name];
  return Array.isArray(value) ? value[0] : value;
}

function readBody(req: IncomingMessage): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk: Buffer) => chunks.push(chunk));
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

function send(res: ServerResponse, status: number, body: Buffer | string, type: string, extra?: Record<string, string>): void {
  const payload = typeof body === "string" ? Buffer.from(body) : body;
  res.writeHead(status, { "content-type": type, "content-length": payload.length, ...extra });
  res.end(payload);
}

function escapeXml(value: string): string {
  return value.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
}

function closeServer(server: Server): Promise<void> {
  return new Promise((resolve, reject) => server.close((err) => (err ? reject(err) : resolve())));
}
