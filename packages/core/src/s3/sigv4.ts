import { createHash, createHmac } from "node:crypto";

export function encodeRfc3986(value: string): string {
  return encodeURIComponent(value).replace(/[!'()*]/g, (ch) => `%${ch.charCodeAt(0).toString(16).toUpperCase()}`);
}

export function canonicalUri(path: string): string {
  if (!path || path === "/") return "/";
  return path
    .split("/")
    .map((part) => {
      try {
        return encodeRfc3986(decodeURIComponent(part));
      } catch {
        return encodeRfc3986(part);
      }
    })
    .join("/");
}

export function canonicalQuery(query: URLSearchParams): string {
  const pairs: [string, string][] = [];
  for (const [key, value] of query.entries()) {
    if (key.toLowerCase() === "x-amz-signature") continue;
    pairs.push([encodeRfc3986(key), encodeRfc3986(value)]);
  }
  pairs.sort((a, b) => (a[0] === b[0] ? (a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0) : a[0] < b[0] ? -1 : 1));
  return pairs.map(([key, value]) => `${key}=${value}`).join("&");
}

export function sha256Hex(data: Buffer | string): string {
  return createHash("sha256").update(data).digest("hex");
}

function hmac(key: Buffer | string, data: string): Buffer {
  return createHmac("sha256", key).update(data).digest();
}

export function signingKey(secret: string, date: string, region: string, service: string): Buffer {
  return hmac(hmac(hmac(hmac(`AWS4${secret}`, date), region), service), "aws4_request");
}

export function canonicalRequest(input: {
  method: string;
  path: string;
  query: URLSearchParams;
  headers: Record<string, string>;
  signedHeaders: string[];
  payloadHash: string;
}): string {
  const headerBlock = input.signedHeaders
    .map((name) => `${name}:${(input.headers[name] ?? "").trim().replace(/\s+/g, " ")}\n`)
    .join("");
  return [
    input.method.toUpperCase(),
    canonicalUri(input.path),
    canonicalQuery(input.query),
    headerBlock,
    input.signedHeaders.join(";"),
    input.payloadHash,
  ].join("\n");
}

export function signatureHex(input: {
  method: string;
  path: string;
  query: URLSearchParams;
  headers: Record<string, string>;
  signedHeaders: string[];
  payloadHash: string;
  amzDate: string;
  scope: string;
  secret: string;
}): string {
  const canonical = canonicalRequest(input);
  const stringToSign = ["AWS4-HMAC-SHA256", input.amzDate, input.scope, sha256Hex(canonical)].join("\n");
  const [date, region, service] = input.scope.split("/");
  if (!date || !region || !service) throw new Error("credential scope 不完整");
  return hmac(signingKey(input.secret, date, region, service), stringToSign).toString("hex");
}

export function authorizationHeader(input: {
  accessKey: string;
  secret: string;
  region: string;
  method: string;
  path: string;
  query: URLSearchParams;
  headers: Record<string, string>;
  payloadHash: string;
  amzDate: string;
}): string {
  const signedHeaders = ["host", "x-amz-content-sha256", "x-amz-date"];
  const scope = `${input.amzDate.slice(0, 8)}/${input.region}/s3/aws4_request`;
  const signature = signatureHex({ ...input, signedHeaders, scope });
  return `AWS4-HMAC-SHA256 Credential=${input.accessKey}/${scope}, SignedHeaders=${signedHeaders.join(";")}, Signature=${signature}`;
}
