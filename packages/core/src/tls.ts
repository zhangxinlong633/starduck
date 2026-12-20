import { readFileSync } from "node:fs";

/** 节点之间双向 TLS 用的证书、私钥和信任的 CA（PEM 内容）。 */
export type TlsMaterial = { cert: string; key: string; ca: string };

let cached: { key: string; tls: TlsMaterial | undefined } | undefined;

/**
 * STARDUST_TLS_CERT、STARDUST_TLS_KEY、STARDUST_TLS_CA 要么都配、要么都不配。都配了：
 * API 口和队列口只收持本集群 CA 所签证书的连接，访问 s3dfs 和别的队列节点也带上本机证书。
 */
export function stardustTls(env: NodeJS.ProcessEnv = process.env): TlsMaterial | undefined {
  const paths = { cert: env.STARDUST_TLS_CERT?.trim(), key: env.STARDUST_TLS_KEY?.trim(), ca: env.STARDUST_TLS_CA?.trim() };
  const cacheKey = `${paths.cert ?? ""}|${paths.key ?? ""}|${paths.ca ?? ""}`;
  if (cached?.key === cacheKey) return cached.tls;
  const given = Object.values(paths).filter(Boolean).length;
  if (given !== 0 && given !== 3) throw new Error("STARDUST_TLS_CERT、STARDUST_TLS_KEY、STARDUST_TLS_CA 要一起配");
  const tls =
    given === 3
      ? { cert: readFileSync(paths.cert!, "utf8"), key: readFileSync(paths.key!, "utf8"), ca: readFileSync(paths.ca!, "utf8") }
      : undefined;
  cached = { key: cacheKey, tls };
  return tls;
}

/** https 地址带上本机证书（Bun 的 fetch 支持 tls 选项）；http 地址原样。 */
export function tlsFetch(url: string | URL | Request, init?: RequestInit): Promise<Response> {
  const tls = stardustTls();
  const href = typeof url === "string" ? url : url instanceof URL ? url.href : url.url;
  if (!tls || !href.startsWith("https:")) return fetch(url, init);
  return fetch(url, { ...init, tls: { cert: tls.cert, key: tls.key, ca: tls.ca } } as RequestInit);
}

/** 服务端：要求并校验客户端证书。 */
export function tlsServerOptions(tls: TlsMaterial) {
  return { cert: tls.cert, key: tls.key, ca: tls.ca, requestCert: true, rejectUnauthorized: true, minVersion: "TLSv1.2" as const };
}
