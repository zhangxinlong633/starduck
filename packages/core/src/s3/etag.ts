import { crc32 } from "node:zlib";

/** 与 s3dfs `etagFromCrc` 相同：CRC32 的 8 位十六进制，带引号。 */
export function etagOf(body: Buffer): string {
  return `"${(crc32(body) >>> 0).toString(16).padStart(8, "0")}"`;
}

export function normalizeEtag(value: string): string {
  return value.trim().replaceAll('"', "").toLowerCase();
}
