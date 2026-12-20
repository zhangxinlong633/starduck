import { normalizeEtag } from "./etag.js";

export function unescapeXml(value: string): string {
  return value
    .replaceAll("&quot;", '"')
    .replaceAll("&apos;", "'")
    .replaceAll("&lt;", "<")
    .replaceAll("&gt;", ">")
    .replaceAll("&amp;", "&");
}

export function parseListObjects(xml: string): { keys: string[]; etags: Record<string, string>; truncated: boolean; next?: string } {
  const keys = [...xml.matchAll(/<Key>([^<]*)<\/Key>/g)].map((match) => unescapeXml(match[1] ?? ""));
  const etags: Record<string, string> = {};
  for (const block of xml.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g)) {
    const key = /<Key>([^<]*)<\/Key>/.exec(block[1] ?? "")?.[1];
    const etag = /<ETag>([^<]*)<\/ETag>/.exec(block[1] ?? "")?.[1];
    if (key !== undefined && etag) etags[unescapeXml(key)] = normalizeEtag(unescapeXml(etag));
  }
  const truncated = /<IsTruncated>\s*true\s*<\/IsTruncated>/i.test(xml);
  const nextRaw = /<NextContinuationToken>([^<]*)<\/NextContinuationToken>/.exec(xml)?.[1];
  return { keys, etags, truncated, next: nextRaw ? unescapeXml(nextRaw) : undefined };
}

export function xmlError(xml: string): string {
  const code = /<Code>([^<]*)<\/Code>/.exec(xml)?.[1];
  const message = /<Message>([^<]*)<\/Message>/.exec(xml)?.[1];
  if (code) return `${unescapeXml(code)}: ${unescapeXml(message ?? "")}`.trim();
  return xml.slice(0, 300);
}
