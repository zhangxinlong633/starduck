import { describe, expect, it } from "bun:test";
import { S3ObjectStore } from "../src/s3/client.js";
import { etagOf } from "../src/s3/etag.js";
import { startFixture } from "../src/s3/fixture.js";
import { PreconditionFailed } from "../src/errors.js";
import { canonicalRequest, sha256Hex, signatureHex } from "../src/s3/sigv4.js";
import { parseListObjects } from "../src/s3/xml.js";

describe("SigV4", () => {
  it("对齐 AWS 文档里的 ListUsers 示例", () => {
    const query = new URLSearchParams();
    query.set("Action", "ListUsers");
    query.set("Version", "2010-05-08");
    const headers = {
      "content-type": "application/x-www-form-urlencoded; charset=utf-8",
      host: "iam.amazonaws.com",
      "x-amz-date": "20150830T123600Z",
    };
    const payloadHash = sha256Hex("");
    const canonical = canonicalRequest({
      method: "GET",
      path: "/",
      query,
      headers,
      signedHeaders: ["content-type", "host", "x-amz-date"],
      payloadHash,
    });
    expect(canonical.endsWith(payloadHash)).toBe(true);
    expect(sha256Hex(canonical)).toBe("f536975d06c0309214f805bb90ccff089219ecd68b2577efef23edd43b7e1a59");
    const signature = signatureHex({
      method: "GET",
      path: "/",
      query,
      headers,
      signedHeaders: ["content-type", "host", "x-amz-date"],
      payloadHash,
      amzDate: "20150830T123600Z",
      scope: "20150830/us-east-1/iam/aws4_request",
      secret: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
    });
    expect(signature).toBe("5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7");
  });
});

describe("列表 XML", () => {
  it("能读出 s3dfs 风格的 key 和截断标记", () => {
    const xml = `<ListBucketResult>
      <IsTruncated>true</IsTruncated>
      <Contents><Key>jobs/a&amp;b/record.json</Key></Contents>
      <NextContinuationToken>jobs/a&amp;b/record.json</NextContinuationToken>
    </ListBucketResult>`;
    expect(parseListObjects(xml)).toEqual({
      etags: {},
      keys: ["jobs/a&b/record.json"],
      truncated: true,
      next: "jobs/a&b/record.json",
    });
  });
});

describe("S3 客户端", () => {
  it("通过 HTTP 做条件写入和分页，ETag 是 CRC32", async () => {
    const fixture = await startFixture({ accessKey: "AKIAtest", secretKey: "secret", region: "us-east-1" });
    try {
      const store = new S3ObjectStore({
        endpoint: fixture.url,
        accessKey: "AKIAtest",
        secretKey: "secret",
        region: "us-east-1",
      });
      await store.ensureBucket("stardust");
      const body = Buffer.from("abc");
      const first = await store.put("stardust", "jobs/a", body, { ifNoneMatch: "*" });
      expect(first.etag.replaceAll('"', "")).toBe(etagOf(body).replaceAll('"', ""));
      await expect(store.put("stardust", "jobs/a", Buffer.from("nope"), { ifNoneMatch: "*" })).rejects.toBeInstanceOf(PreconditionFailed);
      await expect(store.put("stardust", "jobs/a", Buffer.from("next"), { ifMatch: '"deadbeef"' })).rejects.toBeInstanceOf(PreconditionFailed);
      const second = await store.put("stardust", "jobs/a", Buffer.from("next"), { ifMatch: first.etag });
      const got = await store.get("stardust", "jobs/a");
      expect(got?.body.toString()).toBe("next");
      expect(got?.etag).toBe(second.etag);

      await store.put("stardust", "queue/1", Buffer.from("1"));
      await store.put("stardust", "queue/2", Buffer.from("2"));
      await store.put("stardust", "queue/3", Buffer.from("3"));
      const page = await store.list("stardust", "queue/", { maxKeys: 2 });
      expect(page.keys).toEqual(["queue/1", "queue/2"]);
      expect(page.truncated).toBe(true);
      const rest = await store.list("stardust", "queue/", { maxKeys: 2, startAfter: page.nextStartAfter });
      expect(rest.keys).toEqual(["queue/3"]);
      expect(rest.truncated).toBe(false);
      await store.delete("stardust", "queue/1");
      expect(await store.get("stardust", "queue/1")).toBeNull();
    } finally {
      await fixture.close();
    }
  });
});
