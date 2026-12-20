import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, describe, expect, it } from "bun:test";
import type { JobRecord } from "../src/model.js";
import { ChordQueue } from "../src/queue/chord.js";

function openssl(...args: string[]) {
  execFileSync("openssl", args, { stdio: "ignore" });
}

const dir = mkdtempSync(join(tmpdir(), "stardust-tls-"));
writeFileSync(join(dir, "leaf.ext"), "subjectAltName=IP:127.0.0.1\nextendedKeyUsage=serverAuth,clientAuth\n");
openssl("ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", join(dir, "ca.key"));
openssl("req", "-x509", "-new", "-key", join(dir, "ca.key"), "-subj", "/CN=ca", "-days", "2", "-out", join(dir, "ca.crt"));
openssl("ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", join(dir, "n.key"));
openssl("req", "-new", "-key", join(dir, "n.key"), "-subj", "/CN=n", "-out", join(dir, "n.csr"));
openssl("x509", "-req", "-in", join(dir, "n.csr"), "-CA", join(dir, "ca.crt"), "-CAkey", join(dir, "ca.key"), "-CAcreateserial", "-days", "2", "-extfile", join(dir, "leaf.ext"), "-out", join(dir, "n.crt"));

afterAll(() => {
  delete process.env.STARDUST_TLS_CERT;
  delete process.env.STARDUST_TLS_KEY;
  delete process.env.STARDUST_TLS_CA;
});

describe("队列双向 TLS", () => {
  it("带本集群证书的队列节点互通，明文和不带证书的连接被拒", async () => {
    process.env.STARDUST_TLS_CERT = join(dir, "n.crt");
    process.env.STARDUST_TLS_KEY = join(dir, "n.key");
    process.env.STARDUST_TLS_CA = join(dir, "ca.crt");
    const peers = [{ id: "tq", url: "https://127.0.0.1:19801" }];
    const owner = new ChordQueue(peers, "tq");
    await owner.listen(19801, "127.0.0.1");
    const client = new ChordQueue(peers, "client");
    await client.push({ id: "tls1", job: { id: "tls1" } as JobRecord, etag: "e", kind: "wakeup", readyAt: 0 }, 0);
    expect((await client.pop(0))?.id).toBe("tls1");
    await expect(fetch("http://127.0.0.1:19801/queue/depth", { method: "POST", body: "{}" })).rejects.toThrow();
    await expect(fetch("https://127.0.0.1:19801/queue/depth", { method: "POST", body: "{}", tls: { ca: readFileSync(join(dir, "ca.crt"), "utf8") } } as RequestInit)).rejects.toThrow();
    await owner.close();
  });
});
