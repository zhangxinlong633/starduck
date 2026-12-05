import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { describe, expect, it } from "bun:test";
import { Catalog } from "../src/coord/catalog.js";
import { JobStore } from "../src/coord/store.js";
import { startMcpHttp } from "../src/mcp/http.js";
import { createStardustMcpServer } from "../src/mcp/server.js";
import { MemoryObjectStore } from "../src/s3/store.js";

async function session() {
  const objects = new MemoryObjectStore();
  const jobs = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0 });
  const catalog = new Catalog(objects, "stardust");
  await jobs.open();
  await catalog.publish({
    name: "echoer",
    version: "1.0.0",
    kind: "program",
    runtime: "shell",
    entry: "run.sh",
    bundle: false,
    artifact: Buffer.from("#!/bin/sh\necho hi\n"),
    configPath: "config.json5",
    configText: 'model: {\n  base_url: "https://api.deepseek.com/v1"\n  name: "deepseek-chat"\n  api_key: "sk-test-fixture"\n}\n',
    env: {},
    args: ["dag", "run", "show_time"],
  });
  const mcp = createStardustMcpServer(jobs, catalog);
  const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
  const client = new Client({ name: "test", version: "0" });
  await mcp.connect(serverTransport);
  await client.connect(clientTransport);
  return {
    client,
    jobs,
    close: async () => {
      await client.close();
      await mcp.close();
    },
  };
}

function textOf(result: unknown): string {
  const content = (result as { content?: unknown }).content;
  if (!Array.isArray(content)) return "";
  const hit = content.find((item) => item && typeof item === "object" && (item as { type?: string }).type === "text") as { text?: string } | undefined;
  return hit?.text ?? "";
}

describe("MCP", () => {
  it("列出调度工具，提交时丢掉占位密钥，返回里没有真密钥", async () => {
    const opened = await session();
    try {
      const tools = await opened.client.listTools();
      const names = tools.tools.map((tool) => tool.name);
      expect(names).toEqual(expect.arrayContaining([
        "list_jobs",
        "submit_job",
        "get_job",
        "get_job_log",
        "get_job_result",
        "cancel_job",
        "resubmit_job",
        "list_programs",
        "get_program_config",
        "list_workers",
        "list_data",
        "put_data",
        "get_kv",
        "put_kv",
        "delete_kv",
      ]));
      expect(names).not.toContain("put_object");

      const submitted = await opened.client.callTool({
        name: "submit_job",
        arguments: {
          idempotencyKey: "mcp-1",
          program: "echoer",
          args: ["查看上海的天气"],
          llmBaseUrl: "https://api.deepseek.com/v1",
          llmModel: "deepseek-chat",
          llmApiKey: "sk-test-fixture",
        },
      });
      const body = textOf(submitted);
      expect(body).toContain("查看上海的天气");
      expect(body).toContain("https://api.deepseek.com/v1");
      expect(body).not.toContain("sk-test-fixture");
      const id = JSON.parse(body).job.id as string;
      const stored = await opened.jobs.get(id);
      expect(stored?.llm?.apiKey).toBeNull();
      expect(await opened.jobs.secretFor(id)).toBe("sk-test-fixture");

      const placeholder = await opened.client.callTool({
        name: "submit_job",
        arguments: {
          idempotencyKey: "mcp-2",
          shell: "echo 星际尘埃",
          llmApiKey: "YOUR_DEEPSEEK_API_KEY",
        },
      });
      expect(textOf(placeholder)).toContain("echo 星际尘埃");
      expect(JSON.parse(textOf(placeholder)).job.llm.apiKey).toBeNull();

      const config = await opened.client.callTool({ name: "get_program_config", arguments: { name: "echoer" } });
      expect(textOf(config)).toContain("deepseek-chat");
      expect(textOf(config)).not.toContain("sk-test-fixture");

      await opened.client.callTool({ name: "put_data", arguments: { key: "data/echoer/note.txt", text: "尘埃" } });
      const data = await opened.client.callTool({ name: "get_data", arguments: { key: "data/echoer/note.txt" } });
      expect(textOf(data)).toContain("尘埃");

      await opened.client.callTool({ name: "put_kv", arguments: { namespace: "echoer", key: "agent/name", text: "neo" } });
      const kv = await opened.client.callTool({ name: "get_kv", arguments: { namespace: "echoer", key: "agent/name" } });
      expect(textOf(kv)).toContain("neo");
      await opened.client.callTool({ name: "delete_kv", arguments: { namespace: "echoer", key: "agent/name" } });
      const missing = await opened.client.callTool({ name: "get_kv", arguments: { namespace: "echoer", key: "agent/name" } });
      expect(missing.isError).toBe(true);

      const cancelled = await opened.client.callTool({ name: "cancel_job", arguments: { id } });
      expect(textOf(cancelled)).toContain("cancelled");
    } finally {
      await opened.close();
    }
  });

  it("Streamable HTTP 在 /mcp 上完成一次初始化", async () => {
    const objects = new MemoryObjectStore();
    const jobs = new JobStore({ objects, bucket: "stardust", retryDelayMs: () => 0 });
    const catalog = new Catalog(objects, "stardust");
    await jobs.open();
    const running = await startMcpHttp({ jobs, catalog, host: "127.0.0.1", port: 0, token: "fixture-token" });
    const client = new Client({ name: "http-test", version: "0" });
    const transport = new StreamableHTTPClientTransport(new URL(`http://127.0.0.1:${running.port}/mcp`), {
      requestInit: { headers: { authorization: "Bearer fixture-token" } },
    });
    try {
      await client.connect(transport);
      const tools = await client.listTools();
      expect(tools.tools.map((tool) => tool.name)).toContain("submit_job");
      const denied = await fetch(`http://127.0.0.1:${running.port}/mcp`, { method: "POST", body: "{}" });
      expect(denied.status).toBe(401);
    } finally {
      await client.close();
      await running.close();
    }
  });
});
