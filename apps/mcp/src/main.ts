import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { createStardustMcpServer, openRuntime, seedSample, startMcpHttp } from "@stardust/core";

const opened = await openRuntime();
await seedSample(opened.catalog);
if (opened.fallback) console.error("连不上 s3dfs。MCP 使用本进程里的临时 API。");
if (opened.cfg.mcpTransport === "http") {
  const running = await startMcpHttp({
    jobs: opened.jobs,
    catalog: opened.catalog,
    host: opened.cfg.mcpHost,
    port: opened.cfg.mcpPort,
    token: opened.cfg.mcpToken,
  });
  console.error(`星际尘埃 MCP http://${opened.cfg.mcpHost}:${running.port}/mcp`);
} else {
  const server = createStardustMcpServer(opened.jobs, opened.catalog);
  await server.connect(new StdioServerTransport());
}
