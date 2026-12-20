import "reflect-metadata";
import express, { type NextFunction, type Request, type Response } from "express";
import { NestFactory } from "@nestjs/core";
import type { NestExpressApplication } from "@nestjs/platform-express";
import { handleRequest, stardustTls, tlsServerOptions } from "@stardust/core";
import { AppModule } from "./app.module.js";
import { RuntimeService } from "./runtime.service.js";

// 开了 STARDUST_TLS_*：API 口只收持本集群 CA 所签证书的连接。
const tls = stardustTls();
const app = await NestFactory.create<NestExpressApplication>(AppModule, {
  logger: ["error", "warn"],
  bodyParser: false,
  ...(tls ? { httpsOptions: tlsServerOptions(tls) } : {}),
});
app.enableShutdownHooks();
const runtime = app.get(RuntimeService);
app.use(express.json({ limit: "20mb" }));
app.use((err: unknown, _req: Request, res: Response, next: NextFunction) => {
  if (err instanceof SyntaxError) {
    res.status(400).json({ error: "JSON 解析失败", code: "BadRequest" });
    return;
  }
  next(err);
});
app.use(async (req: Request, res: Response) => {
  const url = new URL(req.originalUrl || req.url, "http://127.0.0.1");
  const result = await handleRequest(runtime.deps, {
    method: req.method,
    pathname: url.pathname,
    searchParams: url.searchParams,
    body: req.body,
    parseError: false,
    authorization: header(req, "authorization"),
    tokenHeader: header(req, "x-stardust-token"),
  });
  if (result.status === 204) {
    res.status(204).end();
    return;
  }
  if (result.text !== undefined) {
    res.status(result.status).type(result.contentType ?? "text/plain").send(result.text);
    return;
  }
  res.status(result.status).json(result.body ?? null);
});
const port = Number(process.env.STARDUST_API_PORT ?? 9740);
const host = process.env.STARDUST_HOST ?? "0.0.0.0";
await app.listen(port, host);
console.log(`星际尘埃 API http://127.0.0.1:${port}`);

function header(req: Request, name: string): string | null {
  const value = req.headers[name];
  if (Array.isArray(value)) return value[0] ?? null;
  return value ?? null;
}
