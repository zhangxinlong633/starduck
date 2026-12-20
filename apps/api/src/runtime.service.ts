import { Injectable, type OnModuleInit } from "@nestjs/common";
import { openRuntime, seedSample, type AppDeps } from "@stardust/core";

@Injectable()
export class RuntimeService implements OnModuleInit {
  deps!: AppDeps;

  async onModuleInit(): Promise<void> {
    const opened = await openRuntime();
    if (process.env.STARDUST_SKIP_SEED !== "1") await seedSample(opened.catalog, console.log);
    const note = "每个任务 fork 一个进程。";
    console.log(`星际尘埃  bucket=${opened.cfg.bucket}  s3dfs=${opened.endpoint}`);
    if (opened.endpoint !== opened.cfg.endpoint) {
      console.log(`连不上 ${opened.cfg.endpoint}。已在本机起了同协议的临时 API，只供演示。指到正在跑的 s3dfs 后会直接用它。`);
    } else if (opened.fallback) {
      console.log("这一份是临时存储，重启就没了。");
    }
    this.deps = {
      jobs: opened.jobs,
      catalog: opened.catalog,
      isolation: "process",
      note,
      bucket: opened.cfg.bucket,
      endpoint: opened.endpoint,
      publicUrl: opened.cfg.publicUrl,
      fallback: opened.fallback,
      token: opened.cfg.token,
      cron: opened.cron,
      nodeAuth: opened.nodeAuth,
    };
  }
}
