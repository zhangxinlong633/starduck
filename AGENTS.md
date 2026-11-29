# 依赖和产出物放哪里

1. `apps/` 和 `packages/` 只放源码。这里出现的 `node_modules`、`dist`、`.next`、`build`、`*.tsbuildinfo` 是本机安装或编译的中间结果。

2. 调度语义在 `packages/core`。Nest、Next、worker、MCP 只做进程入口，不另写一套领取和租约。

3. `node_modules`、`dist`、`.next`、`build`、`*.tsbuildinfo`、`apps/web/next-env.d.ts` 不进 git。本机再开发前执行 `pnpm install`。

4. 不要把真实模型密钥、`.env`、本机 NeoAgent 的 `config.json5` 写进仓库。示例只用 `YOUR_DEEPSEEK_API_KEY`。测试只用 `sk-test-fixture`。
