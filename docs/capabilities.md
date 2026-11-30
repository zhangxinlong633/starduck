# 能力

| | |
| --- | --- |
| 读者 | 要接入或配置的人 |
| 本文回答 | 路径、提交字段、环境变量 |

## 路径

JSON。`STARDUST_TOKEN` 为空时不检查调用方。设了以后，除 `/health` 外要带 `Authorization: Bearer <token>` 或 `x-stardust-token`。

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| `GET` | `/health` | 进程和桶。`isolation` 是 `process`。`auth` 表示有没有打开令牌 |
| `GET` | `/v1/overview` | 各状态总数、在线节点、最近几条。总数来自计数对象，不扫全部任务 |
| `GET` `PUT` | `/v1/programs` `/v1/programs/:name` | 列出、登记 |
| `GET` | `/v1/programs/:name/config` | 配置文本。查询参数 `version` |
| `POST` | `/v1/jobs` | 提交。`program`、`shell`、`command` 三选一 |
| `GET` | `/v1/jobs` `/v1/jobs/:id` | 列表和详情。可用 `status`、`program`、`limit`、`cursor` 筛选。响应里有 `jobs` 和 `nextCursor`。控制台任务页按这个游标翻页 |
| `GET` | `/v1/jobs/:id/log` `result` `attempts` | 日志、结果、每一轮 |
| `POST` | `/v1/jobs/:id/cancel` `resubmit` | 取消、重提 |
| `GET` | `/v1/workers` | 心跳 |
| `GET` | `/v1/data?prefix=data/` | 浏览数据目录 |
| `GET` `PUT` | `/v1/data/object` | 读、写一个数据对象 |
| `GET` `PUT` `DELETE` | `/v1/kv/:namespace` | KV |

提交字段：`idempotencyKey`、`program`、`programVersion`、`args`、`shell`、`command`、`llmBaseUrl`、`llmModel`、`llmApiKey`、`env`、`timeoutSec`、`maxAttempts`、`visibilityTimeoutSec`、`payloadText`。

`args` 是数组。一句提示词是一项，不要按空格拆开，也不要和 LLM 地址混在一起。`YOUR_DEEPSEEK_API_KEY` 这类占位符不会当成密钥。返回的任务把 `llm.apiKey` 置空。

## 环境变量

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `S3DFS_API_URL` | `http://127.0.0.1:9000` | s3dfs。连不上且未要求必须连接时，改用临时 API |
| `S3DFS_ACCESS_KEY` / `S3DFS_SECRET_KEY` | 空 | 都空则不签名。都有则 SigV4 |
| `S3DFS_REGION` | `us-east-1` | 签名用的 region |
| `STARDUST_BUCKET` | `stardust` | 桶 |
| `STARDUST_PORT` | `9741` | 控制台端口 |
| `STARDUST_API_PORT` | `9740` | Nest 端口 |
| `STARDUST_PUBLIC_URL` | `http://127.0.0.1:9741` | 写给子进程的控制台地址 |
| `STARDUST_TOKEN` | 空 | 调用方令牌。空就是开发模式 |
| `STARDUST_WORKER_ID` | 主机名和 pid | 租约主人 |
| `STARDUST_POLL_MS` | `500` | 领取间隔 |
| `STARDUST_CACHE` | 系统临时目录下的 `stardust-cache` | 程序缓存 |
| `STARDUST_REQUIRE_S3DFS` | 未设置 | `1` 时连不上就失败 |
| `STARDUST_SKIP_SEED` | 未设置 | `1` 时不登记示例 `neo` |
| `NEO_SRC` | `/tmp/NeoAgent` | 有 `config/config.json5` 时，用其中的模型和能力覆盖示例配置。这份文件可以含密钥，只进桶，不进 git |
| `STARDUST_MCP_TRANSPORT` | `stdio` | `stdio` 或 `http` |
| `STARDUST_MCP_HOST` | `127.0.0.1` | HTTP 监听 |
| `STARDUST_MCP_PORT` | `9742` | HTTP 端口，路径 `/mcp` |
| `STARDUST_MCP_TOKEN` | 空 | MCP HTTP 的 Bearer。空则不检查 |
| `STARDUST_DLEVELDB` | 未设置 | `0` 关掉可选的本机热 KV |
