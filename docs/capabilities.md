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
| `GET` | `/v1/overview` | 排队、成功、失败、节点、队列深度、领取失败、重启次数、s3dfs 是否超时 |
| `GET` `PUT` | `/v1/programs` `/v1/programs/:name` | 列出、登记 |
| `GET` | `/v1/programs/:name/config` | 配置文本。查询参数 `version` |
| `POST` | `/v1/jobs` | 提交。`program`、`shell`、`command` 三选一 |
| `GET` | `/v1/jobs` `/v1/jobs/:id` | 列表和详情。可用 `status`、`program` 筛选 |
| `GET` | `/v1/jobs/:id/log` `result` `attempts` | 日志、结果、每一轮 |
| `POST` | `/v1/jobs/:id/cancel` `resubmit` | 取消、重提 |
| `GET` | `/v1/workers` | 心跳。开启节点认证时，没通过核对的心跳按离线算，带 `authError` |
| `GET` `PUT` | `/v1/nodes/:id/credential` | 读、登记节点凭证。只收本集群 CA 签发、没过期、没被吊销的。凭证带 `labels` 时，这台领取只能用其中的标签 |
| `POST` | `/v1/nodes/:id/revoke` | 吊销这台在 `at`（默认现在）及以前签发的凭证 |
| `GET` | `/v1/data?prefix=data/` | 浏览数据目录 |
| `GET` `PUT` | `/v1/data/object` | 读、写一个数据对象 |
| `GET` `PUT` `DELETE` | `/v1/kv/:namespace` | KV |

提交字段：`idempotencyKey`、`program`、`programVersion`、`args`、`shell`、`command`、`llmBaseUrl`、`llmModel`、`llmApiKey`、`env`、`timeoutSec`、`maxAttempts`、`visibilityTimeoutSec`、`payloadText`、`priority`、`delaySec`、`caller`、`dependsOn`、`callbackUrl`、`label`、`memoryMaxMb`、`cpuMaxSec`。

`priority` 和 FreeBSD 的 nice 一样，是 -20 到 20，越小越先跑，默认 0。`delaySec` 是延迟多少秒再进入可领取状态，默认 0，最长一天。`caller` 用来计配额。`dependsOn` 是要等成功的任务 id。`callbackUrl` 在结束时 POST。`label` 只交给带同样标签的 worker。`memoryMaxMb` 和 `cpuMaxSec` 在 Linux 上用 prlimit 限制子进程。

`POST /v1/cron` 用 `intervalSec` 反复入队。`POST /v1/workers/:id/drain` 让那台机器不再领新任务，`DELETE` 恢复。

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
| `STARDUST_TOKEN` | 空 | 调用方令牌。空就是开发模式。`STARDUST_REQUIRE_S3DFS=1` 时必须设置。队列口 `:9750` 和 MCP HTTP 用同一把 |
| `STARDUST_WORKER_ID` | 主机名和 pid | 租约主人 |
| `STARDUST_NODE_CA` | 空 | 集群 CA 公钥（base64 的 SPKI DER）。设了就开启节点认证：队列持有方拒绝没有有效凭证的领取，工人清单不认没签名的心跳 |
| `STARDUST_NODE_KEY_FILE` | 空 | 工人的 Ed25519 私钥（PEM）。开启节点认证时工人必须设置；没有有效凭证时不领取 |
| `STARDUST_POLL_MS` | `500` | 领取间隔 |
| `STARDUST_CONCURRENCY` | `1` | 一台 worker 同时跑几个任务，最多 32 |
| `STARDUST_AUTOSCALE` | 未设置 | `1` 时并发从 1 涨到 `STARDUST_CONCURRENCY` |
| `STARDUST_QUOTA` | `0` | 每个 `caller` 同时未结束的任务数，0 是不限制 |
| `STARDUST_RATE_PER_MIN` | `0` | 每个调用方每分钟最多提交多少条，0 是不限制 |
| `STARDUST_LABELS` | 空 | worker 能领的标签，逗号分开。空标签的任务谁都能领 |
| `STARDUST_RETENTION_SEC` | `604800` | 成功、失败、取消的记录保留多久。默认 7 天。`0` 是一直留着 |
| `STARDUST_CALLBACK_ALLOW` | 空 | 回调主机名允许名单，逗号分开。空着时拒绝本机、内网和元数据地址 |
| `STARDUST_MEMORY_MB` | `0` | 这台 worker 同时跑的任务内存上限。0 是不预订。放不下的任务退回队列 |
| `STARDUST_QUEUE_HOST` | `0.0.0.0` | 队列口绑定地址。生产模式要写成这台机器的内网地址 |
| `STARDUST_QUEUE_PEERS_FILE` | 空 | 队列对端文件，写法和 `STARDUST_QUEUE_PEERS` 一样（逗号或换行分隔）。设了就以文件为准，按 `STARDUST_QUEUE_PEERS_POLL_MS`（默认 5000）重读；对端变了就热切换，把不再归本机持有的队列条目（包括已领走的，带原租约到期时间）交给新持有方，给新后继补副本。文件缺失或写坏时保持原样 |
| `STARDUST_TLS_CERT` / `STARDUST_TLS_KEY` / `STARDUST_TLS_CA` | 未设置 | 三个 PEM 文件路径，要一起配。配了以后 API 口和队列口换成 HTTPS，只收持 `STARDUST_TLS_CA` 所签证书的连接；访问 s3dfs 和别的队列节点时，`https://` 地址带上本机证书。`S3DFS_API_URL` 和队列对端要写成 `https://`。stardust 只读文件，不签证、不轮换，换证书要重启 |
| `STARDUST_CACHE` | 系统临时目录下的 `stardust-cache` | 程序缓存 |
| `STARDUST_REQUIRE_S3DFS` | 未设置 | `1` 时连不上就失败 |
| `STARDUST_SKIP_SEED` | 未设置 | `1` 时不登记示例 `neo` |
| `NEO_SRC` | `/tmp/NeoAgent` | 有 `config/config.json5` 时，用其中的模型和能力覆盖示例配置。这份文件可以含密钥，只进桶，不进 git |
| `STARDUST_MCP_TRANSPORT` | `stdio` | `stdio` 或 `http` |
| `STARDUST_MCP_HOST` | `127.0.0.1` | HTTP 监听 |
| `STARDUST_MCP_PORT` | `9742` | HTTP 端口，路径 `/mcp` |
| `STARDUST_MCP_TOKEN` | 空 | MCP HTTP 的 Bearer。空则不检查 |
| `STARDUST_DLEVELDB` | 未设置 | `0` 关掉可选的本机热 KV |
