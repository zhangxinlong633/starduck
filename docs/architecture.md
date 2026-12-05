# 架构

| | |
| --- | --- |
| 读者 | 要看清进程边界的人 |
| 本文回答 | 控制台、API、worker、MCP 各自拥有什么，对象放在哪 |

```mermaid
flowchart TB
  Web["apps/web Next.js :9741"] --> Api["apps/api Nest.js :9740"]
  Mcp["apps/mcp"] --> Bucket["s3dfs 桶 stardust"]
  Api --> Bucket
  Worker["apps/worker"] --> Bucket
  Worker --> Child["子进程"]
```

控制台不保存任务。它把 `/health` 和 `/v1` 转到 Nest。令牌如果设置了，由 Next 进程加在转发的请求上，不放进浏览器包。

Nest 不执行命令。它读写桶里的记录。worker 另开进程领取。MCP 也直接读写同一套桶对象，不把 s3dfs 的桶操作暴露成工具。

临时 API 只在连不上 `S3DFS_API_URL` 且没有 `STARDUST_REQUIRE_S3DFS=1` 时出现。`pnpm dev` 在父进程里起它，API 和 worker 共用那个地址。单独跑 `pnpm api` 时，临时 API 在 API 进程里，另一个 worker 看不见它。

## 对象

| Key | 内容 |
| --- | --- |
| `jobs/{id}/record.json` | 任务。更新带 `If-Match` |
| `jobs/{id}/log` `result` `error` | 日志、结果、错误 |
| `jobs/{id}/attempts/{n}.json` | 每一轮 |
| `queue/snapshot/{nodeId}.json` | 内存队列的快照。领取在 worker 内存里，不靠 `queue/{id}` |
| `idempotency/{sha256}` | 幂等。`If-None-Match: *` |
| `bin/<name>/manifest.json` | 当前版本指针 |
| `bin/<name>/releases/<version>/` | manifest、artifact、config |
| `data/<name>/` | 程序共享数据 |
| `data/jobs/<id>/` | 这一次任务的目录 |
| `kv/<namespace>/<key>` | KV |
| `workers/<id>/heartbeat.json` | 心跳。超过 30 秒算超时 |

ETag 是 s3dfs 的 CRC32，原样拿回来再送回去。

## 进程

隔离方式记成 `process`。worker 把程序拉进 `STARDUST_CACHE`，按 sha256 缓存，然后 fork。`shell` 是 `/bin/sh -c`。`command` 是数组 exec。macOS 上在 exec 之前套 Seatbelt：家目录不能读，任务目录以外不能写。Linux 上还是普通进程，可以加 `prlimit`，没有 cgroup。

NeoAgent 示例登记为 `bin/neo`。任务级 `llmBaseUrl`、`llmModel`、`llmApiKey` 写进这一次的 `NEO_CONFIG`。占位密钥丢掉。接口和 MCP 的返回里没有 `apiKey`。
