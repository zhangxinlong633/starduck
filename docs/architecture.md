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
| `queue/{shard}/{readyAt}/{jobId}` | 队列标记。`shard` 是任务 id 的稳定哈希，默认 1024 片，四位十进制。`readyAt` 是 16 位零填充的毫秒，字典序就是到期顺序。改可见性、重试或租约时删掉旧 key，再写新 key |
| `queue/{jobId}` | 旧布局。启动或第一次领取时迁到分片 key，避免原来排着的任务留在原地 |
| `index/by-created/{rev}/{jobId}` | 按创建时间倒序的列表索引 |
| `index/by-status/{status}/{rev}/{jobId}` | 按状态列表 |
| `index/by-program/{name}/{rev}/{jobId}` | 按程序列表 |
| `index/by-status-program/{status}/{name}/{rev}/{jobId}` | 状态加程序 |
| `index/counts.json` | 各状态的总数。总览读这一份 |
| `index/ready.json` | 索引已经补过。之后列表不再扫 `jobs/` |
| `idempotency/{sha256}` | 幂等。`If-None-Match: *` |
| `bin/<name>/manifest.json` | 当前版本指针 |
| `bin/<name>/releases/<version>/` | manifest、artifact、config |
| `data/<name>/` | 程序共享数据 |
| `data/jobs/<id>/` | 这一次任务的目录 |
| `kv/<namespace>/<key>` | KV |
| `workers/<id>/heartbeat.json` | 心跳。超过 30 秒算超时 |

ETag 是 s3dfs 的 CRC32，原样拿回来再送回去。

领取只看自己当前拥有的分片。在线节点是 `workers/{id}/heartbeat.json` 里 30 秒内还有心跳的那些。分片用最高随机权重分给这些节点；某个节点心跳超时后，它的分片由剩下的在线节点接过。没有接上心跳目录时，调用方拥有全部分片。

`claim` 在一个分片里按 key 顺序翻页，领到一条就停，队头的 `readyAt` 还没到就不再 GET。没有排队或运行中的任务时，每个轮询只列一个分片，下次换下一个。有任务但这一轮没领到时，会记下最早的到期时间，到点之前也只轮一个分片。在线节点变了以后，下一轮重新把当前拥有的分片看一遍，领到一条就停。某一条队列对象或任务记录读出来是 5xx（副本缺失也算）时，跳过这一条继续领后面的；worker 进程不会因此退出。

`GET /v1/jobs` 走上面的索引，用 `cursor` 接着翻，不列出 `jobs/`，也不把每一份 `record.json` 都读进来。总览的计数来自 `index/counts.json`。第一次启动如果还没有 `index/ready.json`，会把已有的 `jobs/*/record.json` 补进索引，这一次之后不再扫。

## 进程

隔离只有 `process`。worker 把程序拉进 `STARDUST_CACHE`，按 sha256 缓存，然后 fork。`shell` 是 `/bin/sh -c`。`command` 是数组 exec。子进程不是沙箱，没有 cgroup。

NeoAgent 示例登记为 `bin/neo`。任务级 `llmBaseUrl`、`llmModel`、`llmApiKey` 写进这一次的 `NEO_CONFIG`。占位密钥丢掉。接口和 MCP 的返回里没有 `apiKey`。
