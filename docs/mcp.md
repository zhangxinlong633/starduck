# MCP

| | |
| --- | --- |
| 读者 | 要把 MCP 客户端接到星际尘埃的人 |
| 本文回答 | 进程放在哪、有哪些工具、怎么启动、怎么配到 Cursor |
| Agent 先读 | [给 Agent](agent.md) |

MCP 进程是 `apps/mcp`。它和 API、worker 一样读写 s3dfs 桶里的调度对象。它不提供 s3dfs 的桶操作，也不自己执行命令。

```mermaid
flowchart LR
  Agent["MCP 客户端"] --> Mcp["apps/mcp"]
  Mcp --> Bucket["s3dfs 桶"]
  Worker["worker"] --> Bucket
```

## 启动

先让调度数据有地方放。`pnpm dev` 会在没有 s3dfs 时起临时 API。MCP 单独跑时也会做同样的事，但那是它自己的进程，和已经起来的 API 不是同一份内存。要对着正在用的桶，把 `S3DFS_API_URL` 指过去。

```bash
pnpm mcp
```

stdio 的标准输出只放 MCP 报文。日志在标准错误。

```bash
export STARDUST_MCP_TRANSPORT=http
export STARDUST_MCP_TOKEN=local-token
pnpm mcp
```

HTTP 是 Streamable HTTP，路径 `/mcp`。会话在内存里，空闲 30 分钟丢掉，最多 128 个。

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `S3DFS_API_URL` | `http://127.0.0.1:9000` | 调度对象所在的 s3dfs |
| `STARDUST_MCP_TRANSPORT` | `stdio` | `stdio` 或 `http` |
| `STARDUST_MCP_HOST` | `127.0.0.1` | HTTP 地址 |
| `STARDUST_MCP_PORT` | `9742` | HTTP 端口 |
| `STARDUST_MCP_TOKEN` | 空 | HTTP 的 Bearer。空则本机不检查 |

这是 MCP 自己的令牌，和 `STARDUST_TOKEN` 不是同一层。`STARDUST_TOKEN` 保护 Nest 的 `/v1`。MCP 直接写桶，不经过 Nest。

## 接到客户端

Cursor 的 `mcp.json`：

```json
{
  "mcpServers": {
    "stardust": {
      "command": "bun",
      "args": ["apps/mcp/src/main.ts"],
      "env": {
        "S3DFS_API_URL": "http://127.0.0.1:9000"
      }
    }
  }
}
```

HTTP 客户端指向 `http://127.0.0.1:9742/mcp`。设了 `STARDUST_MCP_TOKEN` 时加上 `Authorization: Bearer`。

## 工具

| 工具 | 作用 |
| --- | --- |
| `list_jobs` `get_job` `get_job_log` `get_job_result` `get_job_attempts` | 查任务、日志、结果和每一轮 |
| `submit_job` | `program`、`shell`、`command` 三选一，另有 `args`、`llmBaseUrl`、`llmModel`、`llmApiKey` |
| `cancel_job` `resubmit_job` | 取消、重提 |
| `list_programs` `get_program` `get_program_config` | 程序和配置。配置里的 `api_key` 会打码 |
| `list_workers` | 节点心跳 |
| `list_data` `get_data` `put_data` | `data/` |
| `list_kv` `get_kv` `put_kv` `delete_kv` | KV |

`submit_job` 和 `get_job` 的返回都不带 API key。
