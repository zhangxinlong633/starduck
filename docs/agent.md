# 给 Agent

| | |
| --- | --- |
| 读者 | 要提交或查看任务的 Agent |
| 本文回答 | 先调哪个工具，换一台机器以后任务还在不在 |

先读 [MCP](mcp.md) 把进程接上。存储是 s3dfs 桶，不是 MCP 进程的内存。另一台机器用同一个 `S3DFS_API_URL`、同一对密钥、同一个 `STARDUST_BUCKET`，就能看见这些任务。

1. `list_programs` 看有没有要用的程序。示例是 `neo`。
2. `get_program_config` 看模型地址。返回里的密钥已打码。真正的密钥只在 `submit_job` 的 `llmApiKey` 里传，而且不要把占位符传上去。
3. `submit_job` 提交。`program`、`shell`、`command` 给一个。提示词放进 `args` 的一项。记下 `idempotencyKey`，重试时用同一把。
4. `get_job` 看状态。结束后 `get_job_log` 和 `get_job_result`。
5. 要停掉还没结束的任务，用 `cancel_job`。要再跑一遍，用 `resubmit_job`。

`neo` 的默认参数 `dag run show_time` 不调用模型。对话和带 llm 的步骤才需要可用的密钥。密钥不会出现在工具返回里。

数据在 `data/<程序名>/` 和 `data/jobs/<任务 id>/`。KV 用 `list_kv` / `get_kv`。这些对象跟任务一样留在桶里。

不要调用 s3dfs 的对象工具来改 `jobs/` 下面的记录。租约和幂等由调度器写。
