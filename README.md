# 星际尘埃

<img src="docs/assets/stardust-logo.jpg" alt="星际尘埃" width="480">

调度层。任务、日志、结果、程序和运行数据都放在 [s3dfs](https://github.com/zhangxinlong633/s3dfs) 里。Worker 用条件写领租约，为每个任务 fork 一个进程，跑完把退出码、标准输出、标准错误和数据目录写回去。

不另起数据库。协调用 s3dfs 的 `If-Match` 和 `If-None-Match`。ETag 是 s3dfs 的 CRC32，原样拿回来再送回去。密钥留空就是不签名的开发模式。`pnpm dev` 连不上 `:9000` 时，会在本机另起一个同协议的临时 API。

这不是沙箱。命令就在 worker 那台机器上跑。macOS 和 Linux 都可以。建议把仓库放在 `/Users/bruce/git/stardust`。

## 架构

```text
提交方 / 控制台 :9741
  │  POST /v1/jobs
  ▼
s3dfs  桶 stardust
  ▲
  │  列举 queue/，条件更新 record，写 workers/<id>
worker（任意节点）
  │  读 bin/，拉到本地缓存
  │  fork/exec
  ▼
子进程（shell、Python、Node、二进制、NeoAgent）
  │
  ▼
jobs/{id}/log、result，以及 data/
```

`shell` 用 `/bin/sh -c`。`command` 是参数数组，直接 exec。登记过的程序按运行时启动：shell 用 `/bin/sh` 跑入口，node / python / binary 直接 exec。

子进程不继承 worker 的密钥。它看得到这些环境变量：

| 变量 | 含义 |
| --- | --- |
| `STARDUST_JOB_ID` / `STARDUST_ATTEMPT` | 任务身份 |
| `STARDUST_PAYLOAD` / `STARDUST_RESULT` | 输入文件，以及要写回的结果文件 |
| `STARDUST_DATA` | `data/<程序名>/` 的本地副本 |
| `STARDUST_JOB_DATA` | `data/jobs/<jobId>/` 的本地副本 |
| `STARDUST_PROGRAM` / `STARDUST_PROGRAM_VERSION` / `STARDUST_PROGRAM_DIR` | 拉下来的程序 |
| `STARDUST_CONFIG` | 配置文件（在包里时） |
| `STARDUST_S3_ENDPOINT` / `STARDUST_BUCKET` | 当前这套 s3dfs |
| `STARDUST_KV_URL` / `STARDUST_KV_NAMESPACE` | 控制台 KV，默认 namespace 是程序名 |
| `STARDUST_DLEVELDB` / `STARDUST_DLEVELDB_BIN` | 只有本机有 dleveldb 时才有 |

跑完之后，worker 把 `STARDUST_DATA` 写回 `data/<程序名>/`，把 `STARDUST_JOB_DATA` 写回 `data/jobs/<jobId>/`。符号链接不跟随，避免把程序包再传一遍。

## 对象

默认桶 `stardust`。

| key | 内容 |
| --- | --- |
| `idempotency/{sha256}` | 幂等键。`If-None-Match: *` 占位 |
| `jobs/{id}/record.json` | 状态、租约、程序、次数。`isolation` 为 `process` |
| `jobs/{id}/attempts/{n}.json` | 每一轮的退出码和错误 |
| `jobs/{id}/payload` `log` `result` `error` | 输入、日志、结果、错误 |
| `queue/{id}` | `{readyAt}`。领取提示，事实以 record 为准 |
| `bin/<name>/manifest.json` | 当前版本指针 |
| `bin/<name>/releases/<version>/manifest.json` | 名字、版本、入口、运行时、校验、默认参数 |
| `bin/<name>/releases/<version>/artifact` | 单文件，或 `.tgz` 程序包 |
| `bin/<name>/releases/<version>/config` | 配置文本，方便控制台直接看 |
| `data/<name>/` | 这个程序的共享运行数据 |
| `data/jobs/<jobId>/` | 这一次任务的工作区 |
| `kv/<namespace>/<key>` | 所有节点看见的同一份 KV |
| `workers/<id>/heartbeat.json` | 节点心跳 |

一次领取：

1. 提交用 `If-None-Match: *` 占住幂等键。同一个键再提交，返回原来的任务。
2. Worker 读 record。`queued`，或者 `running` 但租约过期，才用 `If-Match` 改成 `running`。
3. 没抢到得到 412，换下一条。
4. 执行中按可见性超时的三分之一续租。续不上就停掉这次执行。
5. 成功或失败也用 `If-Match`。令牌对不上就放弃。
6. 退出码非 0 或超时，次数没到就回到 `queued` 并退避。次数用尽标记 `failed`。

执行至少一次。日志和结果以最后一轮为准。

## 程序

可以已经放在桶里，也可以从控制台或接口登记。`program`、`shell`、`command` 三者给一个。临时命令保持原来的用法。

```bash
curl -sS -X PUT http://127.0.0.1:9741/v1/programs/echoer \
  -H 'content-type: application/json' \
  -d '{"version":"1.0.0","kind":"program","runtime":"shell","entry":"run.sh","artifactText":"#!/bin/sh\necho 星际尘埃\n"}'

curl -sS -X POST http://127.0.0.1:9741/v1/jobs \
  -H 'content-type: application/json' \
  -d '{"idempotencyKey":"echo-1","program":"echoer"}'
```

任意节点的 worker 读 manifest，把程序包拉进本地缓存（校验 sha256），准备数据目录，然后 fork。缓存按版本复用。

`runtime`：`shell`、`node`、`python`、`binary`。`kind`：`agent` 或 `program`，只是登记时的分类。

## 示例：NeoAgent

[NeoAgent](https://github.com/zhangxinlong633/NeoAgent) 是第一个示例程序，不是调度器。`pnpm dev` 会把它登记成 `bin/neo`，版本 `1.0.0-sample`。包里是源码、Makefile、`dags/`、`capabilities/`，加上 `examples/neo/run.sh` 和一份不带密钥的配置。默认参数是 `dag run show_time`。

示例配置是 DeepSeek：`https://api.deepseek.com/v1`，模型 `deepseek-chat`，密钥是占位符 `YOUR_DEEPSEEK_API_KEY`。`show_time` 不访问模型。对话和带 `llm` 步骤的 DAG 需要一把可用密钥。

控制台选中程序后，会读已登记的配置，把 LLM 地址和模型名填进单独的输入框。密钥放在密码框里；占位符留空，不当成真密钥。参数框是一整段提示词，例如「查看上海的天气」，留空则用默认的 `dag run show_time`。

提交后 worker 以登记配置为底，把这次的地址、模型名和有效密钥写进 `NEO_CONFIG` 指向的运行时 json5。Neo 没有 `NEO_BASE_URL`，所以地址必须写进这个文件。有效密钥同时放进 `NEO_API_KEY`。占位符不会覆盖配置里已有的密钥，也不会导出到环境变量。任务接口的返回里不带密钥。

`NEO_SRC`（默认 `/tmp/NeoAgent`）下面如果有 `config/config.json5`，登记或再次 `pnpm dev` 时会用其中的 `model` 和 `capability_matrix` 覆盖桶里的程序配置。这份本机文件可以含密钥，它只进桶，不进 git。

包装脚本在每台机器上如果没有 `neo` 二进制就 `make`。会话目录 `.neo` 指到 `data/neo/.neo`，`MEMORY.md` 写到 `data/neo/MEMORY.md`。每次启动往 `data/neo/runs.log` 加一行。这些都不进源码树。任务自己的文件在 `data/jobs/<jobId>/`。

手动重新打包：

```bash
pnpm pack:neo
NEO_SRC=/path/to/NeoAgent pnpm dev
```

## KV

默认 KV 就是 s3dfs 上的 `kv/<namespace>/<key>`，所以每个节点看见的是同一份。

```bash
curl -sS -X PUT http://127.0.0.1:9741/v1/kv/neo/item \
  -H 'content-type: application/json' \
  -d '{"key":"agent/name","text":"neo"}'
```

接口还有 `GET /v1/kv/:namespace`、`GET` 和 `DELETE /v1/kv/:namespace/item?key=`。

如果节点的 `PATH` 里有 `dleveldb`，worker 会额外设置 `STARDUST_DLEVELDB`（默认 `~/.stardust/dleveldb`）和 `STARDUST_DLEVELDB_BIN`。这是本机热数据，不参与租约，也不跨节点复制。集群启动不需要它。设 `STARDUST_DLEVELDB=0` 就关掉。持久的事实仍然是 `kv/`。

## 接口

JSON，没有调用方鉴权。放在内网里。

| 方法 | 路径 | 作用 |
| --- | --- | --- |
| `GET` | `/health` | 进程和桶。`isolation` 是 `process` |
| `GET` | `/v1/overview` | 排队、成功、失败、节点 |
| `GET` `PUT` | `/v1/programs` `/v1/programs/:name` | 列出、登记 |
| `GET` | `/v1/programs/:name/config` | 配置文本 |
| `POST` | `/v1/jobs` | 提交。`program`、`shell`、`command` 三选一 |
| `GET` | `/v1/jobs` `/v1/jobs/:id` | 列表和详情。可用 `status`、`program` 筛选 |
| `GET` | `/v1/jobs/:id/log` `result` `attempts` | 日志、结果、每一轮 |
| `POST` | `/v1/jobs/:id/cancel` `resubmit` | 取消、重提 |
| `GET` | `/v1/workers` | 心跳。超过 30 秒算超时 |
| `GET` | `/v1/data?prefix=data/` | 浏览数据目录 |
| `GET` `PUT` | `/v1/data/object` | 读、写一个数据对象 |
| `GET` `PUT` `DELETE` | `/v1/kv/:namespace` | KV |

控制台在 [http://127.0.0.1:9741](http://127.0.0.1:9741)。侧栏是总览、程序、任务、提交、节点、数据、KV。

## MCP

调度平面另有一套标准 MCP，给 Cursor 和其他客户端调用。它走同一套任务、程序、节点、数据和 KV，不提供 s3dfs 的桶操作。

默认是 stdio。日志写到 stderr，stdout 只留给协议。

```bash
pnpm mcp
```

| 变量 | 作用 |
| --- | --- |
| `STARDUST_MCP_TRANSPORT` | `stdio`（默认）或 `http` |
| `STARDUST_MCP_HOST` | HTTP 监听地址，默认 `127.0.0.1` |
| `STARDUST_MCP_PORT` | HTTP 端口，默认 `9742`，路径是 `/mcp` |
| `STARDUST_MCP_TOKEN` | 设了之后，HTTP 要带 `Authorization: Bearer` |

Cursor 的 `mcp.json` 可以这样接 stdio。把路径换成这台机器上的仓库：

```json
{
  "mcpServers": {
    "stardust": {
      "command": "pnpm",
      "args": ["--dir", "/path/to/stardust", "mcp"]
    }
  }
}
```

HTTP 和现有控制台分开起，地址是 `http://127.0.0.1:9742/mcp`。需要令牌时在客户端请求头里加 `Authorization: Bearer <STARDUST_MCP_TOKEN>`。

```bash
STARDUST_MCP_TRANSPORT=http STARDUST_MCP_TOKEN=local-only pnpm mcp
```

工具：

| 工具 | 作用 |
| --- | --- |
| `list_jobs` `get_job` `get_job_log` `get_job_result` `get_job_attempts` | 查任务、日志、结果和每一轮 |
| `submit_job` | `program`、`shell`、`command` 三选一，另有 `args`、`llmBaseUrl`、`llmModel`、`llmApiKey` |
| `cancel_job` `resubmit_job` | 取消、重提 |
| `list_programs` `get_program` `get_program_config` | 程序和配置。配置里的 `api_key` 会打码 |
| `list_workers` | 节点心跳 |
| `list_data` `get_data` `put_data` | `data/` |
| `list_kv` `get_kv` `put_kv` `delete_kv` | KV |

`submit_job` 的返回和 `get_job` 都不带 API key。占位符不会被当成密钥。

## 怎么跑

Node.js 22 以上。先有 s3dfs 的话用它；没有也能看控制台。

```bash
cd /Users/bruce/git/stardust
pnpm install
pnpm test
cp .env.example .env   # 按需要改
pnpm dev
```

```bash
pnpm api
pnpm worker
pnpm submit -- --shell 'echo 星际尘埃' --idempotency-key demo-1
```

`STARDUST_REQUIRE_S3DFS=1` 时，连不上 s3dfs 就直接失败，不再起临时 API。

Docker 只跑调度进程，s3dfs 仍在宿主机 `:9000`。

```bash
docker compose up --build
```

## 测试

`pnpm test` 覆盖领取、租约、重试、幂等、API、SigV4、MCP 工具，以及真的 fork 出来的 `echo 星际尘埃`。

另外有：登记程序并跑完、共享数据和任务目录写回、KV、重提。NeoAgent 的用例会打包 `bin/neo`，执行 `dag run show_time`，并检查 `data/neo/runs.log`。第一次会在本机 `make`。

## 还没做

- 多租户、调用方鉴权、配额。
- Worker 自动扩缩。现在每台机器自己来领。
- 沙箱、cgroup、CPU 和内存配额。
- 日志按追加写。现在整段覆盖 `jobs/{id}/log`。
- 队列分片。
- 同一份 `data/<name>/` 被多个任务同时写时的合并。现在后写的对象覆盖先写的。
- 跨站点复制。
