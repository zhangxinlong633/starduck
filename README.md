# Stardust

[中文](README.zh-CN.md) | **English**

<img src="docs/assets/stardust-logo.jpg" alt="A small outpost of servers, a terminal, and dishes on a wasteland planet" width="480">

Stardust is a job scheduler whose only durable store is [s3dfs](https://github.com/zhangxinlong633/s3dfs). One machine is enough. There is no extra database and no paid service. A worker claims a job, then fork/execs it. That process is not a sandbox.

The console is Next.js. The API is Nest.js. Both run on Bun. If s3dfs is not listening on `:9000` and the keys are empty, `pnpm dev` starts a temporary API that speaks the same protocol, so the console still opens.

An agent uses the same queue through [MCP](docs/mcp.md). The contract is [For agents](docs/agent.md).

## Features

| Feature | What it does today |
| --- | --- |
| One durable store | Jobs, programs, data, and KV live in one s3dfs bucket. Coordination uses `If-Match` and `If-None-Match` |
| Claim, lease, retry | A worker claims a visible job, holds a lease, and retries with backoff. The same idempotency key returns the original job |
| Process fork | `shell` runs under `/bin/sh -c`. `command` is exec'd. `program` is downloaded, cached, and fork'd. Isolation is `process` |
| Programs | `bin/<name>` keeps a pointer and versioned releases. The sample program is NeoAgent |
| Data and KV | `data/<name>/` and `data/jobs/<id>/` go out with the job and come back. KV is shared across workers |
| Console | 总览, 程序, 任务, 提交, 节点, 数据, KV. The submit page fills the LLM URL and model from the registered config. The key is a password field. Placeholders are not keys |
| Optional caller token | An empty `STARDUST_TOKEN` is unsigned dev mode. A set token requires `Authorization: Bearer` or `x-stardust-token` on `/v1`. `/health` stays open |
| MCP | List, submit, get, cancel, and resubmit jobs. Read logs and results. List programs, config, and workers. Read and write data and KV |

Not provided yet: multi-tenant auth, quotas, a sandbox, cgroup limits, log append, queue sharding, and merge when two jobs write the same `data/<name>/` object. See [Todo](docs/todo.md).

## Documents

| Document | Reader | Question |
| --- | --- | --- |
| [Architecture](docs/architecture.md) | Someone tracing process boundaries | What the console, API, worker, and MCP each own |
| [Capabilities](docs/capabilities.md) | Someone integrating or configuring | Routes and environment variables |
| [For agents](docs/agent.md) | An agent that will submit or inspect jobs | Which tool to call, and what is still there on another machine |
| [MCP](docs/mcp.md) | Someone connecting an agent client | How to start the server and wire Cursor |
| [Deploy](docs/deploy.md) | Someone running one machine | systemd and Docker, and how the process talks to s3dfs |
| [Testing](docs/testing.md) | Someone deciding if this round can ship | What the tests cover, and what they still miss |
| [Business](docs/business.md) | Someone running real work on it | What it can promise, and what it cannot |
| [Security](docs/security.md) | Someone deciding if it can sit on a production network | Where the boundary is, and what is still open |
| [Product](docs/product.md) | Someone deciding if the console is ready to hand to people | Where the pages fail to explain the work |
| [Interface](docs/ui.md) | Someone changing the console | Where the layout and controls get in the way |
| [Todo](docs/todo.md) | Someone scheduling work | Items that are still open |

## One job

```mermaid
flowchart LR
  Browser["Console :9741"] --> API["Nest API :9740"]
  Agent["MCP client"] --> Mcp["apps/mcp"]
  Mcp --> Store["s3dfs bucket"]
  API --> Store
  Worker["apps/worker"] --> Store
  Worker --> Proc["fork/exec"]
```

1. Submit writes the job record and a queue marker. The idempotency key is create-once.
2. A worker claims the marker, writes a lease with `If-Match`, and fork/execs the command.
3. Stdout and stderr become the log. The result object is the command's result. Shared data and the job directory are written back. Symlinks are not followed.

## Repository

pnpm 9, Node.js 26, Bun 1.4. The Nest API and the worker are TypeScript started with bun. The console is Next.js 16.

```text
apps/api       Nest.js API, default :9740
apps/web       Next.js console, default :9741
apps/worker    claims jobs and fork/execs them
apps/mcp       MCP server. stdio by default, Streamable HTTP on :9742
packages/core  bucket layout, leases, S3 client, program cache, NeoAgent sample
```

## Start

One machine. No database.

```bash
git clone <this-repo>
cd stardust
pnpm install
pnpm dev
```

Open [http://127.0.0.1:9741](http://127.0.0.1:9741). The API is [http://127.0.0.1:9740/health](http://127.0.0.1:9740/health).

```bash
pnpm api
pnpm worker
pnpm mcp
pnpm submit -- --shell 'echo 星际尘埃' --idempotency-key demo-1
```

`STARDUST_REQUIRE_S3DFS=1` fails instead of starting the temporary API. Production should point `S3DFS_API_URL` at a running s3dfs and set the same access key and secret, or leave both empty. Details are in [Deploy](docs/deploy.md).
