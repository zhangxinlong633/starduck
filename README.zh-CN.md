# 星际尘埃

**中文** | [English](README.md)

<img src="docs/assets/stardust-logo.jpg" alt="荒原星球上的小观测站，几台服务器、一台终端和天线发着青色的光" width="480">

星际尘埃是一个调度器。持久状态只放在 [s3dfs](https://github.com/zhangxinlong633/s3dfs) 里。一台机器就够，不另起数据库，也不需要付费服务。worker 领走任务后 fork 一个进程。这个进程不是沙箱。

控制台是 Next.js，接口是 Nest.js，都用 Bun 启动。`:9000` 上没有 s3dfs、密钥又是空的时候，`pnpm dev` 会在本机起一个同协议的临时 API，控制台照样能开。

Agent 通过 [MCP](docs/mcp.md) 使用同一条队列。约定在 [给 Agent](docs/agent.md)。

## 功能

| 功能 | 现在做到哪 |
| --- | --- |
| 一份持久存储 | 任务、程序、数据和 KV 都在同一个 s3dfs 桶。协调用 `If-Match` 和 `If-None-Match` |
| 领取、租约、重试 | 队列在 worker 内存里，Chord 决定由哪一台保管。领取用任务记录上的 `If-Match`。失败后退避重试。同一把幂等键返回原来的任务 |
| 进程 fork | `shell` 走 `/bin/sh -c`。`command` 直接 exec。`program` 先下载进缓存再 fork。隔离方式是 `process` |
| 程序 | `bin/<name>` 放指针和按版本发布的包。示例程序是 NeoAgent |
| 数据和 KV | `data/<name>/` 和 `data/jobs/<id>/` 跟着任务出去，再写回来。KV 对所有节点是同一份 |
| 控制台 | 总览、程序、任务、提交、节点、数据、KV。提交页从已登记配置带出 LLM 地址和模型。密钥是密码框。占位符不是密钥 |
| 可选调用方令牌 | `STARDUST_TOKEN` 为空就是不签名的开发模式。设了以后 `/v1` 要带 `Authorization: Bearer` 或 `x-stardust-token`。`/health` 仍然开放 |
| MCP | 列出、提交、查询、取消、重提任务，读日志和结果，列出程序、配置和节点，读写数据和 KV |

调用方配额、速率、依赖、定时、标签和日志追加已经有了。还没做：多租户鉴权、cgroup 沙箱，以及两个任务同时写同一份 `data/<name>/` 时的合并。见 [待办](docs/todo.md)。

## 文档

| 文档 | 读者 | 问题 |
| --- | --- | --- |
| [架构](docs/architecture.md) | 要看清进程边界的人 | 控制台、API、worker、MCP 各自拥有什么 |
| [能力](docs/capabilities.md) | 要接入或配置的人 | 路径和环境变量 |
| [给 Agent](docs/agent.md) | 要提交或查看任务的 Agent | 先调哪个工具，换一台机器以后任务还在不在 |
| [MCP](docs/mcp.md) | 要把客户端接上来的人 | 怎么启动，怎么配到 Cursor |
| [部署](docs/deploy.md) | 要在一台机器上跑起来的人 | systemd、Docker，以及怎么连 s3dfs |
| [测试](docs/testing.md) | 要判断这轮能不能上的人 | 现有测试盖住了什么，还缺哪些 |
| [业务](docs/business.md) | 要拿它跑真实任务的人 | 现在能承诺什么，哪些还做不到 |
| [安全](docs/security.md) | 要决定它能不能碰到生产网络的人 | 边界在哪，哪几处还敞着 |
| [产品](docs/product.md) | 要看页面能不能拿去给人用的人 | 现在这套页面在任务上哪里说不清 |
| [界面](docs/ui.md) | 要改控制台的人 | 现在这套页面在布局和操作上哪里别扭 |
| [待办](docs/todo.md) | 要排工作的人 | 还开着的项 |

## 一次任务

```mermaid
flowchart LR
  Browser["控制台 :9741"] --> API["Nest API :9740"]
  Agent["MCP 客户端"] --> Mcp["apps/mcp"]
  Mcp --> Store["s3dfs 桶"]
  API --> Store
  Worker["apps/worker"] --> Store
  Worker --> Proc["fork/exec"]
```

1. 提交写下任务记录和队列标记。幂等键只创建一次。
2. worker 领走标记，用 `If-Match` 写上租约，然后 fork/exec。
3. 标准输出和标准错误成为日志。结果对象是命令的结果。共享数据目录和任务目录写回。不跟随符号链接。

## 仓库

pnpm 9、Node.js 26、Bun 1.4。Nest API 和 worker 是 TypeScript，用 bun 启动。控制台是 Next.js 16。

```text
apps/api       Nest.js 接口，默认 :9740
apps/web       Next.js 控制台，默认 :9741
apps/worker    领取任务并 fork/exec
apps/mcp       MCP。默认 stdio，HTTP 在 :9742
packages/core  桶布局、租约、S3 客户端、程序缓存、NeoAgent 示例
```

## 开始

一台机器，没有数据库。

```bash
git clone <这个仓库>
cd stardust
pnpm install
pnpm dev
```

打开 [http://127.0.0.1:9741](http://127.0.0.1:9741)。接口是 [http://127.0.0.1:9740/health](http://127.0.0.1:9740/health)。

```bash
pnpm api
pnpm worker
pnpm mcp
pnpm submit -- --shell 'echo 星际尘埃' --idempotency-key demo-1
```

`STARDUST_REQUIRE_S3DFS=1` 时，连不上 s3dfs 就直接失败，不再起临时 API。生产把 `S3DFS_API_URL` 指到正在跑的 s3dfs，并使用同一对密钥，或两边都留空。细节在 [部署](docs/deploy.md)。
