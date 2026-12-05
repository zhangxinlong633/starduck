# 部署

| | |
| --- | --- |
| 读者 | 要在一台机器上跑起来的人 |
| 本文回答 | 怎么连 s3dfs，Docker 和 systemd 怎么起 |

一台机器，一个进程组。不需要数据库。s3dfs 可以在同一台机器的 `:9000`，也可以先不装。没装时 `pnpm dev` 使用临时 API，数据在那个进程里，重启就没了。要留下任务，就指向真正的 s3dfs。

## 本机

```bash
pnpm install
pnpm dev
```

控制台 `http://127.0.0.1:9741`。Nest `http://127.0.0.1:9740`。

生产：

```bash
export S3DFS_API_URL=http://127.0.0.1:9000
export S3DFS_ACCESS_KEY=
export S3DFS_SECRET_KEY=
export STARDUST_REQUIRE_S3DFS=1
pnpm api
pnpm worker
pnpm --filter @stardust/web start
```

两个密钥和 s3dfs 保持一致，或者都留空。只设一个会导致签名对不上。

`STARDUST_TOKEN` 在开发时可以空着。`STARDUST_REQUIRE_S3DFS=1` 时必须设置，API、控制台转发、MCP HTTP 和队列口 `:9750` 用同一把。`/health` 仍然不带令牌。

连 s3dfs 时看 `/_s3dfs/health`。对方有响应就算连上，包括 503 但 `indexOk` 不是 false。只有连不上，或者索引明确不可用，才拒绝启动。

## Docker

容器只跑星际尘埃。s3dfs 留在宿主机 `:9000`。

```bash
docker compose up --build
```

`S3DFS_API_URL` 默认是 `http://host.docker.internal:9000`。宿主机没有 s3dfs 时，容器里的 `pnpm dev` 会起临时 API。端口只公布控制台 `9741`。

## systemd

两个服务就够。工作目录是仓库根，用户自己准备 Node 26、pnpm 9 和 Bun 1.4。

`stardust-api.service` 的 `ExecStart` 是 `bun apps/api/src/main.ts`。`stardust-worker.service` 是 `bun apps/worker/src/main.ts`。两边使用同一份环境文件：`S3DFS_API_URL`、密钥、`STARDUST_BUCKET`、`STARDUST_PUBLIC_URL=http://127.0.0.1:9741`。控制台是 `pnpm --filter @stardust/web start`，先 `pnpm --filter @stardust/web build`。

## 和 s3dfs 的关系

调度器是 s3dfs 的一个客户端。它创建桶 `stardust`，用条件写做租约。它不管理 s3dfs 的磁盘、副本或索引。s3dfs 没起来且允许回退时，临时 API 只实现调度器用到的那一部分 S3 读写。
