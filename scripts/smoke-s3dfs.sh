#!/usr/bin/env bash
set -euo pipefail
url="${S3DFS_API_URL:-http://127.0.0.1:9000}"
echo "检查 ${url}/_s3dfs/health"
curl -fsS "${url}/_s3dfs/health"
echo
echo "s3dfs 能连上。接下来: pnpm dev"
