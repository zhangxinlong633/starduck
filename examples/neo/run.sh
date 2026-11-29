#!/bin/sh
# 在任意节点上跑 NeoAgent。源码在程序包里，本机没有 neo 二进制时先 make。
# 会话和 MEMORY 落到 STARDUST_DATA（data/neo），不写进源码树。
set -eu
release=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
data=${STARDUST_DATA:-$release/.runtime}
job=${STARDUST_JOB_DATA:-$release/.job}
work=${STARDUST_WORK:-$(mktemp -d)}
mkdir -p "$data/.neo/sessions" "$job" "$work"
for item in "$release"/*; do
  [ -e "$item" ] || continue
  base=$(basename "$item")
  ln -sfn "$item" "$work/$base"
done
ln -sfn "$data/.neo" "$work/.neo"
if [ ! -x "$release/neo" ]; then
  if mkdir "$release/.building" 2>/dev/null; then
    if ! make -C "$release" neo >&2; then
      rmdir "$release/.building" 2>/dev/null || true
      exit 1
    fi
    rmdir "$release/.building" 2>/dev/null || true
  else
    i=0
    while [ ! -x "$release/neo" ]; do
      i=$((i + 1))
      if [ "$i" -gt 300 ]; then
        echo "neo: 等待编译超时" >&2
        exit 1
      fi
      sleep 1
    done
  fi
fi
ln -sfn "$release/neo" "$work/neo"
if [ -n "${NEO_CONFIG:-}" ] && [ -f "$NEO_CONFIG" ]; then
  cfg="$NEO_CONFIG"
else
  cfg="$work/stardust.runtime.json5"
  awk -v data="$data" '{ gsub(/__DATA__/, data); print }' "$release/config/stardust.json5" > "$cfg"
fi
export NEO_CONFIG="$cfg"
printf '%s %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$*" >> "$data/runs.log"
cd "$work"
exec "$work/neo" "$@"
