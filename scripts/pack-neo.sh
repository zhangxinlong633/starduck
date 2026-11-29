#!/bin/sh
# 把 NeoAgent 源码、Makefile、dags、capabilities 和星际尘埃的启动脚本打成一个包。
# 不把编译产物放进包里，worker 在自己的机器上 make。
set -eu
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
src=${NEO_SRC:-/tmp/NeoAgent}
if [ ! -f "$src/Makefile" ]; then
  mkdir -p "$(dirname "$src")"
  git clone --depth 1 https://github.com/zhangxinlong633/NeoAgent.git "$src"
fi
stage=$(mktemp -d)
cp -R "$src/Makefile" "$src/src" "$src/dags" "$src/capabilities" "$stage/"
mkdir -p "$stage/config"
cp "$root/examples/neo/stardust.json5" "$stage/config/stardust.json5"
cp "$root/examples/neo/run.sh" "$stage/run.sh"
chmod +x "$stage/run.sh"
rm -rf "$stage/build"
mkdir -p "$root/examples/neo"
tar -czf "$root/examples/neo/bundle.tgz" -C "$stage" .
rm -rf "$stage"
echo "已写入 $root/examples/neo/bundle.tgz"
