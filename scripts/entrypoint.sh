#!/bin/sh
# 冷盘卷首次为空时从镜像预置内容初始化，随后以只读方式使用。
set -eu

if [ -z "$(ls -A /cold 2>/dev/null || true)" ]; then
    echo "[entrypoint] 冷盘卷为空，从镜像预置归档…"
    cp -a /image-cold/. /cold/
fi
echo "[entrypoint] 冷盘内容："
ls -l /cold

exec "$@"
