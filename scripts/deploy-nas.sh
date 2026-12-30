#!/usr/bin/env bash
# 同步代码到飞牛 NAS 并重建/重启 StrmCache-dev 容器
# 用法：./scripts/deploy-nas.sh
# 可通过环境变量覆盖：NAS_HOST / NAS_USER / NAS_DIR / SSH_KEY / CONTAINER_NAME
set -euo pipefail

NAS_HOST="${NAS_HOST:-192.168.1.1}"
NAS_USER="${NAS_USER:-your-nas-user}"
NAS_DIR="${NAS_DIR:-/path/to/strmcache}"
SSH_KEY="${SSH_KEY:-$HOME/.ssh/id_ed25519}"
CONTAINER_NAME="${CONTAINER_NAME:-StrmCache-dev}"

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
REMOTE="$NAS_USER@$NAS_HOST"
SSH_OPTS=(-i "$SSH_KEY" -o BatchMode=yes -o StrictHostKeyChecking=accept-new -o ConnectTimeout=8)

echo "==> 同步代码到 $REMOTE:$NAS_DIR"
rsync -az --delete \
  --exclude '.git' --exclude '.workbuddy' --exclude '.DS_Store' \
  --exclude '__pycache__' --exclude '*.pyc' \
  --exclude 'config' --exclude 'data' --exclude 'cache' --exclude '.env' \
  -e "ssh ${SSH_OPTS[*]}" "$ROOT/" "$REMOTE:$NAS_DIR/"

echo "==> 重建并重启容器 $CONTAINER_NAME"
ssh "${SSH_OPTS[@]}" "$REMOTE" "cd '$NAS_DIR' && docker compose -f docker-compose.yml -f docker-compose.fnos.yml -f docker-compose.dev.yml up -d --build"

echo "==> 等待服务就绪"
for _ in $(seq 1 60); do
  if curl -fsS --max-time 2 "http://$NAS_HOST:5210/api/overview" >/dev/null 2>&1; then
    echo "==> 部署完成：http://$NAS_HOST:5210"
    ssh "${SSH_OPTS[@]}" "$REMOTE" "docker ps --filter name='^/${CONTAINER_NAME}\$' --format 'table {{.Names}}\t{{.Status}}\t{{.Ports}}'"
    exit 0
  fi
  sleep 1
done

echo "!! 服务未在预期时间内就绪，请查看日志：" >&2
echo "   ssh -i $SSH_KEY $REMOTE 'docker logs --tail 80 $CONTAINER_NAME'" >&2
exit 1
