#!/usr/bin/env bash
set -euo pipefail

# 一键静态交叉编译 Linux x86_64 二进制并热更新部署到云服务器（默认 ssh 别名 server1）
# 用法：
#   ./scripts/deploy.sh               # 部署到 server1
#   ./scripts/deploy.sh my-host       # 指定其他 SSH 主机别名

HOST="${1:-server1}"
REMOTE_DIR="/opt/ledger-engine"
ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BUILD_DIR="$(mktemp -d)"
trap 'rm -rf "$BUILD_DIR"' EXIT

echo "[1/4] 本地交叉编译 Linux amd64 静态二进制..."
(
  cd "$ROOT_DIR"
  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o "$BUILD_DIR/ledger-server" ./cmd/server
  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o "$BUILD_DIR/ledger-webui" ./cmd/webui
)
ls -lh "$BUILD_DIR/ledger-server" "$BUILD_DIR/ledger-webui"

echo "[2/4] 准备远端目录 ($HOST:$REMOTE_DIR)..."
ssh "$HOST" "sudo mkdir -p $REMOTE_DIR && sudo chown -R \$(whoami) $REMOTE_DIR"

echo "[3/4] 上传新版本二进制（先传 .new 再原子替换，避免 Text file busy）..."
scp "$BUILD_DIR/ledger-server" "$HOST:$REMOTE_DIR/ledger-server.new"
scp "$BUILD_DIR/ledger-webui" "$HOST:$REMOTE_DIR/ledger-webui.new"

echo "[4/4] 原子替换并重启 systemd 服务..."
ssh "$HOST" bash -s <<'REMOTE_EOF'
set -euo pipefail
REMOTE_DIR="/opt/ledger-engine"
chmod +x "$REMOTE_DIR/ledger-server.new" "$REMOTE_DIR/ledger-webui.new"
mv -f "$REMOTE_DIR/ledger-server.new" "$REMOTE_DIR/ledger-server"
mv -f "$REMOTE_DIR/ledger-webui.new" "$REMOTE_DIR/ledger-webui"

if [ ! -f "$REMOTE_DIR/env" ]; then
  cat > "$REMOTE_DIR/env" <<'ENV_EOF'
STUDENT_ID=请修改为本人学号
STUDENT_NAME=请修改为本人姓名
ENV_EOF
  echo "[提示] 已创建 $REMOTE_DIR/env，请填入真实学号与姓名后重启服务。"
fi

sudo tee /etc/systemd/system/ledger-server.service >/dev/null <<'UNIT_EOF'
[Unit]
Description=LedgerEngine TCP Server
After=network.target

[Service]
Type=simple
WorkingDirectory=/opt/ledger-engine
EnvironmentFile=/opt/ledger-engine/env
ExecStart=/opt/ledger-engine/ledger-server -addr :9090 -workers 4 -batch-delay 500us
Restart=always
RestartSec=2

[Install]
WantedBy=multi-user.target
UNIT_EOF

sudo tee /etc/systemd/system/ledger-webui.service >/dev/null <<'UNIT_EOF'
[Unit]
Description=LedgerEngine WebUI Console
After=network.target ledger-server.service

[Service]
Type=simple
WorkingDirectory=/opt/ledger-engine
EnvironmentFile=/opt/ledger-engine/env
ExecStart=/opt/ledger-engine/ledger-webui -http :8080 -tcp 127.0.0.1:9090
Restart=always
RestartSec=2

[Install]
WantedBy=multi-user.target
UNIT_EOF

sudo systemctl daemon-reload
sudo systemctl enable ledger-server ledger-webui >/dev/null 2>&1 || true
sudo systemctl restart ledger-server ledger-webui
sleep 1
sudo systemctl --no-pager --lines=5 status ledger-server ledger-webui | grep -E "●|Active:"
REMOTE_EOF

echo "[完成] 部署成功！打开浏览器访问 http://<你的云服务器公网IP>:8080 即可。"
