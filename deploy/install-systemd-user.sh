#!/usr/bin/env bash
# 为当前仓库生成并安装 systemd user service。
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd -- "$SCRIPT_DIR/.." && pwd)"
TEMPLATE="$SCRIPT_DIR/im-gateway.service.in"
BIN="$REPO_DIR/target/release/im-gateway"
CONFIG_HOME="${XDG_CONFIG_HOME:-$HOME/.config}"
if [[ "$CONFIG_HOME" != /* ]]; then
    CONFIG_HOME="$HOME/.config"
fi
APP_DIR="$CONFIG_HOME/rust-im-gateway"
CONFIG="$APP_DIR/im-gateway.toml"
UNIT_DIR="$CONFIG_HOME/systemd/user"
UNIT="$UNIT_DIR/im-gateway.service"
# 等待 /readyz 就绪的总时长（秒）。
READY_TIMEOUT=30

fail() {
    echo "error: $*" >&2
    exit 1
}

[[ -f "$TEMPLATE" ]] || fail "missing unit template: $TEMPLATE"
[[ -x "$BIN" ]] || fail "missing release binary: $BIN (run: cargo build --release)"
[[ -f "$CONFIG" ]] || fail "missing config: $CONFIG (copy im-gateway.example.toml there and edit it)"

if [[ "$REPO_DIR" =~ [[:space:]] || "$REPO_DIR" == *"%"* ]]; then
    fail "repository path must not contain whitespace or '%': $REPO_DIR"
fi
if [[ "$APP_DIR" =~ [[:space:]] || "$APP_DIR" == *"%"* ]]; then
    fail "global directory path must not contain whitespace or '%': $APP_DIR"
fi

if ! command -v systemctl >/dev/null 2>&1; then
    fail "systemctl not found; this installer requires systemd"
fi
if ! systemctl --user show-environment >/dev/null 2>&1; then
    fail "no systemd user manager available for $USER"
fi

# 重启前预检：解析失败、adapter 名字打错都在这里拦截，不让服务反复崩溃重启。
echo "checking configuration..."
"$BIN" --config "$CONFIG" check >/dev/null || fail "config check failed; fix $CONFIG before installing"

HTTP_ADDR="$("$BIN" --config "$CONFIG" check | awk -F'"' '/^http_addr/{print $2; exit}')"
HTTP_ADDR="${HTTP_ADDR:-127.0.0.1:7080}"

escape_sed() {
    printf '%s' "$1" | sed 's/[&|\\]/\\&/g'
}

mkdir -p "$UNIT_DIR"
mkdir -p "$APP_DIR"
chmod 0700 "$APP_DIR"
CONFIG_HOME_SED="$(escape_sed "$CONFIG_HOME")"
APP_DIR_SED="$(escape_sed "$APP_DIR")"
BIN_SED="$(escape_sed "$BIN")"
CONFIG_SED="$(escape_sed "$CONFIG")"

TMP_UNIT="$(mktemp "$UNIT_DIR/.im-gateway.service.XXXXXX")"
trap 'rm -f "$TMP_UNIT"' EXIT
sed \
    -e "s|@APP_DIR@|$APP_DIR_SED|g" \
    -e "s|@CONFIG_HOME@|$CONFIG_HOME_SED|g" \
    -e "s|@BIN@|$BIN_SED|g" \
    -e "s|@CONFIG@|$CONFIG_SED|g" \
    "$TEMPLATE" > "$TMP_UNIT"
chmod 0644 "$TMP_UNIT"
mv -- "$TMP_UNIT" "$UNIT"
trap - EXIT

systemctl --user daemon-reload
systemctl --user enable im-gateway
systemctl --user restart im-gateway

if command -v curl >/dev/null 2>&1; then
    echo "waiting up to ${READY_TIMEOUT}s for http://$HTTP_ADDR/readyz ..."
    ready=0
    for _ in $(seq 1 $((READY_TIMEOUT * 2))); do
        if curl -fsS --max-time 2 "http://$HTTP_ADDR/readyz" >/dev/null 2>&1; then
            ready=1
            break
        fi
        sleep 0.5
    done
    if [[ "$ready" != 1 ]]; then
        fail "gateway did not become ready within ${READY_TIMEOUT}s; check: journalctl --user -u im-gateway -n 50"
    fi
else
    echo "warning: curl not found; install it or verify readiness manually: curl http://$HTTP_ADDR/readyz" >&2
fi

if command -v loginctl >/dev/null 2>&1; then
    if ! loginctl enable-linger "$USER"; then
        echo "warning: could not enable linger; run manually: loginctl enable-linger $USER" >&2
    fi
else
    echo "warning: loginctl not found; enable linger manually if you need boot persistence" >&2
fi

echo "installed $UNIT"
systemctl --user --no-pager status im-gateway || true
