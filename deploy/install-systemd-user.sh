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
LOG="$APP_DIR/gateway.log"
UNIT_DIR="$CONFIG_HOME/systemd/user"
UNIT="$UNIT_DIR/im-gateway.service"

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

escape_sed() {
    printf '%s' "$1" | sed 's/[&|\\]/\\&/g'
}

mkdir -p "$UNIT_DIR"
mkdir -p "$APP_DIR"
chmod 0700 "$APP_DIR"
touch "$LOG"
chmod 0600 "$LOG"
APP_DIR_SED="$(escape_sed "$APP_DIR")"
BIN_SED="$(escape_sed "$BIN")"
CONFIG_SED="$(escape_sed "$CONFIG")"
LOG_SED="$(escape_sed "$LOG")"

TMP_UNIT="$(mktemp "$UNIT_DIR/.im-gateway.service.XXXXXX")"
trap 'rm -f "$TMP_UNIT"' EXIT
sed \
    -e "s|@APP_DIR@|$APP_DIR_SED|g" \
    -e "s|@BIN@|$BIN_SED|g" \
    -e "s|@CONFIG@|$CONFIG_SED|g" \
    -e "s|@LOG@|$LOG_SED|g" \
    "$TEMPLATE" > "$TMP_UNIT"
chmod 0644 "$TMP_UNIT"
mv -- "$TMP_UNIT" "$UNIT"
trap - EXIT

systemctl --user daemon-reload
systemctl --user enable im-gateway
systemctl --user restart im-gateway

if command -v loginctl >/dev/null 2>&1; then
    if ! loginctl enable-linger "$USER"; then
        echo "warning: could not enable linger; run manually: loginctl enable-linger $USER" >&2
    fi
else
    echo "warning: loginctl not found; enable linger manually if you need boot persistence" >&2
fi

echo "installed $UNIT"
systemctl --user --no-pager status im-gateway || true
