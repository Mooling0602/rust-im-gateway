#!/usr/bin/env bash
# 为当前仓库生成并安装 systemd user service。
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd -- "$SCRIPT_DIR/.." && pwd)"
TEMPLATE="$SCRIPT_DIR/im-gateway.service.in"
BIN="$REPO_DIR/target/release/im-gateway"
CONFIG="$REPO_DIR/im-gateway.toml"
LOG="$REPO_DIR/data/gateway.log"
UNIT_DIR="${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user"
UNIT="$UNIT_DIR/im-gateway.service"

fail() {
    echo "error: $*" >&2
    exit 1
}

[[ -f "$TEMPLATE" ]] || fail "missing unit template: $TEMPLATE"
[[ -x "$BIN" ]] || fail "missing release binary: $BIN (run: cargo build --release)"
[[ -f "$CONFIG" ]] || fail "missing config: $CONFIG (copy im-gateway.example.toml to im-gateway.toml and edit it)"

if [[ "$REPO_DIR" =~ [[:space:]] || "$REPO_DIR" == *"%"* ]]; then
    fail "repository path must not contain whitespace or '%': $REPO_DIR"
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
mkdir -p "$REPO_DIR/data"
chmod 0700 "$REPO_DIR/data"
touch "$LOG"
chmod 0600 "$LOG"
REPO_SED="$(escape_sed "$REPO_DIR")"
BIN_SED="$(escape_sed "$BIN")"
CONFIG_SED="$(escape_sed "$CONFIG")"
LOG_SED="$(escape_sed "$LOG")"

TMP_UNIT="$(mktemp "$UNIT_DIR/.im-gateway.service.XXXXXX")"
trap 'rm -f "$TMP_UNIT"' EXIT
sed \
    -e "s|@REPO_DIR@|$REPO_SED|g" \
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
