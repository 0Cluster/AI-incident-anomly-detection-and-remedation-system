#!/usr/bin/env bash
# Install, upgrade, or remove the privileged ops-helper on a systemd host.
#
# Usage:
#   install-helper.sh install   --binary <ops-helper> [--root <dir>]
#   install-helper.sh upgrade   --binary <ops-helper> [--root <dir>]
#   install-helper.sh uninstall [--root <dir>] [--purge-audit]
#
# The real actions require root. `--root` is for staging and tests: files are
# written beneath it and systemctl is never called unless root is `/`.
# The helper environment file is created once and never overwritten, so an
# upgrade keeps the trusted key and unit allowlist.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ACTION="${1:-}"
[ $# -gt 0 ] && shift
ROOT="/"
BINARY=""
PURGE_AUDIT=0

while [ $# -gt 0 ]; do
  case "$1" in
    --binary) BINARY="${2:?--binary needs a value}"; shift 2 ;;
    --root) ROOT="${2:?--root needs a value}"; shift 2 ;;
    --purge-audit) PURGE_AUDIT=1; shift ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done

case "$ACTION" in
  install|upgrade|uninstall) ;;
  *) echo "usage: $0 <install|upgrade|uninstall> [--binary PATH] [--root DIR]" >&2; exit 2 ;;
esac

case "$ROOT" in
  /*) ;;
  *) echo "--root must be absolute" >&2; exit 2 ;;
esac
ROOT="${ROOT%/}"

BIN="$ROOT/usr/local/bin/ops-helper"
UNIT_DIR="$ROOT/etc/systemd/system"
ENV_DIR="$ROOT/etc/ops-helper"
TMPFILES_DIR="$ROOT/etc/tmpfiles.d"
LOG_DIR="$ROOT/var/log/ops-helper"

manage_systemd() {
  [ "$ROOT" = "/" ] || return 0
  "$@"
}

require_root() {
  if [ "$ROOT" = "/" ] && [ "$(id -u)" -ne 0 ]; then
    echo "this action needs root (or use --root for a staging directory)" >&2
    exit 1
  fi
}

install_files() {
  require_root
  if [ -z "$BINARY" ] || [ ! -f "$BINARY" ]; then
    echo "--binary must point to a built ops-helper" >&2
    exit 2
  fi
  install -d -m 0755 "$(dirname "$BIN")" "$UNIT_DIR" "$ENV_DIR" "$TMPFILES_DIR"
  install -d -m 0750 "$LOG_DIR"
  install -m 0755 "$BINARY" "$BIN"
  install -m 0644 "$SCRIPT_DIR/systemd/ops-helper.socket" "$UNIT_DIR/ops-helper.socket"
  install -m 0644 "$SCRIPT_DIR/systemd/ops-helper.service" "$UNIT_DIR/ops-helper.service"
  install -m 0644 "$SCRIPT_DIR/tmpfiles/ops-helper.conf" "$TMPFILES_DIR/ops-helper.conf"
  if [ ! -f "$ENV_DIR/helper.env" ]; then
    cat > "$ENV_DIR/helper.env" <<'EOF'
# Privileged helper configuration. Keep this file 0640 root:ops-helper.
# An absent or empty allowlist denies every restart.
OPS_HELPER_ALLOWED_UID=1000
OPS_HELPER_TRUSTED_KEY_ID=
OPS_HELPER_TRUSTED_KEY_HEX=
OPS_HELPER_ALLOWED_UNITS=
OPS_HELPER_SYSTEMCTL=/usr/bin/systemctl
EOF
    chmod 0640 "$ENV_DIR/helper.env"
    echo "created $ENV_DIR/helper.env; fill in the trusted key before starting"
  else
    echo "kept existing $ENV_DIR/helper.env"
  fi
  if [ "$ROOT" = "/" ]; then
    getent group ops-helper >/dev/null || groupadd --system ops-helper
    chgrp ops-helper "$ENV_DIR/helper.env" "$LOG_DIR"
  fi
  manage_systemd systemd-tmpfiles --create ops-helper.conf
  manage_systemd systemctl daemon-reload
  manage_systemd systemctl enable ops-helper.socket
  if [ "$ACTION" = "install" ]; then
    manage_systemd systemctl restart ops-helper.socket
  else
    manage_systemd systemctl try-restart ops-helper.socket
  fi
  echo "$ACTION complete"
}

uninstall_files() {
  require_root
  manage_systemd systemctl disable --now ops-helper.socket || true
  manage_systemd systemctl stop ops-helper.service || true
  rm -f "$UNIT_DIR/ops-helper.socket" "$UNIT_DIR/ops-helper.service" \
    "$TMPFILES_DIR/ops-helper.conf" "$BIN"
  manage_systemd systemctl daemon-reload || true
  if [ "$PURGE_AUDIT" = "1" ]; then
    rm -rf "$LOG_DIR" "$ENV_DIR"
    echo "removed the audit log and configuration"
  else
    echo "kept $LOG_DIR and $ENV_DIR (use --purge-audit to remove them)"
  fi
  echo "uninstall complete"
}

case "$ACTION" in
  install|upgrade) install_files ;;
  uninstall) uninstall_files ;;
esac
