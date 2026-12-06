#!/bin/sh
set -eu

is_remove=0
case "${1:-}" in
    remove|0)
        is_remove=1
        ;;
esac

if [ "$is_remove" -eq 1 ] && command -v systemctl >/dev/null 2>&1; then
    if [ -d /run/systemd/system ]; then
        systemctl stop proxy-selector.service >/dev/null 2>&1 || true
    fi
    systemctl disable proxy-selector.service >/dev/null 2>&1 || true
fi
