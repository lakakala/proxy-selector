#!/bin/sh
set -eu

is_upgrade=0
case "${1:-}" in
    configure)
        if [ -n "${2:-}" ]; then
            is_upgrade=1
        fi
        ;;
    [0-9]*)
        if [ "$1" -ge 2 ]; then
            is_upgrade=1
        fi
        ;;
esac

if command -v systemctl >/dev/null 2>&1 && [ -d /run/systemd/system ]; then
    systemctl daemon-reload >/dev/null 2>&1 || true
    if [ "$is_upgrade" -eq 1 ]; then
        systemctl try-restart proxy-selector.service >/dev/null 2>&1 || true
    fi
fi
