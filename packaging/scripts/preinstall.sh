#!/bin/sh
set -eu

SERVICE_USER="proxy-selector"
SERVICE_GROUP="proxy-selector"
SERVICE_HOME="/var/lib/proxy-selector"

NOLOGIN="/bin/false"
if [ -x /usr/sbin/nologin ]; then
    NOLOGIN="/usr/sbin/nologin"
elif [ -x /sbin/nologin ]; then
    NOLOGIN="/sbin/nologin"
fi

if ! getent group "$SERVICE_GROUP" >/dev/null 2>&1; then
    if command -v groupadd >/dev/null 2>&1; then
        groupadd --system "$SERVICE_GROUP"
    elif command -v addgroup >/dev/null 2>&1; then
        addgroup --system "$SERVICE_GROUP"
    else
        echo "proxy-selector: neither groupadd nor addgroup is available" >&2
        exit 1
    fi
fi

if ! getent passwd "$SERVICE_USER" >/dev/null 2>&1; then
    if command -v useradd >/dev/null 2>&1; then
        useradd --system \
            --gid "$SERVICE_GROUP" \
            --home-dir "$SERVICE_HOME" \
            --no-create-home \
            --shell "$NOLOGIN" \
            --comment "proxy-selector service" \
            "$SERVICE_USER"
    elif command -v adduser >/dev/null 2>&1; then
        adduser --system \
            --ingroup "$SERVICE_GROUP" \
            --home "$SERVICE_HOME" \
            --no-create-home \
            --shell "$NOLOGIN" \
            "$SERVICE_USER"
    else
        echo "proxy-selector: neither useradd nor adduser is available" >&2
        exit 1
    fi
fi
