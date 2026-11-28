#!/bin/sh
set -eu

# Validate without echoing credentials or accepting extra Redis directives.
auth=/run/secrets/redis_auth
if ! awk 'NR == 1 && NF == 2 && $1 == "requirepass" &&
    $2 ~ /^[a-f0-9]+$/ && length($2) == 64 { valid = 1 }
    END { exit !(valid && NR == 1) }' "$auth"; then
    echo "Invalid private Redis authentication configuration." >&2
    exit 1
fi
umask 077
cp "$auth" /dev/shm/llm-eval-redis-auth.conf
chown redis:redis /dev/shm/llm-eval-redis-auth.conf
# Delegate privilege dropping and /data ownership to the official entrypoint.
exec /usr/local/bin/docker-entrypoint.sh redis-server /usr/local/etc/redis/redis.conf "$@"
