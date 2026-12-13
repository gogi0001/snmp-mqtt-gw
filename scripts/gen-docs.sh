#!/bin/sh
# Пересобирает docs/API.md из doc-комментариев в коде (go doc -all).
# Запуск: bash scripts/gen-docs.sh   (нужен Go 1.21+)
set -eu

cd "$(dirname "$0")/.."
mkdir -p docs

out=docs/API.md

{
    printf '# API snmp-mqtt-gw\n\n'
    printf 'Сгенерировано `bash scripts/gen-docs.sh` из doc-комментариев в коде. Вручную не редактировать.\n'
    for pkg in ./internal/config ./internal/logging ./internal/message ./internal/mqtt ./internal/server ./internal/snmp ./server ./testing/erdv1; do
        printf '\n## `%s`\n\n```\n' "$pkg"
        go doc -all "$pkg"
        printf '```\n'
    done
} > "$out"

printf 'written %s\n' "$out"
