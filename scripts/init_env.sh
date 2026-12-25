#!/usr/bin/env bash
# Creates .env from .env.example with random passwords. Never overwrites an existing .env.
set -euo pipefail
cd "$(dirname "$0")/.."

if [ -e .env ]; then
    echo ".env already exists, leaving it unchanged"
    exit 0
fi
umask 077
while IFS= read -r line; do
    case "$line" in
        *_PASSWORD=) echo "${line}$(python3 -c 'import secrets; print(secrets.token_hex(16))')" ;;
        *) echo "$line" ;;
    esac
done < .env.example > .env
echo "Created .env with random passwords"
