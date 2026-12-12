#!/bin/sh
set -eu

cd "$(dirname "$0")/../.."

create_topic() {
    if output=$(docker compose exec -T redpanda rpk topic create "$1" -p "$2" 2>&1); then
        printf '%s\n' "$output"
    else
        printf '%s\n' "$output" >&2
        case "$output" in
            *TOPIC_ALREADY_EXISTS*) return 0 ;;
            *) return 1 ;;
        esac
    fi
}

create_topic moderation.requests 3
create_topic moderation.requests.dlq 1
