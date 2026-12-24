#!/bin/sh
set -eu

valid_token() {
    case "$1" in
        ''|*[!A-Za-z0-9_-]*) return 1 ;;
        *) return 0 ;;
    esac
}

taskcluster_queue() {
    if [ "$#" -ne 3 ]; then
        echo "usage: taskcluster_queue TYPE GROUP ENV" >&2
        return 2
    fi
    valid_token "$1" && valid_token "$2" && valid_token "$3" || {
        echo "queue components must contain only letters, digits, '_' or '-'" >&2
        return 2
    }
    if [ "$3" = "production" ] || [ "$3" = "prod" ]; then
        printf '%s-%s\n' "$1" "$2"
    else
        printf '%s-%s-%s\n' "$1" "$3" "$2"
    fi
}

taskcluster_hostname_queue() {
    if [ "$#" -ne 1 ]; then
        echo "usage: taskcluster_hostname_queue HOSTNAME" >&2
        return 2
    fi
    valid_token "$1" || {
        echo "hostname must be one NATS subject token" >&2
        return 2
    }
    printf '%s\n' "$1"
}
