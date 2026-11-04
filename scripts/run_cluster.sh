#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

case "${1:-start}" in
start)
    build
    for id in 1 2 3; do
        start_node "$id"
    done
    wait_for_leader
    "$CLI" status
    ;;
stop)
    for id in 1 2 3; do
        stop_node "$id"
    done
    ;;
clean)
    for id in 1 2 3; do
        stop_node "$id"
    done
    rm -rf "$DATA"
    echo "data removed"
    ;;
*)
    echo "usage: $0 [start|stop|clean]" >&2
    exit 1
    ;;
esac
