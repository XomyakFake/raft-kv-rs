#!/usr/bin/env bash
set -euo pipefail
source "$(dirname "$0")/common.sh"

step() {
    echo
    echo "== $* =="
}

run() {
    echo "\$ $*"
    "$@"
}

build
for id in 1 2 3; do
    start_node "$id" >/dev/null
done
wait_for_leader

step "cluster is up"
run "$CLI" status

step "write some data"
run "$CLI" put city Moscow
run "$CLI" put lang Rust
run "$CLI" get city

old_leader=$(leader_id)
step "kill -9 the leader (node $old_leader)"
stop_node "$old_leader" KILL
sleep 1
wait_for_leader
run "$CLI" status

step "the cluster still works, old data is in place"
run "$CLI" --verbose get city
run "$CLI" put lang "Rust 2021"
run "$CLI" delete city

step "restart node $old_leader"
start_node "$old_leader"
sleep 1
run "$CLI" status
echo "node $old_leader log:"
tail -n 3 "$DATA/node$old_leader.log"

step "node $old_leader caught up: kill another node, majority must include it now"
other=$(leader_id)
stop_node "$other" KILL
sleep 1
wait_for_leader
run "$CLI" status
run "$CLI" get lang
run "$CLI" get city

step "bring node $other back"
start_node "$other"
sleep 1
run "$CLI" status
