cd "$(dirname "${BASH_SOURCE[0]}")/.."

PEERS="1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003"
DATA=data
NODE=target/debug/raft-node
CLI=target/debug/raft-cli

build() {
    cargo build --quiet --bin raft-node --bin raft-cli
}

is_running() {
    local pidfile="$DATA/node$1.pid"
    [ -f "$pidfile" ] && kill -0 "$(cat "$pidfile")" 2>/dev/null
}

start_node() {
    local id=$1
    if is_running "$id"; then
        echo "node $id is already running"
        return
    fi
    mkdir -p "$DATA"
    "$NODE" --id "$id" --peers "$PEERS" --data-dir "$DATA/node$id" >>"$DATA/node$id.log" 2>&1 &
    echo $! >"$DATA/node$id.pid"
    echo "node $id started, pid $!"
    # убираем процесс из таблицы заданий bash, чтобы он не печатал "Killed" при kill -9
    disown
}

stop_node() {
    local id=$1 signal=${2:-TERM}
    if is_running "$id"; then
        kill "-$signal" "$(cat "$DATA/node$id.pid")"
        echo "node $id stopped with SIG$signal"
    fi
    rm -f "$DATA/node$id.pid"
}

leader_id() {
    # awk дочитывает вывод до конца, иначе raft-cli получил бы broken pipe
    "$CLI" status | awk '$4 == "Leader" && !found { print $3; found = 1 }'
}

wait_for_leader() {
    for _ in $(seq 50); do
        if [ -n "$(leader_id)" ]; then
            return 0
        fi
        sleep 0.1
    done
    echo "no leader after 5 seconds" >&2
    return 1
}
