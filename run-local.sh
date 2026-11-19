#!/usr/bin/env bash
# Launch the whole dinner on this machine, WITHOUT Docker (Java 21 only).
#   ./run-local.sh [MODE] [N]
#   MODE = TOKEN (default) | ZOOKEEPER | SUPERVISED_LOCKED | SUPERVISED_NAIVE | NONE      N = number of philosophers (default 5)
# Dashboard: http://localhost:8090      Stop: Ctrl-C
set -euo pipefail
MODE="${1:-TOKEN}"; N="${2:-5}"
cd "$(dirname "$0")/diner"
[ -f philosopher-service/target/philosopher-service-1.0.0-exec.jar ] || ./mvnw -q -DskipTests package
if [[ "$MODE" == "ZOOKEEPER" ]] && ! (exec 3<>/dev/tcp/localhost/2181) 2>/dev/null; then
  echo "ZOOKEEPER mode needs a ZooKeeper on localhost:2181, e.g.:  docker run --rm -p 2181:2181 zookeeper:3.9" >&2
  exit 1
fi
LOGS=target/run-local; mkdir -p "$LOGS"
PIDS=()
trap 'echo; echo "stopping..."; kill "${PIDS[@]}" 2>/dev/null || true' EXIT INT TERM

start() { # name, jar, args...
  local name="$1" jar="$2"; shift 2
  java -jar "$jar" "$@" > "$LOGS/$name.log" 2>&1 &
  PIDS+=($!)
}

start monitor monitor-service/target/monitor-service-1.0.0-exec.jar
if [[ "$MODE" == SUPERVISED_* ]]; then
  SUP=locked; [[ "$MODE" == "SUPERVISED_NAIVE" ]] && SUP=naive
  start supervisor supervisor-service/target/supervisor-service-1.0.0-exec.jar --supervisor.mode=$SUP --supervisor.forks="$N" --supervisor.race-window-ms=100
fi

PEERS=""; for ((i=0;i<N;i++)); do PEERS+="http://localhost:$((8100+i)),"; done; PEERS="${PEERS%,}"
for ((i=0;i<N;i++)); do
  start "philosopher-$i" philosopher-service/target/philosopher-service-1.0.0-exec.jar \
    --server.port=$((8100+i)) --philosopher.id=$i --philosopher.count="$N" --philosopher.mode="$MODE" \
    --philosopher.peers="$PEERS" --philosopher.monitor-url=http://localhost:8090 \
    --philosopher.supervisor-url=http://localhost:8091
done
echo "Mode $MODE with $N philosophers. Dashboard: http://localhost:8090   (logs in diner/$LOGS)"
wait
