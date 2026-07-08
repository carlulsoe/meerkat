#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$ROOT/target/debug/meerkat-node"
LOG_DIR="$(mktemp -d)"
DATA_DIR="$LOG_DIR/data"

cleanup() {
  for pid in ${PIDS:-}; do
    kill "$pid" 2>/dev/null || true
  done
  rm -rf "$LOG_DIR"
}
trap cleanup EXIT

cargo build -p meerkat-node
CLUSTER_TOKEN="cluster-$(date +%s)-$$"
CLIENT_TOKEN="client-$(date +%s)-$$"
export MEERKAT_CLIENT_TOKEN="$CLIENT_TOKEN"

PEERS=(
  --peer 1=http://127.0.0.1:7201
  --peer 2=http://127.0.0.1:7202
  --peer 3=http://127.0.0.1:7203
)

RUST_LOG=warn "$BIN" serve --id 1 --bind 127.0.0.1:7201 --leader 1 --cluster-token "$CLUSTER_TOKEN" --client-token "$CLIENT_TOKEN" --data-dir "$DATA_DIR/node1" "${PEERS[@]}" >"$LOG_DIR/node1.log" 2>&1 &
PID1="$!"
PIDS="$PID1"
RUST_LOG=warn "$BIN" serve --id 2 --bind 127.0.0.1:7202 --leader 1 --cluster-token "$CLUSTER_TOKEN" --client-token "$CLIENT_TOKEN" --data-dir "$DATA_DIR/node2" "${PEERS[@]}" >"$LOG_DIR/node2.log" 2>&1 &
PID2="$!"
PIDS="$PIDS $PID2"
RUST_LOG=warn "$BIN" serve --id 3 --bind 127.0.0.1:7203 --leader 1 --cluster-token "$CLUSTER_TOKEN" --client-token "$CLIENT_TOKEN" --data-dir "$DATA_DIR/node3" "${PEERS[@]}" >"$LOG_DIR/node3.log" 2>&1 &
PID3="$!"
PIDS="$PIDS $PID3"

for port in 7201 7202 7203; do
  for _ in $(seq 1 100); do
    if curl -fs "http://127.0.0.1:$port/health" >/dev/null 2>&1; then
      break
    fi
    sleep 0.05
  done
  curl -fsS "http://127.0.0.1:$port/health" >/dev/null
done

"$BIN" put --node http://127.0.0.1:7201 alpha one | tee "$LOG_DIR/put.out"
"$BIN" get --node http://127.0.0.1:7202 alpha | tee "$LOG_DIR/get.out"
"$BIN" cas --node http://127.0.0.1:7203 alpha --expected one two | tee "$LOG_DIR/cas.out"
"$BIN" lease-acquire --node http://127.0.0.1:7202 writer node-a 1 | tee "$LOG_DIR/lease-a.out"
"$BIN" lease-acquire --node http://127.0.0.1:7203 writer node-b 1 | tee "$LOG_DIR/lease-b.out"
"$BIN" put --node http://127.0.0.1:7201 'slash/key' pathvalue | tee "$LOG_DIR/put-slash.out"

grep -q 'fast_path: true' "$LOG_DIR/put.out"
grep -q '"one"' "$LOG_DIR/get.out"
grep -q 'applied: true' "$LOG_DIR/cas.out"
grep -q 'LeaseAcquired' "$LOG_DIR/lease-a.out"
grep -q 'LeaseConflict' "$LOG_DIR/lease-b.out"

for port in 7201 7202 7203; do
  value="$("$BIN" stale-get --node "http://127.0.0.1:$port" alpha)"
  test "$value" = 'Some("two")'
done
test "$("$BIN" stale-get --node http://127.0.0.1:7201 'slash/key')" = 'Some("pathvalue")'

kill "$PID1"
wait "$PID1" 2>/dev/null || true
RUST_LOG=warn "$BIN" serve --id 1 --bind 127.0.0.1:7201 --leader 1 --cluster-token "$CLUSTER_TOKEN" --client-token "$CLIENT_TOKEN" --data-dir "$DATA_DIR/node1" "${PEERS[@]}" >"$LOG_DIR/node1-restart.log" 2>&1 &
PID1="$!"
PIDS="$PID1 $PID2 $PID3"
for _ in $(seq 1 100); do
  if curl -fs "http://127.0.0.1:7201/health" >/dev/null 2>&1; then
    break
  fi
  sleep 0.05
done
test "$("$BIN" stale-get --node http://127.0.0.1:7201 alpha)" = 'Some("two")'

kill "$PID2"
wait "$PID2" 2>/dev/null || true
"$BIN" put --node http://127.0.0.1:7203 beta majority | tee "$LOG_DIR/put-majority.out"
"$BIN" get --node http://127.0.0.1:7201 beta | tee "$LOG_DIR/get-majority.out"
grep -q '"majority"' "$LOG_DIR/get-majority.out"

echo "3-node live test passed"
