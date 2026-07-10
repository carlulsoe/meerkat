#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="$ROOT/target/debug/meerkat-node"
LOG_DIR="$(mktemp -d)"
DATA_DIR="$LOG_DIR/data"
PIDS=""

cleanup() {
  status="$?"
  if [ "$status" -ne 0 ]; then
    for log in "$LOG_DIR"/node*.log; do
      [ -f "$log" ] || continue
      printf '%s\n' "=== $log ===" >&2
      tail -n 80 "$log" >&2 || true
    done
  fi
  for pid in ${PIDS:-}; do
    kill "$pid" 2>/dev/null || true
  done
  rm -rf "$LOG_DIR"
}
trap cleanup EXIT

cargo build -p meerkat-node
CLUSTER_TOKEN="cluster-$(date +%s)-$$"
CLIENT_TOKEN="client-$(date +%s)-$$"
NODE1_KEY="node-1-key-$(date +%s)-$$"
NODE2_OLD_KEY="node-2-old-key-$(date +%s)-$$"
NODE2_KEY="node-2-key-$(date +%s)-$$"
NODE3_KEY="node-3-key-$(date +%s)-$$"
NODE4_KEY="node-4-key-$(date +%s)-$$"
export MEERKAT_CLIENT_TOKEN="$CLIENT_TOKEN"
CLUSTER_CONFIG="$LOG_DIR/cluster.json"

sign_empty_peer_request() {
  local key="$1"
  local method="$2"
  local path="$3"
  local node_id="$4"
  local timestamp="$5"
  python3 - "$key" "$method" "$path" "$node_id" "$timestamp" <<'PY'
import hashlib
import hmac
import sys

key, method, path, node_id, timestamp = sys.argv[1:]
message = f"{method}\n{path}\n{node_id}\n{timestamp}\n".encode()
print(hmac.new(key.encode(), message, hashlib.sha256).hexdigest())
PY
}

TLS_CA_CERT="$LOG_DIR/tls-ca.pem"
TLS_CA_KEY="$LOG_DIR/tls-ca-key.pem"
TLS_SERVER_CERT="$LOG_DIR/tls-server.pem"
TLS_SERVER_KEY="$LOG_DIR/tls-server-key.pem"
TLS_SERVER_CSR="$LOG_DIR/tls-server.csr"
TLS_CLIENT_CERT="$LOG_DIR/tls-client.pem"
TLS_CLIENT_KEY="$LOG_DIR/tls-client-key.pem"
TLS_CLIENT_CSR="$LOG_DIR/tls-client.csr"
openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout "$TLS_CA_KEY" \
  -out "$TLS_CA_CERT" \
  -subj "/CN=meerkat-live-ca" \
  -days 1 >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes \
  -keyout "$TLS_SERVER_KEY" \
  -out "$TLS_SERVER_CSR" \
  -subj "/CN=localhost" >/dev/null 2>&1
openssl x509 -req \
  -in "$TLS_SERVER_CSR" \
  -CA "$TLS_CA_CERT" \
  -CAkey "$TLS_CA_KEY" \
  -CAcreateserial \
  -out "$TLS_SERVER_CERT" \
  -days 1 \
  -sha256 \
  -extfile <(printf 'subjectAltName=DNS:localhost,IP:127.0.0.1\n') >/dev/null 2>&1
openssl req -newkey rsa:2048 -nodes \
  -keyout "$TLS_CLIENT_KEY" \
  -out "$TLS_CLIENT_CSR" \
  -subj "/CN=meerkat-live-client" >/dev/null 2>&1
openssl x509 -req \
  -in "$TLS_CLIENT_CSR" \
  -CA "$TLS_CA_CERT" \
  -CAkey "$TLS_CA_KEY" \
  -CAcreateserial \
  -out "$TLS_CLIENT_CERT" \
  -days 1 \
  -sha256 >/dev/null 2>&1
RUST_LOG=warn "$BIN" serve --id 9 --bind 127.0.0.1:7443 --cluster-token "$CLUSTER_TOKEN" --client-token "$CLIENT_TOKEN" --peer 9=https://localhost:7443 --tls-cert "$TLS_SERVER_CERT" --tls-key "$TLS_SERVER_KEY" --tls-client-ca-cert "$TLS_CA_CERT" >"$LOG_DIR/node-tls.log" 2>&1 &
PID_TLS="$!"
PIDS="$PIDS $PID_TLS"
for _ in $(seq 1 100); do
  if curl --cacert "$TLS_CA_CERT" --cert "$TLS_CLIENT_CERT" --key "$TLS_CLIENT_KEY" -fs "https://localhost:7443/health" >/dev/null 2>&1; then
    break
  fi
  sleep 0.05
done
if curl --cacert "$TLS_CA_CERT" -fsS "https://localhost:7443/health" >"$LOG_DIR/tls-no-client-cert.out" 2>&1; then
  echo "mTLS listener accepted a request without a client certificate" >&2
  exit 1
fi
curl --cacert "$TLS_CA_CERT" --cert "$TLS_CLIENT_CERT" --key "$TLS_CLIENT_KEY" -fsS "https://localhost:7443/health" | tee "$LOG_DIR/tls-health.out" >/dev/null
grep -q '"id":9' "$LOG_DIR/tls-health.out"
"$BIN" --tls-ca-cert "$TLS_CA_CERT" --tls-client-cert "$TLS_CLIENT_CERT" --tls-client-key "$TLS_CLIENT_KEY" health --node https://localhost:7443 | tee "$LOG_DIR/tls-cli-health.out" >/dev/null
grep -q 'id: 9' "$LOG_DIR/tls-cli-health.out"
kill "$PID_TLS"
wait "$PID_TLS" 2>/dev/null || true

cat >"$CLUSTER_CONFIG" <<JSON
{
  "generation": 0,
  "leader": 1,
  "members": [
    {
      "id": 1,
      "url": "http://127.0.0.1:7201",
      "placement": { "region": "local", "zone": "a" }
    }
  ]
}
JSON
"$BIN" cluster-join --cluster-config "$CLUSTER_CONFIG" --id 2 --url http://127.0.0.1:7202 --region local --zone b >"$LOG_DIR/cluster-join-2.out"
"$BIN" cluster-join --cluster-config "$CLUSTER_CONFIG" --id 3 --url http://127.0.0.1:7203 --region local --zone c >"$LOG_DIR/cluster-join-3.out"
"$BIN" cluster-join --cluster-config "$CLUSTER_CONFIG" --id 4 --url http://127.0.0.1:7204 --region local --zone d >"$LOG_DIR/cluster-join-4.out"
"$BIN" cluster-remove --cluster-config "$CLUSTER_CONFIG" --id 4 >"$LOG_DIR/cluster-remove-4.out"
"$BIN" cluster-show --cluster-config "$CLUSTER_CONFIG" | tee "$LOG_DIR/cluster-show.out" >/dev/null
grep -q '"generation": 4' "$LOG_DIR/cluster-show.out"
grep -q '"id": 3' "$LOG_DIR/cluster-show.out"
if grep -q '"id": 4' "$LOG_DIR/cluster-show.out"; then
  echo "removed member still present in cluster manifest" >&2
  exit 1
fi

RUST_LOG=warn "$BIN" serve --id 1 --bind 127.0.0.1:7201 --cluster-token "$CLUSTER_TOKEN" --client-token "$CLIENT_TOKEN" --node-signing-key "$NODE1_KEY" --peer-signing-key "2=$NODE2_OLD_KEY" --peer-signing-key "2=$NODE2_KEY" --peer-signing-key "3=$NODE3_KEY" --peer-signing-key "4=$NODE4_KEY" --catch-up-interval-ms 100 --data-dir "$DATA_DIR/node1" --cluster-config "$CLUSTER_CONFIG" >"$LOG_DIR/node1.log" 2>&1 &
PID1="$!"
PIDS="$PID1"
RUST_LOG=warn "$BIN" serve --id 2 --bind 127.0.0.1:7202 --cluster-token "$CLUSTER_TOKEN" --client-token "$CLIENT_TOKEN" --node-signing-key "$NODE2_KEY" --peer-signing-key "1=$NODE1_KEY" --peer-signing-key "3=$NODE3_KEY" --peer-signing-key "4=$NODE4_KEY" --catch-up-interval-ms 100 --data-dir "$DATA_DIR/node2" --cluster-config "$CLUSTER_CONFIG" >"$LOG_DIR/node2.log" 2>&1 &
PID2="$!"
PIDS="$PIDS $PID2"
RUST_LOG=warn "$BIN" serve --id 3 --bind 127.0.0.1:7203 --cluster-token "$CLUSTER_TOKEN" --client-token "$CLIENT_TOKEN" --node-signing-key "$NODE3_KEY" --peer-signing-key "1=$NODE1_KEY" --peer-signing-key "2=$NODE2_KEY" --peer-signing-key "4=$NODE4_KEY" --catch-up-interval-ms 100 --data-dir "$DATA_DIR/node3" --cluster-config "$CLUSTER_CONFIG" >"$LOG_DIR/node3.log" 2>&1 &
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
  curl -fsS "http://127.0.0.1:$port/ready" >/dev/null
  curl -fsS "http://127.0.0.1:$port/metrics" >/dev/null
done
curl -fsS "http://127.0.0.1:7201/health" | tee "$LOG_DIR/health-generation.out" >/dev/null
grep -q '"cluster_generation":4' "$LOG_DIR/health-generation.out"
curl -fsS "http://127.0.0.1:7201/ready" | tee "$LOG_DIR/ready.out" >/dev/null
grep -q '"ready":true' "$LOG_DIR/ready.out"
grep -q '"quorum_size":2' "$LOG_DIR/ready.out"
curl -fsS "http://127.0.0.1:7201/metrics" | tee "$LOG_DIR/metrics.out" >/dev/null
grep -q 'meerkat_cluster_generation 4' "$LOG_DIR/metrics.out"
grep -q 'meerkat_peer_count 3' "$LOG_DIR/metrics.out"
grep -q 'meerkat_quorum_size 2' "$LOG_DIR/metrics.out"
"$BIN" cluster-status --cluster-config "$CLUSTER_CONFIG" | tee "$LOG_DIR/cluster-status.out" >/dev/null
grep -q '"reachable_count": 3' "$LOG_DIR/cluster-status.out"
grep -q '"quorum_ready": true' "$LOG_DIR/cluster-status.out"
grep -q '"all_current_generation": true' "$LOG_DIR/cluster-status.out"
grep -q '"operational": true' "$LOG_DIR/cluster-status.out"
"$BIN" cluster-doctor --cluster-config "$CLUSTER_CONFIG" | tee "$LOG_DIR/cluster-doctor.out" >/dev/null
grep -q '"operational": true' "$LOG_DIR/cluster-doctor.out"
"$BIN" cluster-join --cluster-config "$CLUSTER_CONFIG" --id 4 --url http://127.0.0.1:7204 --region local --zone d >"$LOG_DIR/cluster-live-join-4.out"
RUST_LOG=warn "$BIN" serve --id 4 --bind 127.0.0.1:7204 --cluster-token "$CLUSTER_TOKEN" --client-token "$CLIENT_TOKEN" --node-signing-key "$NODE4_KEY" --peer-signing-key "1=$NODE1_KEY" --peer-signing-key "2=$NODE2_KEY" --peer-signing-key "3=$NODE3_KEY" --catch-up-interval-ms 100 --data-dir "$DATA_DIR/node4" --cluster-config "$CLUSTER_CONFIG" >"$LOG_DIR/node4.log" 2>&1 &
PID4="$!"
PIDS="$PIDS $PID4"
for _ in $(seq 1 100); do
  if curl -fs "http://127.0.0.1:7204/health" >/dev/null 2>&1; then
    break
  fi
  sleep 0.05
done
curl -fsS "http://127.0.0.1:7204/health" >/dev/null
for port in 7201 7202 7203; do
  "$BIN" cluster-reload --node "http://127.0.0.1:$port" --cluster-token "$CLUSTER_TOKEN" | tee "$LOG_DIR/cluster-reload-$port-add.out"
  grep -q 'current_generation: 5' "$LOG_DIR/cluster-reload-$port-add.out"
done
curl -fsS "http://127.0.0.1:7201/ready" | tee "$LOG_DIR/ready-four-members.out" >/dev/null
grep -q '"peer_count":4' "$LOG_DIR/ready-four-members.out"
grep -q '"quorum_size":3' "$LOG_DIR/ready-four-members.out"
"$BIN" cluster-status --cluster-config "$CLUSTER_CONFIG" | tee "$LOG_DIR/cluster-status-four-members.out" >/dev/null
grep -q '"reachable_count": 4' "$LOG_DIR/cluster-status-four-members.out"
grep -q '"all_current_generation": true' "$LOG_DIR/cluster-status-four-members.out"
grep -q '"operational": true' "$LOG_DIR/cluster-status-four-members.out"
"$BIN" cluster-remove --cluster-config "$CLUSTER_CONFIG" --id 4 >"$LOG_DIR/cluster-live-remove-4.out"
for port in 7201 7202 7203; do
  "$BIN" cluster-reload --node "http://127.0.0.1:$port" --cluster-token "$CLUSTER_TOKEN" | tee "$LOG_DIR/cluster-reload-$port-remove.out"
  grep -q 'current_generation: 6' "$LOG_DIR/cluster-reload-$port-remove.out"
done
kill "$PID4"
wait "$PID4" 2>/dev/null || true
curl -fsS "http://127.0.0.1:7201/health" | tee "$LOG_DIR/health-reloaded-generation.out" >/dev/null
grep -q '"cluster_generation":6' "$LOG_DIR/health-reloaded-generation.out"
curl -fsS "http://127.0.0.1:7201/ready" | tee "$LOG_DIR/ready-three-members.out" >/dev/null
grep -q '"peer_count":3' "$LOG_DIR/ready-three-members.out"
grep -q '"quorum_size":2' "$LOG_DIR/ready-three-members.out"
if curl -fsS -H "x-meerkat-cluster-token: $CLUSTER_TOKEN" "http://127.0.0.1:7201/decisions/0" >"$LOG_DIR/decisions-without-node-id.out"; then
  echo "peer-only decisions RPC accepted a request without node identity" >&2
  exit 1
fi
if curl -fsS -H "x-meerkat-cluster-token: $CLUSTER_TOKEN" -H "x-meerkat-node-id: 2" "http://127.0.0.1:7201/decisions/0" >"$LOG_DIR/decisions-without-signature.out"; then
  echo "peer-only decisions RPC accepted an unsigned node identity claim" >&2
  exit 1
fi
ROTATION_TS="$(python3 - <<'PY'
import time
print(int(time.time() * 1000))
PY
)"
ROTATION_PATH="/decisions/0?cluster_generation=6"
ROTATION_SIG="$(sign_empty_peer_request "$NODE2_OLD_KEY" GET "$ROTATION_PATH" 2 "$ROTATION_TS")"
curl -fsS \
  -H "x-meerkat-cluster-token: $CLUSTER_TOKEN" \
  -H "x-meerkat-node-id: 2" \
  -H "x-meerkat-timestamp-ms: $ROTATION_TS" \
  -H "x-meerkat-signature: $ROTATION_SIG" \
  "http://127.0.0.1:7201$ROTATION_PATH" >"$LOG_DIR/decisions-with-rotated-key.out"
python3 - <<'PY' >"$LOG_DIR/oversized-command.json"
import json

print(json.dumps({
    "request_id": "oversized-live-test",
    "command": {"Put": {"key": "oversized", "value": "x" * (1024 * 1024 + 1)}},
}))
PY
OVERSIZED_STATUS="$(curl -sS -o "$LOG_DIR/oversized-command.out" -w "%{http_code}" \
  -H "x-meerkat-client-token: $CLIENT_TOKEN" \
  -H "content-type: application/json" \
  --data-binary @"$LOG_DIR/oversized-command.json" \
  "http://127.0.0.1:7201/command" || true)"
test "$OVERSIZED_STATUS" = "413"
test "$("$BIN" stale-get --node http://127.0.0.1:7201 oversized)" = 'None'

"$BIN" put --node http://127.0.0.1:7201 alpha one | tee "$LOG_DIR/put.out"
"$BIN" get --node http://127.0.0.1:7202 alpha | tee "$LOG_DIR/get.out"
"$BIN" cas --node http://127.0.0.1:7203 alpha --expected one two | tee "$LOG_DIR/cas.out"
"$BIN" lease-acquire --node http://127.0.0.1:7202 writer node-a 1 | tee "$LOG_DIR/lease-a.out"
"$BIN" lease-acquire --node http://127.0.0.1:7203 writer node-b 1 | tee "$LOG_DIR/lease-b.out"
"$BIN" lease-get --node http://127.0.0.1:7201 writer | tee "$LOG_DIR/lease-get.out"
"$BIN" lease-put --node http://127.0.0.1:7202 writer node-a 1 lease/guarded ok | tee "$LOG_DIR/lease-put-ok.out"
"$BIN" lease-put --node http://127.0.0.1:7203 writer node-b 1 lease/guarded bad | tee "$LOG_DIR/lease-put-stale.out"
"$BIN" put --node http://127.0.0.1:7201 'slash/key' pathvalue | tee "$LOG_DIR/put-slash.out"
"$BIN" put --node http://127.0.0.1:7202 --node http://127.0.0.1:7203 hedged value | tee "$LOG_DIR/put-hedged.out"
"$BIN" batch-put --node http://127.0.0.1:7201 batch/a=one batch/b=two | tee "$LOG_DIR/batch-put.out"

grep -q 'fast_path: true' "$LOG_DIR/put.out"
grep -q '"one"' "$LOG_DIR/get.out"
grep -q 'applied: true' "$LOG_DIR/cas.out"
grep -q 'LeaseAcquired' "$LOG_DIR/lease-a.out"
grep -q 'LeaseConflict' "$LOG_DIR/lease-b.out"
grep -q 'Some' "$LOG_DIR/lease-get.out"
grep -q '"node-a"' "$LOG_DIR/lease-get.out"
grep -q 'written: true' "$LOG_DIR/lease-put-ok.out"
grep -q 'written: false' "$LOG_DIR/lease-put-stale.out"
grep -q '"value"' "$LOG_DIR/put-hedged.out"
grep -q 'Batch' "$LOG_DIR/batch-put.out"

for port in 7201 7202 7203; do
  value="$("$BIN" stale-get --node "http://127.0.0.1:$port" alpha)"
  test "$value" = 'Some("two")'
done
test "$("$BIN" stale-get --node http://127.0.0.1:7201 'slash/key')" = 'Some("pathvalue")'
test "$("$BIN" stale-get --node http://127.0.0.1:7201 lease/guarded)" = 'Some("ok")'
test "$("$BIN" stale-get --node http://127.0.0.1:7202 hedged)" = 'Some("value")'
test "$("$BIN" stale-get --node http://127.0.0.1:7203 batch/a)" = 'Some("one")'
test "$("$BIN" stale-get --node http://127.0.0.1:7203 batch/b)" = 'Some("two")'

kill "$PID1"
wait "$PID1" 2>/dev/null || true
test -s "$DATA_DIR/node1/node-1-snapshot.json"
"$BIN" admin-snapshot --node http://127.0.0.1:7202 --cluster-token "$CLUSTER_TOKEN" | tee "$LOG_DIR/admin-snapshot-node2.out"
grep -q 'snapshot_written: true' "$LOG_DIR/admin-snapshot-node2.out"
test -s "$DATA_DIR/node2/node-2-snapshot.json"
"$BIN" backup-data --id 1 --data-dir "$DATA_DIR/node1" --backup-dir "$LOG_DIR/node1-backup" | tee "$LOG_DIR/backup-node1.out"
grep -q '"node_id": 1' "$LOG_DIR/backup-node1.out"
grep -q '"node-1-snapshot.json"' "$LOG_DIR/backup-node1.out"
rm -rf "$DATA_DIR/node1"
"$BIN" restore-data --id 1 --data-dir "$DATA_DIR/node1" --backup-dir "$LOG_DIR/node1-backup" | tee "$LOG_DIR/restore-node1.out"
grep -q '"node_id": 1' "$LOG_DIR/restore-node1.out"
test -s "$DATA_DIR/node1/node-1-snapshot.json"
rm -f "$DATA_DIR/node1/node-1-commands.jsonl"
RUST_LOG=warn "$BIN" serve --id 1 --bind 127.0.0.1:7201 --cluster-token "$CLUSTER_TOKEN" --client-token "$CLIENT_TOKEN" --node-signing-key "$NODE1_KEY" --peer-signing-key "2=$NODE2_OLD_KEY" --peer-signing-key "2=$NODE2_KEY" --peer-signing-key "3=$NODE3_KEY" --catch-up-interval-ms 100 --data-dir "$DATA_DIR/node1" --cluster-config "$CLUSTER_CONFIG" >"$LOG_DIR/node1-restart.log" 2>&1 &
PID1="$!"
PIDS="$PID1 $PID2 $PID3"
for _ in $(seq 1 100); do
  if curl -fs "http://127.0.0.1:7201/health" >/dev/null 2>&1; then
    break
  fi
  sleep 0.05
done
test "$("$BIN" stale-get --node http://127.0.0.1:7201 alpha)" = 'Some("two")'

"$BIN" txn --node http://127.0.0.1:7201 cas:alpha:two=txn-alpha put:txn/new=value | tee "$LOG_DIR/txn-success.out"
"$BIN" txn --node http://127.0.0.1:7201 put:txn/rollback=bad cas:alpha:wrong=bad-alpha | tee "$LOG_DIR/txn-fail.out"
"$BIN" txn --node http://127.0.0.1:7201 put:lease/txn-rollback=bad lease-put:writer:node-b:1:lease/guarded=bad | tee "$LOG_DIR/txn-lease-fail.out"
"$BIN" put --node http://127.0.0.1:7201 idem zero | tee "$LOG_DIR/put-idem.out"
"$BIN" --request-id retry-cas cas --node http://127.0.0.1:7202 idem --expected zero once | tee "$LOG_DIR/cas-idem-a.out"
"$BIN" put --node http://127.0.0.1:7201 idem changed | tee "$LOG_DIR/put-idem-changed.out"
"$BIN" --request-id retry-cas cas --node http://127.0.0.1:7203 idem --expected zero once | tee "$LOG_DIR/cas-idem-b.out"

grep -q 'applied: true' "$LOG_DIR/txn-success.out"
grep -q 'applied: false' "$LOG_DIR/txn-fail.out"
grep -q 'applied: false' "$LOG_DIR/txn-lease-fail.out"
grep -q 'applied: true' "$LOG_DIR/cas-idem-a.out"
grep -q 'applied: true' "$LOG_DIR/cas-idem-b.out"

for port in 7201 7202 7203; do
  value="$("$BIN" stale-get --node "http://127.0.0.1:$port" alpha)"
  test "$value" = 'Some("txn-alpha")'
done
test "$("$BIN" stale-get --node http://127.0.0.1:7202 txn/new)" = 'Some("value")'
test "$("$BIN" stale-get --node http://127.0.0.1:7203 txn/rollback)" = 'None'
test "$("$BIN" stale-get --node http://127.0.0.1:7203 lease/txn-rollback)" = 'None'
test "$("$BIN" stale-get --node http://127.0.0.1:7203 lease/guarded)" = 'Some("ok")'
test "$("$BIN" stale-get --node http://127.0.0.1:7203 idem)" = 'Some("changed")'

kill "$PID1"
wait "$PID1" 2>/dev/null || true
"$BIN" put --node http://127.0.0.1:7203 gamma leaderless | tee "$LOG_DIR/put-leaderless.out"
"$BIN" get --node http://127.0.0.1:7202 gamma | tee "$LOG_DIR/get-leaderless.out"
grep -q '"leaderless"' "$LOG_DIR/get-leaderless.out"

RUST_LOG=warn "$BIN" serve --id 1 --bind 127.0.0.1:7201 --cluster-token "$CLUSTER_TOKEN" --client-token "$CLIENT_TOKEN" --node-signing-key "$NODE1_KEY" --peer-signing-key "2=$NODE2_OLD_KEY" --peer-signing-key "2=$NODE2_KEY" --peer-signing-key "3=$NODE3_KEY" --catch-up-interval-ms 100 --data-dir "$DATA_DIR/node1" --cluster-config "$CLUSTER_CONFIG" >"$LOG_DIR/node1-second-restart.log" 2>&1 &
PID1="$!"
PIDS="$PID1 $PID2 $PID3"
for _ in $(seq 1 100); do
  if curl -fs "http://127.0.0.1:7201/health" >/dev/null 2>&1; then
    break
  fi
  sleep 0.05
done
for _ in $(seq 1 100); do
  if test "$("$BIN" stale-get --node http://127.0.0.1:7201 gamma)" = 'Some("leaderless")'; then
    break
  fi
  sleep 0.05
done
test "$("$BIN" stale-get --node http://127.0.0.1:7201 gamma)" = 'Some("leaderless")'

kill "$PID2"
wait "$PID2" 2>/dev/null || true
"$BIN" put --node http://127.0.0.1:7203 beta majority | tee "$LOG_DIR/put-majority.out"
"$BIN" get --node http://127.0.0.1:7201 beta | tee "$LOG_DIR/get-majority.out"
grep -q '"majority"' "$LOG_DIR/get-majority.out"

echo "3-node live test passed"
