# Meerkat

A Rust implementation path for a production-ready, Meerkat-style replicated database built on the full QuePaxa consensus protocol.

The repository is intentionally starting from a small runnable slice, but the target boundary is the complete database system described by the QuePaxa paper and the Cloudflare Meerkat introduction:

- `quepaxa-core`: proposal types, interval summary register, recorders, and a deterministic one-slot proposer.
- `meerkat-log`: a generic slot-ordered decided log, replicated state-machine driver, and named application host for opaque events.
- `meerkat-kv`: a compact key-value and lease state machine plus a JSON application adapter applied from log entries.
- `meerkat-node`: a runnable HTTP node and CLI client with quorum recorder RPCs, client commands, stale reads, and optional local durability.

Production readiness means the implementation must support the full QuePaxa protocol shape, a durable replicated log, transactional KV and leases, automated catch-up, snapshots and compaction, membership reconfiguration, cluster/bootstrap operations, placement-aware deployment, production identity and TLS, observability, operational recovery procedures, and layered verification. Progress toward that boundary is tracked in `docs/implementation-log.md`.

The reconciled source-claim matrix is in `docs/verification/claim-evidence.md`. It identifies what is implemented, what has bounded/formal/model/live evidence, and what still requires external multi-region deployment validation.

## Current Slice

The implemented core follows the concrete QuePaxa shape from the paper:

- recorders expose an interval summary register operation: `record(step, proposal) -> (step, first_current, aggregate_prior)`.
- proposers drive four logical phases per round, starting at step `4`.
- a designated leader can decide on the phase-0 fast path when all quorum replies first saw the leader's maximum-priority proposal.
- otherwise the proposer spreads and gathers the best observed proposal and decides in phase 2 when its working proposal equals the best prior-step aggregate.
- runtime non-leader phase-0 priorities are drawn from OS randomness; deterministic priorities remain for tests and simulations.
- the HTTP node fans recorder RPCs out concurrently and accepts the first valid quorum, so configured peer order does not put a slow earlier peer on the critical path.
- production proposal rounds, competing-slot retries, catch-up batches, and ordered-result waits have no wall-clock or small fixed-attempt cutoff. They remain pending while a quorum may still make progress; explicit bounds remain available in deterministic simulations. Client command HTTP calls likewise have no default total deadline.
- client writes are wrapped in replicated request IDs; retrying or hedging the same request ID within the retained 1,024-slot history window returns the original state-machine result without reapplying side effects. Clients must not reuse an expired request ID for a different command.
- client and server-side hedging use a 25ms delayed-activation schedule by default. `--hedge-delay-ms` changes the delay, and `--hedge-delay-ms 0` activates all hedges at once. A node that receives `/command` starts from leader, local, then configured-peer order through a peer-only `/command/local` endpoint. It keeps each first proposer stable for an eight-command epoch, explores every replica for two epochs, then exploits observed proposer latency and failures. The signed local-command request nominates the first proposer for reserved fast-path priority. This is intentionally paired with request IDs so duplicate proposals are safe.
- each proposer coalesces concurrent local client commands for a short bounded window into a single replicated `Batch` slot, while each caller still receives its own request-id scoped result.
- automatic and explicit client batch contents are SHA-256 identified and disseminated separately to a quorum before consensus; recorder proposals carry only the compact ID. A recorder that misses dissemination fetches and validates the content from the signed proposer before replying, and retained content is garbage-collected with log history.
- proposers pipeline up to eight independent consensus slots. Batch draining continues while earlier slots are in flight; atomic slot reservation prevents collisions, and the state machine buffers out-of-order decisions until the contiguous prefix is available.
- nodes expose peer-only decided-log batches through `/decisions/{from}` and perform periodic plus pre-proposal catch-up from peers, allowing restarted or lagging nodes to pull missed applied or pending decisions without waiting for the next local write.
- normal `get` operations are replicated log commands: they wait for all lower decided slots to apply and therefore observe every write ordered before them. `stale-get` is the explicitly weaker local-only API and may omit writes that the contacted replica has not caught up.
- the replicated-log layer is application-neutral: `StateMachine` binds any ordered event/output types, while `ApplicationHost` routes opaque byte events to multiple named applications and snapshots/restores them atomically. The shipped `KvApplication` adapter serializes the existing transactional KV/lease commands and results as JSON; the node CLI remains the built-in KV-facing adapter.
- `scripts/evaluate-global.sh` emits a reproducible JSON evaluation over real protocol transitions up to 50 replicas and an explicit five-region synthetic RTT model. The report separates agreement/progress checks from modeled latency and makes no measured WAN-throughput claim.
- nodes can bootstrap from a shared cluster manifest with static membership and a configured fast-path leader. Given a manifest of developer-allowed locations, `cluster-plan-placement` automatically selects an odd replica set that spreads members across regions and zones and retains quorum after any single selected-zone loss. Secrets, signing keys, and TLS material stay outside the manifest and are supplied through CLI flags or environment variables.

## Run A Local Cluster

Build and run the automated proof:

```bash
scripts/live-test.sh
scripts/evaluate-global.sh
scripts/verify-all.sh
```

Start three nodes manually:

```bash
export MEERKAT_CLIENT_TOKEN=client-dev
export NODE1_KEY=node-1-dev-key
export NODE2_KEY=node-2-dev-key
export NODE3_KEY=node-3-dev-key
mkdir -p .data
cat >.data/cluster.json <<'JSON'
{
  "generation": 0,
  "leader": 1,
  "members": [
    {
      "id": 1,
      "url": "http://127.0.0.1:7201",
      "placement": { "region": "local", "zone": "a" }
    },
    {
      "id": 2,
      "url": "http://127.0.0.1:7202",
      "placement": { "region": "local", "zone": "b" }
    },
    {
      "id": 3,
      "url": "http://127.0.0.1:7203",
      "placement": { "region": "local", "zone": "c" }
    }
  ]
}
JSON

target/debug/meerkat-node serve --id 1 --bind 127.0.0.1:7201 \
  --cluster-token cluster-dev --client-token "$MEERKAT_CLIENT_TOKEN" --data-dir .data/node1 \
  --node-signing-key "$NODE1_KEY" --peer-signing-key "2=$NODE2_KEY" --peer-signing-key "3=$NODE3_KEY" \
  --cluster-config .data/cluster.json

target/debug/meerkat-node serve --id 2 --bind 127.0.0.1:7202 \
  --cluster-token cluster-dev --client-token "$MEERKAT_CLIENT_TOKEN" --data-dir .data/node2 \
  --node-signing-key "$NODE2_KEY" --peer-signing-key "1=$NODE1_KEY" --peer-signing-key "3=$NODE3_KEY" \
  --cluster-config .data/cluster.json

target/debug/meerkat-node serve --id 3 --bind 127.0.0.1:7203 \
  --cluster-token cluster-dev --client-token "$MEERKAT_CLIENT_TOKEN" --data-dir .data/node3 \
  --node-signing-key "$NODE3_KEY" --peer-signing-key "1=$NODE1_KEY" --peer-signing-key "2=$NODE2_KEY" \
  --cluster-config .data/cluster.json
```

Use the client:

```bash
target/debug/meerkat-node health --node http://127.0.0.1:7201
target/debug/meerkat-node put --node http://127.0.0.1:7201 alpha one
target/debug/meerkat-node put --node http://127.0.0.1:7201 --node http://127.0.0.1:7202 beta two
target/debug/meerkat-node --request-id client-a:42 cas --node http://127.0.0.1:7203 alpha --expected one three
target/debug/meerkat-node batch-put --node http://127.0.0.1:7201 gamma=three delta=four
target/debug/meerkat-node txn --node http://127.0.0.1:7201 cas:alpha:three=four put:epsilon=five
target/debug/meerkat-node get --node http://127.0.0.1:7202 alpha
target/debug/meerkat-node cas --node http://127.0.0.1:7203 alpha --expected one two
target/debug/meerkat-node lease-acquire --node http://127.0.0.1:7202 writer node-a 1
target/debug/meerkat-node lease-get --node http://127.0.0.1:7202 writer
target/debug/meerkat-node lease-put --node http://127.0.0.1:7202 writer node-a 1 guarded-key guarded-value
target/debug/meerkat-node txn --node http://127.0.0.1:7201 lease-put:writer:node-a:1:guarded-key=next-value
target/debug/meerkat-node stale-get --node http://127.0.0.1:7201 alpha
target/debug/meerkat-node ready --node http://127.0.0.1:7201
target/debug/meerkat-node metrics --node http://127.0.0.1:7201
```

`--cluster-token` authenticates peer-only recorder, apply, local-command, and decision catch-up RPCs. Peer-only RPCs also carry `x-meerkat-node-id`, `x-meerkat-timestamp-ms`, and `x-meerkat-signature`; they are accepted only when the claimed node ID is a configured remote peer and the HMAC-SHA256 signature verifies within the replay window. `--client-token` authenticates client commands and stale reads. Keep the cluster and client tokens distinct.
`--node-signing-key` signs outbound peer RPCs. `--peer-signing-key id=key` configures verifier material for a remote node and may be repeated for the same node ID during rolling key rotation, for example `--peer-signing-key "2=$NODE2_OLD_KEY" --peer-signing-key "2=$NODE2_KEY"`. Remove retired verifier keys after all peers have moved to the new signing key.
`--max-client-request-bytes` sets the `/command` body cap and defaults to 1 MiB. `--max-peer-request-bytes` sets the peer/admin protocol-envelope body cap and defaults to 2 MiB. The peer cap must leave envelope headroom above the client cap so an accepted client command can still be wrapped and replicated internally. The same values can be supplied through `MEERKAT_MAX_CLIENT_REQUEST_BYTES` and `MEERKAT_MAX_PEER_REQUEST_BYTES`.
`--catch-up-interval-ms` controls background anti-entropy catch-up from peers and defaults to 1000ms. Set it to `0` to disable the background loop while keeping pre-proposal catch-up enabled. The same value can be supplied through `MEERKAT_CATCH_UP_INTERVAL_MS`.
`--cluster-config` points at the shared static membership manifest. The manifest leader is used unless `--leader` is supplied as an override. The older repeated `--peer id=url` form is still supported for development, but it cannot be mixed with `--cluster-config`.
Peer URLs must use HTTPS unless they are loopback HTTP URLs for local development.
Set `--tls-cert <cert.pem> --tls-key <key.pem>` on `serve` to run the node listener over HTTPS. Add `--tls-client-ca-cert <ca.pem>` to require client certificates signed by that CA. Node peer traffic and CLI/admin commands can trust a private CA with global `--tls-ca-cert <ca.pem>` and present a client certificate with global `--tls-client-cert <client.pem> --tls-client-key <client-key.pem>`. Token comparison is constant-time, and peer RPCs remain bound to configured node IDs through per-node HMAC signing material; mTLS provides transport identity while the HMAC layer binds requests to Meerkat node IDs.
Nodes expose unauthenticated `/health`, `/ready`, and `/metrics` endpoints for local load balancers and scrape-based observability. `/ready` returns `503` when the runtime configuration is not ready to serve, and `/metrics` uses Prometheus text format for cluster generation, peer/quorum size, log cursors, snapshot progress, durability mode, and adaptive hedging observations.
HTTP request tracing is enabled through `tower-http`; set `RUST_LOG=meerkat_node=info,tower_http=debug` to emit per-request spans and response status/latency logs during operations.

Manage future starts from a manifest:

```bash
target/debug/meerkat-node cluster-show --cluster-config .data/cluster.json
target/debug/meerkat-node cluster-plan-placement --allowed-config .data/allowed-locations.json \
  --replicas 3 --output .data/cluster.json
target/debug/meerkat-node cluster-join --cluster-config .data/cluster.json \
  --id 4 --url https://node4.internal:7204 --region us-east --zone us-east-1a
target/debug/meerkat-node cluster-remove --cluster-config .data/cluster.json --id 4
target/debug/meerkat-node cluster-set-leader --cluster-config .data/cluster.json --leader 2
target/debug/meerkat-node cluster-status --cluster-config .data/cluster.json
target/debug/meerkat-node cluster-doctor --cluster-config .data/cluster.json
target/debug/meerkat-node cluster-reload --node http://127.0.0.1:7201 --cluster-token cluster-dev
target/debug/meerkat-node admin-snapshot --node http://127.0.0.1:7201 --cluster-token cluster-dev
target/debug/meerkat-node backup-data --id 1 --data-dir .data/node1 --backup-dir .data/backups/node1
target/debug/meerkat-node restore-data --id 1 --data-dir .data/node1 --backup-dir .data/backups/node1
```

`cluster-plan-placement` treats every member in the allowed-locations manifest as an operator-approved candidate. Every candidate needs `region` and `zone`; the planner chooses an odd `2f+1` set, preferring unused zones and regions before balancing repeated fault domains. It writes a generation-zero boot manifest and prints its quorum, replica-fault, region-loss, and zone-loss report. Planning fails if any single selected-zone loss could remove quorum. Existing output is preserved unless `--force` is supplied. This is deterministic fault-domain placement, not a live latency optimizer; operators control the latency envelope by choosing the allowed locations.

The mutation commands atomically replace the manifest after validation and increment its membership generation. Nodes expose their active generation through `/health`, and `cluster-reload` lets a running node adopt a newer manifest from the path it booted with, including member add/remove changes that preserve old/new majority quorum intersection. New remote members require their verifier material to be pre-provisioned with `--peer-signing-key id=key` before reload, and removed nodes should be stopped rather than reloaded from a manifest that no longer contains their ID. Reload rejects manifests older than the node's active generation and rejects member-set jumps whose old/new majorities can be disjoint. Peer-only replication RPCs carry the sender's manifest generation and receivers reject stale/future generation traffic, so rolling reloads are generation-fenced; the rollout sequence is still operator-coordinated.
`cluster-status` reads the manifest, probes each member's `/health` and `/ready` endpoints, and reports reachability, readiness quorum, and whether every reachable node is running the manifest generation. `cluster-doctor` prints the same report and exits non-zero unless the cluster has reachable and ready quorum with every manifest member on the current generation.
`admin-snapshot` is an authenticated online maintenance command that forces a running node to write its current durable snapshot and compact command/recorder logs when `--data-dir` is enabled.
See `docs/runbooks/operations.md` for the current operator workflow covering startup, health checks, reloads, key rotation, snapshots, backup/restore, and recovery checks.

Lease-guarded writes require the current replicated lease holder and epoch to match the supplied guard. A failed lease guard does not mutate the target key and fails the surrounding transaction when used through `txn`.

With `--data-dir`, each node writes checksummed JSONL command and recorder logs, periodically writes an atomic checksummed node snapshot, compacts applied command and recorder log entries after successful snapshots, and restores from snapshot plus any remaining log tail on restart. Older raw JSON records are still accepted during replay for local upgrade compatibility.
`backup-data` and `restore-data` are offline local maintenance commands for durable node files. Backups validate the source data by replaying the checksummed node state, copy only known node data files, and write a checked manifest with replay cursors. Restore refuses to overwrite existing node files unless `--force` is supplied, validates the manifest file list, restores files atomically, and replays the restored state before reporting success.

## Production Roadmap

Each milestone must update `docs/implementation-log.md`, pass `cargo fmt --check`, `cargo test`, `scripts/live-test.sh`, run `autoreview`, and land in a commit before the next milestone starts.

P1. Production QuePaxa priorities and hedging scheduler.
P2. Adaptive leader and hedging optimization.
P3. Durable replicated log catch-up, anti-entropy, pipelining, and automatic batching.
P4. Snapshots, compaction, log garbage collection, and recovery hardening.
P5. Transactional KV, lease API hardening, and serializability tests.
P6. Membership reconfiguration, bootstrap/join/remove flows, and placement hooks.
P7. Production identity, TLS/mTLS, authorization, transport limits, and key rotation.
P8. Metrics, tracing, readiness, admin tooling, backup/restore, and operational runbooks.
P9. Higher-level protocol model, expanded simulation/property tests, and production verification report.
