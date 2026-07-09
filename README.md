# Meerkat

A Rust implementation path for a production-ready, Meerkat-style replicated database built on the full QuePaxa consensus protocol.

The repository is intentionally starting from a small runnable slice, but the target boundary is the complete database system described by the QuePaxa paper and the Cloudflare Meerkat introduction:

- `quepaxa-core`: proposal types, interval summary register, recorders, and a deterministic one-slot proposer.
- `meerkat-log`: a slot-ordered decided log over the in-memory core.
- `meerkat-kv`: a compact key-value and lease state machine applied from log entries.
- `meerkat-node`: a runnable HTTP node and CLI client with quorum recorder RPCs, client commands, stale reads, and optional local durability.

Production readiness means the implementation must support the full QuePaxa protocol shape, a durable replicated log, transactional KV and leases, automated catch-up, snapshots and compaction, membership reconfiguration, cluster/bootstrap operations, placement-aware deployment, production identity and TLS, observability, operational recovery procedures, and layered verification. Progress toward that boundary is tracked in `docs/implementation-log.md`.

## Current Slice

The implemented core follows the concrete QuePaxa shape from the paper:

- recorders expose an interval summary register operation: `record(step, proposal) -> (step, first_current, aggregate_prior)`.
- proposers drive four logical phases per round, starting at step `4`.
- a designated leader can decide on the phase-0 fast path when all quorum replies first saw the leader's maximum-priority proposal.
- otherwise the proposer spreads and gathers the best observed proposal and decides in phase 2 when its working proposal equals the best prior-step aggregate.
- runtime non-leader phase-0 priorities are drawn from OS randomness; deterministic priorities remain for tests and simulations.
- the HTTP node fans recorder RPCs out concurrently and accepts the first valid quorum, so configured peer order does not put a slow earlier peer on the critical path.
- client writes are wrapped in replicated request IDs; retrying or hedging the same request ID returns the original state-machine result without reapplying side effects.
- client and server-side hedging use a 25ms delayed-activation schedule by default. `--hedge-delay-ms` changes the delay, and `--hedge-delay-ms 0` activates all hedges at once. A node that receives `/command` starts from leader, local, then configured-peer order through a peer-only `/command/local` endpoint, then adapts later schedules from observed proposer latency and failures. This is intentionally paired with request IDs so duplicate proposals are safe.
- nodes expose peer-only decided-log batches through `/decisions/{from}` and perform best-effort catch-up from peers before proposing, allowing a restarted node to pull missed applied or pending decisions.

## Run A Local Cluster

Build and run the automated proof:

```bash
scripts/live-test.sh
```

Start three nodes manually:

```bash
export MEERKAT_CLIENT_TOKEN=client-dev

target/debug/meerkat-node serve --id 1 --bind 127.0.0.1:7201 --leader 1 \
  --cluster-token cluster-dev --client-token "$MEERKAT_CLIENT_TOKEN" --data-dir .data/node1 \
  --peer 1=http://127.0.0.1:7201 --peer 2=http://127.0.0.1:7202 --peer 3=http://127.0.0.1:7203

target/debug/meerkat-node serve --id 2 --bind 127.0.0.1:7202 --leader 1 \
  --cluster-token cluster-dev --client-token "$MEERKAT_CLIENT_TOKEN" --data-dir .data/node2 \
  --peer 1=http://127.0.0.1:7201 --peer 2=http://127.0.0.1:7202 --peer 3=http://127.0.0.1:7203

target/debug/meerkat-node serve --id 3 --bind 127.0.0.1:7203 --leader 1 \
  --cluster-token cluster-dev --client-token "$MEERKAT_CLIENT_TOKEN" --data-dir .data/node3 \
  --peer 1=http://127.0.0.1:7201 --peer 2=http://127.0.0.1:7202 --peer 3=http://127.0.0.1:7203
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
```

`--cluster-token` authenticates peer-only recorder, apply, local-command, and decision catch-up RPCs. `--client-token` authenticates client commands and stale reads. Keep them distinct.
Peer URLs must use HTTPS unless they are loopback HTTP URLs for local development.
Token comparison is constant-time, but the token scheme is still a development mechanism rather than full production identity.

Lease-guarded writes require the current replicated lease holder and epoch to match the supplied guard. A failed lease guard does not mutate the target key and fails the surrounding transaction when used through `txn`.

With `--data-dir`, each node writes checksummed JSONL command and recorder logs, periodically writes an atomic checksummed node snapshot, compacts the command log after successful snapshots, and restores from snapshot plus any remaining log tail on restart. Older raw JSON records are still accepted during replay for local upgrade compatibility.

## Production Roadmap

Each milestone must update `docs/implementation-log.md`, pass `cargo fmt --check`, `cargo test`, `scripts/live-test.sh`, run `autoreview`, and land in a commit before the next milestone starts.

P1. Protocol completeness: replace deterministic placeholder priorities with production randomness, implement proposer hedging schedules, and add adaptive leader/hedging optimization.
P2. Replicated log service: add background catch-up, anti-entropy, durable learned-decision exchange, pipelining, automatic batching, and lag-aware reads.
P3. Storage lifecycle: add snapshots, compaction, log garbage collection, crash-recovery invariants, and corruption handling.
P4. Application layer: extend KV and leases into a transactional, serializable application with explicit API contracts and compatibility tests.
P5. Cluster operations: add membership reconfiguration, bootstrap/join/remove workflows, placement policy hooks, and rolling upgrade rules.
P6. Production security and transport: add real node identity, TLS/mTLS provisioning, key rotation, authorization boundaries, and hardened request limits.
P7. Observability and operations: add metrics, tracing, health/readiness semantics, admin tooling, backups, restore drills, and failure-mode runbooks.
P8. Verification and validation: extend deterministic simulation, property tests, Kani harnesses, and a higher-level protocol model so safety and recovery properties are checked before production release.
