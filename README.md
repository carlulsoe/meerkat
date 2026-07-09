# Meerkat

An experimental Rust implementation path for a Meerkat-like control-plane store built on a QuePaxa-inspired consensus core.

The repo starts with the paper model in memory:

- `quepaxa-core`: proposal types, interval summary register, recorders, and a deterministic one-slot proposer.
- `meerkat-log`: a slot-ordered decided log over the in-memory core.
- `meerkat-kv`: a compact key-value and lease state machine applied from log entries.
- `meerkat-node`: a runnable HTTP node and CLI client with quorum recorder RPCs, client commands, stale reads, and optional local durability.

This is intentionally not a production database. The first goal is still protocol comprehension and deterministic tests, but the current slice already includes a runnable networking layer and durable local replay. Reconfiguration, snapshots/compaction, and operational hardening still come later.

## Current Slice

The implemented core follows the concrete QuePaxa shape from the paper:

- recorders expose an interval summary register operation: `record(step, proposal) -> (step, first_current, aggregate_prior)`.
- proposers drive four logical phases per round, starting at step `4`.
- a designated leader can decide on the phase-0 fast path when all quorum replies first saw the leader's maximum-priority proposal.
- otherwise the proposer spreads and gathers the best observed proposal and decides in phase 2 when its working proposal equals the best prior-step aggregate.
- the HTTP node fans recorder RPCs out concurrently and accepts the first valid quorum, so configured peer order does not put a slow earlier peer on the critical path.
- client writes are wrapped in replicated request IDs; retrying or hedging the same request ID returns the original state-machine result without reapplying side effects.
- clients can pass multiple `--node` values to hedge a write through several replicas. This is intentionally paired with request IDs so duplicate proposals are safe.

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
target/debug/meerkat-node get --node http://127.0.0.1:7202 alpha
target/debug/meerkat-node cas --node http://127.0.0.1:7203 alpha --expected one two
target/debug/meerkat-node lease-acquire --node http://127.0.0.1:7202 writer node-a 1
target/debug/meerkat-node stale-get --node http://127.0.0.1:7201 alpha
```

`--cluster-token` authenticates peer-only recorder and apply RPCs. `--client-token` authenticates client commands and stale reads. Keep them distinct.
Peer URLs must use HTTPS unless they are loopback HTTP URLs for local development.
Token comparison is constant-time, but the token scheme is still a development mechanism rather than full production identity.

With `--data-dir`, each node writes JSONL command and recorder logs and replays them on restart.

## Next Work

- Add randomized/property-test generation on top of `quepaxa-sim`.
- Extend the formal verification plan in `docs/verification/formal-verification.md`; current Kani harnesses run through `scripts/verify-formal.sh`.
- Add snapshots/compaction for long-running nodes.
- Add membership reconfiguration.
- Add production identity, TLS provisioning, transport hardening, and observability.
