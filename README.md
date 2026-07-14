# Meerkat

Meerkat is a Rust implementation of a strongly consistent replicated database built around the [QuePaxa consensus protocol](docs/sources/quepaxa.pdf). It combines a leader fast path with randomized asynchronous fallback, allowing any replica to propose without relying on timeout-driven leader changes for correctness.

This repository goes beyond a protocol sketch. It contains a runnable HTTP cluster, transactional key-value and lease state machines, durable recovery, membership management, secure peer communication, deterministic fault simulation, and layered formal and integration verification.

> [!IMPORTANT]
> Meerkat has substantial local correctness evidence, but it is still an independent experimental implementation. It has not been validated by a sustained production deployment or real multi-region benchmark, and it does not claim to be Cloudflare's internal Meerkat implementation.

## Architecture

The project is organized as a five-crate Rust workspace:

| Crate | Responsibility |
| --- | --- |
| `quepaxa-core` | QuePaxa proposals, priorities, interval-summary recorders, and proposer transitions |
| `quepaxa-sim` | Deterministic protocol simulation, generated fault schedules, and synthetic global evaluation |
| `meerkat-log` | Application-neutral decided log, ordered state-machine driver, and multi-application host |
| `meerkat-kv` | Transactional key-value operations, compare-and-swap, leases, and the KV application adapter |
| `meerkat-node` | HTTP server, CLI, quorum transport, persistence, catch-up, cluster administration, and observability |

A client command follows this path:

1. The client assigns a stable request ID and may hedge the command across replicas.
2. Concurrent commands are coalesced into a batch.
3. Batch contents are disseminated to a quorum and identified by SHA-256; consensus carries only the compact identifier.
4. A proposer runs the QuePaxa phases against recorder quorums and returns as soon as a valid quorum is available.
5. The decided batch enters the slot-ordered replicated log.
6. Replicas buffer decisions received out of order and apply only the contiguous prefix.
7. The selected application state machine executes each command exactly once within the retained request-ID window.

Replicated `get` operations are ordered through the same log and observe prior decided writes. `stale-get` is the explicitly weaker local-only read API.

## Implemented Capabilities

### Consensus and replication

- Four-phase QuePaxa proposer with designated-leader fast path and randomized fallback priorities
- First-valid-quorum RPC collection, independent of configured peer order
- Client and server-side hedging with adaptive epoch-based proposer selection
- Automatic command batching and up to eight pipelined consensus slots
- Compact batch identifiers with separate authenticated content dissemination and fetch
- Periodic and pre-proposal anti-entropy catch-up
- No small fixed retry or wall-clock cutoff in production consensus paths
- Stable request IDs for safe retries and hedged duplicate proposals

### State machines and durability

- Application-neutral replicated-log SDK and named multi-application host
- Atomic key-value transactions and compare-and-swap operations
- Replicated leases and lease-guarded writes
- Checksummed command and recorder logs
- Atomic checksummed snapshots, replay, and post-snapshot compaction
- Crash recovery across snapshot-install and log-compaction boundaries
- Offline validated backup and restore

### Cluster operations and security

- Static cluster manifests and generation-fenced runtime reloads
- Membership changes guarded by old/new quorum intersection
- Deterministic fault-domain-aware replica placement
- Authenticated administration, health, readiness, and cluster-doctor commands
- HMAC-SHA256 peer identity binding with replay protection and key rotation
- Optional TLS listeners and peer/client mTLS
- Configurable request-body limits
- Prometheus-format metrics and request tracing

## Quick Start

### Prerequisites

- A current stable Rust toolchain
- `cargo-kani` for the formal-verification suite
- `curl`, `jq`, and OpenSSL-compatible TLS tooling for the live scripts

Build and run the standard local checks:

```bash
cargo build
cargo test
scripts/live-test.sh
```

Run the complete repository evidence gate:

```bash
scripts/verify-all.sh
```

This checks formatting, unit and documentation tests, Kani proof harnesses and cover properties, the durable three-node workflow, and deterministic global evaluation.

## Run a Local Cluster

### Visual demo dashboard

Launch the interactive five-node consensus demo:

```bash
scripts/demo.sh
```

Then open `http://127.0.0.1:8088`. The dashboard controls real Meerkat
processes on ports 7301–7305 and includes a guided multi-failure, quorum-loss,
and recovery story.
Stopping the dashboard also stops its cluster; demo data is retained locally
so restarted replicas can demonstrate durable catch-up.

Create a three-node manifest:

```bash
mkdir -p .data
cat > .data/cluster.json <<'JSON'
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
```

Set development credentials:

```bash
export MEERKAT_CLIENT_TOKEN=client-dev
export NODE1_KEY=node-1-dev-key
export NODE2_KEY=node-2-dev-key
export NODE3_KEY=node-3-dev-key
```

Start each node in a separate terminal:

```bash
target/debug/meerkat-node serve --id 1 --bind 127.0.0.1:7201 \
  --cluster-token cluster-dev --client-token "$MEERKAT_CLIENT_TOKEN" \
  --data-dir .data/node1 --node-signing-key "$NODE1_KEY" \
  --peer-signing-key "2=$NODE2_KEY" --peer-signing-key "3=$NODE3_KEY" \
  --cluster-config .data/cluster.json
```

```bash
target/debug/meerkat-node serve --id 2 --bind 127.0.0.1:7202 \
  --cluster-token cluster-dev --client-token "$MEERKAT_CLIENT_TOKEN" \
  --data-dir .data/node2 --node-signing-key "$NODE2_KEY" \
  --peer-signing-key "1=$NODE1_KEY" --peer-signing-key "3=$NODE3_KEY" \
  --cluster-config .data/cluster.json
```

```bash
target/debug/meerkat-node serve --id 3 --bind 127.0.0.1:7203 \
  --cluster-token cluster-dev --client-token "$MEERKAT_CLIENT_TOKEN" \
  --data-dir .data/node3 --node-signing-key "$NODE3_KEY" \
  --peer-signing-key "1=$NODE1_KEY" --peer-signing-key "2=$NODE2_KEY" \
  --cluster-config .data/cluster.json
```

Exercise the cluster:

```bash
target/debug/meerkat-node health --node http://127.0.0.1:7201
target/debug/meerkat-node put --node http://127.0.0.1:7201 alpha one
target/debug/meerkat-node get --node http://127.0.0.1:7202 alpha
target/debug/meerkat-node cas --node http://127.0.0.1:7203 alpha --expected one two
target/debug/meerkat-node batch-put --node http://127.0.0.1:7201 beta=two gamma=three
target/debug/meerkat-node txn --node http://127.0.0.1:7201 cas:alpha:two=four put:delta=five
target/debug/meerkat-node lease-acquire --node http://127.0.0.1:7202 writer node-a 1
target/debug/meerkat-node lease-put --node http://127.0.0.1:7202 writer node-a 1 guarded value
target/debug/meerkat-node ready --node http://127.0.0.1:7201
target/debug/meerkat-node metrics --node http://127.0.0.1:7201
```

Run `target/debug/meerkat-node --help` or the help for an individual subcommand for the complete CLI reference.

## Cluster Administration

The CLI includes manifest and operational workflows:

```bash
target/debug/meerkat-node cluster-show --cluster-config .data/cluster.json
target/debug/meerkat-node cluster-status --cluster-config .data/cluster.json
target/debug/meerkat-node cluster-doctor --cluster-config .data/cluster.json
target/debug/meerkat-node cluster-join --cluster-config .data/cluster.json \
  --id 4 --url https://node4.internal:7204 --region us-east --zone us-east-1a
target/debug/meerkat-node cluster-remove --cluster-config .data/cluster.json --id 4
target/debug/meerkat-node cluster-set-leader --cluster-config .data/cluster.json --leader 2
target/debug/meerkat-node cluster-reload --node http://127.0.0.1:7201 \
  --cluster-token cluster-dev
target/debug/meerkat-node admin-snapshot --node http://127.0.0.1:7201 \
  --cluster-token cluster-dev
```

`cluster-plan-placement` can produce an odd replica set from an operator-approved location manifest. It prefers unused zones and regions and rejects a plan that loses quorum after the loss of any selected zone. This is deterministic fault-domain placement, not a live latency optimizer.

See [the operations runbook](docs/runbooks/operations.md) for TLS, key rotation, snapshots, backup and restore, membership rollout, recovery, and observability procedures.

## Verification

Meerkat uses multiple complementary verification layers:

- **Executable bounded proofs:** Kani harnesses exercise production transitions and require their target branches to be reachable.
- **Protocol exploration:** a bounded one-slot model checks agreement, validity, catch-up, quorum loss, and two-proposer convergence.
- **Generated schedules:** deterministic scenarios inject duplication, delay, loss, reordering, crashes, and recovery.
- **State-machine models:** serial reference models cover KV operations, transactions, leases, and request IDs.
- **Integration tests:** ordered application, replicated reads, recovery, reconfiguration, slow minorities, batching, and pipelining use production paths.
- **Live testing:** a durable three-node process test covers replication, restart, catch-up, and client operations.

The evidence is intentionally scoped. Bounded model checking is not an unbounded proof, generated schedules do not cover every execution, and the five-region latency report is synthetic rather than a WAN measurement.

Useful entry points:

- [Formal-verification design and harness inventory](docs/verification/formal-verification.md)
- [Claim-to-evidence audit](docs/verification/claim-evidence.md)
- [Global simulation report](docs/evaluation/global-simulation.md)
- [`scripts/verify-all.sh`](scripts/verify-all.sh)

## Development History

The repository was developed through T3 Code as a sequence of narrow, evidence-gated milestones. Work began by preserving Cloudflare's Meerkat article and the QuePaxa paper, extracting the protocol structure, and researching Rust verification tools. Subsequent threads implemented one coherent slice at a time, followed by formatting, tests, a live three-node run, `autoreview`, an implementation-log update, and a commit.

This process produced the initial protocol implementation and simulator, then progressively added durability, formal checks, hedging, catch-up, batching, snapshots, transactions, leases, reconfiguration, transport security, operations, deeper fault exploration, pipelining, compact batch dissemination, placement, and the application-neutral SDK.

For the architecture narrative and complete T3 Code thread chronology, read [the technical writeup](docs/technical-writeup.md). The detailed milestone ledger and command evidence are in [the implementation log](docs/implementation-log.md).

## Project Status and Boundaries

The local implementation ledger is complete for the repository's stated feature and verification scope. The remaining evidence is environmental:

- sustained release-build workloads and resource measurements;
- deployment across real regions and independent fault domains;
- operator-coordinated failure and recovery exercises;
- real WAN latency and throughput measurements; and
- independent review of the protocol reasoning and implementation.

Until that evidence exists, the project should be described as a production-oriented experimental implementation, not as a proven production database.

## Sources

- [QuePaxa paper](docs/sources/quepaxa.pdf)
- [Preserved Cloudflare Meerkat introduction](docs/sources/cloudflare-meerkat-introduction.html)
- [Source notes](docs/sources/README.md)

## License

The workspace is licensed under MIT or Apache-2.0, as declared in `Cargo.toml`.
