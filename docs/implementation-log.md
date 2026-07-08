# Implementation Log

## 2026-07-08 - Milestone 1: Runnable 3-node MVP

Scope:

- Created the Cargo workspace and initial crate boundaries.
- Implemented `quepaxa-core` with protocol types, interval summary registers, recorders, deterministic priorities, and an in-memory one-slot proposer.
- Implemented `meerkat-log` as a slot-ordered log wrapper.
- Implemented `meerkat-kv` with linearized `get`, `put`, `cas`, lease acquire, lease release, and explicitly stale local reads.
- Implemented `meerkat-node` as a runnable HTTP node and CLI client using Axum, Tokio, Clap, and Reqwest.
- Added JSON protocol serialization for proposals, recorder replies, KV commands, and client responses.
- Added an automated 3-node live-test script.
- Added separate peer and client token checks for internal recorder/apply RPCs and client command/stale-read APIs.
- Hardened quorum accounting, fast-path unanimity, lease fencing epochs, and out-of-order application results based on autoreview findings.

Proof:

- `cargo fmt --check`
- `cargo test`
- `scripts/live-test.sh`
  - starts three nodes with node `1` as leader
  - writes through node `1`
  - performs a linearized read through node `2`
  - performs CAS through node `3`
  - verifies stale local reads on all three nodes
  - verifies stale-read URL encoding with a key containing `/`
  - verifies lease conflict behavior
  - stops node `2` and verifies node `3` can still commit with a majority

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`
- Accepted and fixed earlier findings:
  - Axum route syntax / version alignment.
  - Quorum collection skipping failed peers.
  - Peer-only `/apply` and `/record` authentication.
  - Duplicate peer IDs and mismatched recorder replies.
  - Out-of-order application result handling.
  - Fast-path unanimity.
  - Stale-read key encoding.
  - Lease epoch monotonicity and epoch-qualified releases.
  - Empty token rejection.
  - Core liveness accounting for unknown crashed IDs.

Commit:

- Pending until this log update is committed.

## 2026-07-08 - Milestone 2: Deterministic QuePaxa Simulator

Scope:

- Added `quepaxa-sim` to the workspace.
- Implemented `SimCluster` over in-memory `Recorder` instances.
- Implemented `SimProposer`, a phase-at-a-time proposer state machine that can be driven with explicit recorder delivery orders.
- Added deterministic simulation support for:
  - reordered delivery between concurrent proposers
  - dropped minority delivery
  - crashed-majority failure
- Kept simulator logic separate from the HTTP node so protocol safety scenarios can be exercised without networking.

Proof:

- `cargo fmt --check`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`
- Accepted and fixed earlier finding:
  - `drive_until_decided` now respects `ProposerConfig::step_limit`.

Commit:

- Pending until this log update is committed.
