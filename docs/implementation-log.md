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

## 2026-07-08 - Milestone 4: CLI And Documentation Polish

Scope:

- Added `meerkat-node health --node <url>`.
- Documented how to run the automated 3-node proof.
- Documented manual 3-node startup with peer/client tokens and data directories.
- Documented client commands for health, put, get, CAS, lease acquire, and stale get.
- Updated next-work notes to reflect the simulator and durable recovery work now present.

Proof:

- `cargo fmt --check`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Pending until this log update is committed.

## 2026-07-09 - Skipped-Step Prior Formal Check

Scope:

- Added a unit test showing a skipped recorder step does not feed stale prior state into phase-2 selection.
- Added a Kani harness that drives skipped `IntervalSummaryRegister` replies into `phase_two_decision` and proves the stale prior path returns `MissingProposal` instead of a decision.
- Moved the skipped-step stale-prior property from planned to current verification coverage.

Proof:

- `cargo fmt --check`
- `cargo test -p quepaxa-core`
- `scripts/verify-formal.sh`

Commit:

- Pending until this log update is committed.

## 2026-07-09 - Catch-Up Adoption Formal Check

Scope:

- Extracted the higher-step catch-up adoption rule into a helper used by `Cluster::propose`.
- Added a Kani harness proving catch-up only adopts proposals observed in a higher-step reply's `first_current`.
- Added a focused unit test for adopting a higher-step `first_current` proposal.
- Moved the catch-up property from planned to current verification coverage.

Proof:

- `cargo fmt --check`
- `cargo test -p quepaxa-core`
- `scripts/verify-formal.sh`

Commit:

- Pending until this log update is committed.

## 2026-07-09 - Phase-2 Decision Formal Check

Scope:

- Extracted the core phase-2 decision rule into a helper used by `Cluster::propose`.
- Added a Kani harness proving phase-2 only decides when the working proposal equals the quorum's best prior aggregate.
- Added a focused unit test for the non-decision case when a better prior aggregate exists.
- Moved the phase-2 property from planned to current verification coverage.

Proof:

- `cargo fmt --check`
- `cargo test -p quepaxa-core`
- `scripts/verify-formal.sh`

Commit:

- Pending until this log update is committed.

## 2026-07-09 - Verification Plan Imported From Wiki

Scope:

- Copied the personal-wiki verification plan and Rust tool notes into `docs/verification/formal-verification.md`.
- Reconciled the plan with the repo's current implementation state: existing Kani harnesses, deterministic simulator, HTTP node, durable replay, and live cluster proof.
- Added README linkage to the verification plan and `scripts/verify-formal.sh`.

Proof:

- Documentation-only change.

Commit:

- Pending until this log update is committed.

## 2026-07-08 - Milestone 3: Durable Node Recovery

Scope:

- Added optional `--data-dir` support to `meerkat-node serve`.
- Added per-node JSONL command logs for learned decided commands.
- Added per-node JSONL recorder logs for durable recorder state.
- Added startup replay from command and recorder logs to rebuild KV, lease, and recorder state.
- Added persistence regression coverage for command-log replay, pending future decisions, recorder replay, and truncated final log lines.
- Extended `scripts/live-test.sh` so every node runs with a data directory and node `1` is restarted mid-test to verify recovered stale reads.

Proof:

- `cargo fmt --check`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`
- Accepted and fixed earlier findings:
  - persisted command writes are synced and errors are surfaced before acknowledgement
  - recorder state is persisted and replayed
  - future decided slots are persisted before gaps close
  - applied slots answer recorder requests from durable applied commands
  - truncated final JSONL lines are tolerated during recovery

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
