# Meerkat

An experimental Rust implementation path for a Meerkat-like control-plane store built on a QuePaxa-inspired consensus core.

The repo starts with the paper model in memory:

- `quepaxa-core`: proposal types, interval summary register, recorders, and a deterministic one-slot proposer.
- `meerkat-log`: a slot-ordered decided log over the in-memory core.
- `meerkat-kv`: a compact key-value and lease state machine applied from log entries.
- `meerkat-node`: placeholder for a future runtime and networking layer.

This is intentionally not a production database. The first goal is protocol comprehension and deterministic tests; networking, persistence, reconfiguration, and operational hardening come later.

## Current Slice

The implemented core follows the concrete QuePaxa shape from the paper:

- recorders expose an interval summary register operation: `record(step, proposal) -> (step, first_current, aggregate_prior)`.
- proposers drive four logical phases per round, starting at step `4`.
- a designated leader can decide on the phase-0 fast path when all quorum replies first saw the leader's maximum-priority proposal.
- otherwise the proposer spreads and gathers the best observed proposal and decides in phase 2 when its working proposal equals the best prior-step aggregate.

## Next Work

- Add a real simulated scheduler with delayed, reordered, and dropped messages.
- Drive multiple proposers concurrently against the same slot.
- Add property tests for agreement, validity, and no divergent decided slot.
- Add persistence only after the in-memory protocol is easy to inspect and replay.

