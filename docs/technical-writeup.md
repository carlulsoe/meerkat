# Meerkat: A QuePaxa-Inspired Replicated Database in Rust

Meerkat is a roughly 13,000-line Rust implementation of a strongly consistent replicated database built around the QuePaxa consensus protocol. It began as an executable protocol experiment and evolved into a five-crate workspace covering consensus, deterministic simulation, replicated-log infrastructure, transactional state machines, and a runnable HTTP service.

The workspace separates responsibilities cleanly:

- `quepaxa-core` implements proposals, priorities, interval-summary recorders, and the four-phase QuePaxa proposer.
- `quepaxa-sim` exercises the real protocol transitions under deterministic message loss, duplication, reordering, crashes, recovery, and synthetic multi-region latency.
- `meerkat-log` supplies an application-neutral ordered log, state-machine driver, and multi-application host.
- `meerkat-kv` implements transactions, compare-and-swap operations, leases, lease-guarded writes, snapshots, and request-result handling.
- `meerkat-node` integrates the system as an HTTP node and CLI with quorum RPCs, batching, pipelined slots, catch-up, persistence, cluster management, TLS, authentication, metrics, and operational tooling.

In the normal path, client commands are assigned stable request IDs and may be hedged across replicas. Concurrent commands are batched, their contents are disseminated separately, and consensus operates on compact SHA-256 batch identifiers. Decisions enter a slot-ordered log; out-of-order decisions remain buffered until gaps close, ensuring the application observes one contiguous history. Replicated reads participate in that history, while `stale-get` deliberately exposes weaker local semantics.

The runtime includes several production-oriented mechanisms: randomized priorities, adaptive epoch-based leader selection, quorum-first RPC collection, independent slot pipelining, anti-entropy catch-up, checksummed logs and snapshots, compaction, generation-fenced membership changes, fault-domain-aware placement, HMAC-bound node identities, TLS/mTLS, backup and restore, readiness checks, and Prometheus metrics.

Verification is deliberately layered. Kani checks executable transitions and requires non-vacuous cover properties; the simulator explores bounded one-slot executions and generated fault schedules; model-based tests cover transactions and leases; integration tests cover ordering, idempotency, recovery, membership intersection, and live three-node behavior. `scripts/verify-all.sh` is the consolidated evidence command. These are strong local checks, but they are not an unbounded protocol proof or a real multi-region performance evaluation.

## How T3 Code Was Used

The project originated in thread `0cbc66b4-8afb-496d-9ad1-741f0ca35f77`. T3 Code first ingested Cloudflare's Meerkat article into the personal wiki, preserved the QuePaxa paper, connected both to notes about global control-plane consensus, and researched Rust verification tools. That produced the initial design direction: implement the recorder/ISR protocol core first, add a deterministic simulator before networking, then combine protocol modeling with Kani checks over executable Rust.

The Meerkat project subsequently used T3 Code as a persistent development loop:

1. Define a concrete milestone in a thread.
2. Inspect the existing repository and primary sources.
3. Implement the smallest coherent vertical slice.
4. Run formatting, unit tests, formal checks, and a live three-node test.
5. Run `autoreview`, address actionable findings, update the implementation log, and commit.
6. Start the next thread from the committed repository state.

Every Meerkat project thread contributed to that progression:

- **Rust Meerkat QuePaxa implementation:** created the runnable MVP, simulator, durable recovery, CLI, milestone log, and initial commit discipline.
- **Install Rust tools and run checks:** installed the Rust toolchain using the preferred Homebrew-first setup and established formatting/testing.
- **Set Up Rust Formal Verification:** introduced Kani and the first executable proof harnesses.
- **Review QuePaxa implementation gaps:** compared the code against the paper and Cloudflare article, saved those sources locally, and hardened divergent protocol paths.
- **Source Consistency Review:** reconciled implementation claims and terminology with the vendored sources.
- **Implement one formal verification plan:** expanded verification incrementally, concentrating on complete proof targets rather than superficial coverage.
- **Implementation Gaps vs Paper:** changed the target from an MVP to a production-ready database and drove milestones P1-P9: hedging, recovery, transactions, reconfiguration, security, operations, and verification.
- **Review codebase with Codex exec:** brought in an additional model-based review and implemented its accepted findings.
- **Codebase review and fixes:** performed a further general correctness pass.
- **Missing pieces in formal verification:** closed remaining gaps with non-vacuous Kani checks, bounded protocol exploration, generated faults, linearizable-read tests, recovery audits, unlimited production retries, pipelining, compact batches, placement, an application SDK, and global-scale simulation.
- **Repo writeup and T3Code process:** produced this retrospective from the repository and complete project-thread history.

Across those threads, the workflow produced 53 focused commits in about two days. The most useful aspect of T3 Code was continuity: source research, implementation decisions, test evidence, review findings, and milestone status stayed attached to the project while each thread remained narrow enough to audit. The implementation log and Git history became the durable handoff when a server restart orphaned one long-running turn, allowing work to resume from repository state rather than conversational memory.
