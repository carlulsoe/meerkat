# Implementation Log

## Production Completion Ledger

Goal:

- Build a production-ready database implementing the full QuePaxa protocol and a Meerkat-style replicated service: randomized asynchronous consensus, fast-path leadership, hedging, adaptive scheduling, durable replicated log catch-up, transactional KV and leases, snapshots/compaction, reconfiguration, cluster management, placement, production identity/TLS, observability, tests, and layered verification.

Milestone gate:

- Every milestone must update this log, pass `cargo fmt --check`, `cargo test`, `scripts/live-test.sh`, run `autoreview`, and be committed before the next milestone starts.

Status:

- [x] P0: Replace the MVP boundary with the production target and create this completion ledger.
- [x] P1: Production QuePaxa priorities and hedging scheduler.
  - [x] P1a: Runtime OS-backed priorities and explicit client hedge-delay scheduling.
  - [x] P1b: Server-side hedged proposer activation.
- [x] P2: Adaptive leader and hedging optimization.
  - [x] P2a: In-memory adaptive server-side hedge ordering from observed proposer outcomes.
- [x] P3: Durable replicated log catch-up, anti-entropy, pipelining, and automatic batching.
  - [x] P3a: Peer-only decided-log catch-up batches and on-proposal catch-up.
  - [x] P3b: Background anti-entropy catch-up loop.
  - [x] P3c: Bounded automatic client-command batching.
- [x] P4: Snapshots, compaction, log garbage collection, and recovery hardening.
  - [x] P4a: Durable node snapshots and command-log compaction after snapshot install.
  - [x] P4b: Checksummed durable snapshots and log frames with corruption detection.
  - [x] P4c: Recorder-log garbage collection after snapshots.
- [x] P5: Transactional KV, lease API hardening, and serializability tests.
  - [x] P5a: Atomic KV transactions with CAS-guarded rollback semantics.
  - [x] P5b: Lease inspection and lease-guarded KV writes with rollback semantics.
  - [x] P5c: Model-based serializability coverage for KV, leases, transactions, and request IDs.
  - [x] P5d: Application-neutral replicated state-machine SDK and multi-application host with KV adapter.
- [x] P6: Membership reconfiguration, bootstrap/join/remove flows, and automatic placement.
  - [x] P6a: Static cluster manifest bootstrap with placement metadata.
  - [x] P6b: Validated manifest join/remove/leader workflows with atomic persistence.
  - [x] P6c: Manifest membership generations exposed at runtime.
  - [x] P6d: Admin runtime manifest reload with generation guard.
  - [x] P6e: Runtime member-set manifest adoption with pre-provisioned peer identity.
  - [x] P6f: Generation-fenced peer replication RPCs.
  - [x] P6g: Automatic fault-domain-aware placement from developer-allowed locations.
- [x] P7: Production identity, TLS/mTLS, authorization, transport limits, and key rotation.
  - [x] P7a: Configured node identity binding for peer-only RPCs.
  - [x] P7b: HMAC-signed peer RPCs with timestamp replay window.
  - [x] P7c: Peer signing key rotation keyrings.
  - [x] P7d: Configurable HTTP request body limits.
  - [x] P7e: Optional HTTPS listener TLS.
  - [x] P7f: Configurable peer/client mTLS.
- [x] P8: Metrics, tracing, readiness, admin tooling, backup/restore, and operational runbooks.
  - [x] P8a: Readiness and Prometheus-style metrics endpoints.
  - [x] P8b: Offline durable node backup and restore tooling.
  - [x] P8c: Authenticated online snapshot administration.
  - [x] P8d: Manifest-based cluster status checks.
  - [x] P8e: Operational doctor command and runbook.
  - [x] P8f: Request tracing documentation and observability closeout.
- [x] P9: Higher-level protocol model, expanded simulation/property tests, and production verification report.
  - [x] P9a: Bounded one-slot model and generated deterministic fault schedules.
  - [x] P9b: Reproducible scale/fault evaluation through 50 replicas and explicit five-region latency model.
  - [x] P9c: Final claim-to-evidence reconciliation report.

## 2026-07-10 - FV1: Non-Vacuous Kani Proofs And Shared KV Transitions

Scope:

- Added explicit reachability obligations for the core fast path, phase two, catch-up, quorum availability, simulator quorum schedules, and KV acceptance/rejection paths.
- Made unsatisfied Kani cover properties fail `scripts/verify-formal.sh`.
- Replaced proof-only KV/CAS and lease behavior with generic transition functions shared by the production state machine and Kani harnesses.
- Expanded symbolic inputs so both successful and rejected protocol branches are reachable.
- Documented the non-vacuity gate and the requirement that executable proofs exercise production transitions.

Proof:

- `cargo fmt --all`
- `cargo fmt --check`
- `cargo fmt --check`
- `cargo test -p meerkat-kv -p quepaxa-core -p quepaxa-sim`
- `cargo test` (workspace: 103 unit tests and all doc tests passed)
- `scripts/live-test.sh` (three-node live test passed)
- `cargo kani -p meerkat-kv --harness lease_guarded_write_requires_matching_holder_and_epoch` (39 checks, 2/2 cover properties, successful)
- `scripts/verify-formal.sh` (all harnesses successful; every reported cover property satisfied)

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported` (`patch is correct`, confidence `0.84`).

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-10 - FV2: Bounded One-Slot Protocol Model

Scope:

- Added an exhaustive eight-transition model over the production recorder and simulator proposer transitions rather than a shadow protocol implementation.
- Explored two concurrent values, distinct intersecting majorities, healthy delivery, minority loss, and majority loss.
- Checked agreement, proposed-value validity, per-proposer/slot integrity, and every reached intermediate state.
- Required reachable fast-path decisions, phase-2 decisions, higher-step catch-up, two-proposer agreement, and lost-quorum behavior so the bounded exploration cannot pass without exercising its target behaviors.
- Documented the model scope, symmetry reductions, evidence, and bounded-proof limitation.

Proof:

- `cargo fmt --all`
- `cargo fmt --check`
- `cargo test -p quepaxa-sim bounded_one_slot_model_checks_safety_catch_up_and_faults -- --nocapture`
- `cargo test` (workspace: 104 unit tests and all doc tests passed)
- `scripts/verify-formal.sh` (all harnesses successful; every reported cover property satisfied)
- `scripts/live-test.sh` (three-node live test passed)

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported` (`patch is correct`, confidence `0.86`).

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-10 - FV3: Deterministic Generated Fault Schedules

Scope:

- Added a cloneable record-message type and separate simulator delivery boundary so exact requests can be delayed, duplicated, dropped, reordered, or delivered around recorder crashes.
- Added 256 deterministic generated schedules with 24 fault actions per seed across two concurrent proposers.
- Mixed reordered/partial recipient lists, delayed stale messages, exact duplicates, minority and majority crash masks, and recovery transitions.
- Checked proposed-value validity and agreement during each schedule, then healed all faults and required both proposers to converge within the protocol step bound.
- Added focused coverage proving duplicate delivery is idempotent and simulated crash/recovery retains recorder state.
- Documented schedule scope, reproducible failure seeds, convergence requirements, and bounded-testing limitations.

Proof:

- `cargo fmt --all`
- `cargo fmt --check`
- `cargo test -p quepaxa-sim` (7 tests passed)
- `cargo test` (workspace: 106 unit tests and all doc tests passed)
- `scripts/verify-formal.sh` (all harnesses successful; every reported cover property satisfied)
- `scripts/live-test.sh` (three-node live test passed)

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported` (`patch is correct`, confidence `0.86`).

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-10 - FV4: Ordered Application, Idempotency, And Linearizable Reads

Scope:

- Exercised the production node apply path with every permutation of a three-slot write/write/read history and required identical in-order state and read results.
- Verified that future decisions remain pending until gaps close and that the apply cursor drains the entire contiguous prefix.
- Added node/log integration coverage proving a repeated request ID in a later slot returns its original CAS result without repeating the write inside the documented retention window.
- Added a read-gap test proving a replicated read waiter cannot return before an earlier missing write applies, then observes that write after the gap closes.
- Added a client-path test proving a completed write precedes a subsequent replicated `get` slot and is visible to that read.
- Documented the linearizable replicated-read path, explicitly weaker `stale-get` path, and bounded request-ID retention contract.

Proof:

- `cargo fmt --all`
- `cargo fmt --check`
- `cargo test -p meerkat-node --lib -- --nocapture` (69 tests passed)
- `cargo test` (workspace: 110 unit tests and all doc tests passed)
- `scripts/verify-formal.sh` (all harnesses successful; every reported cover property satisfied)
- `scripts/live-test.sh` (three-node live test passed)

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported` (`patch is correct`, confidence `0.89`).

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-10 - FV5: Crash-Safe Snapshot Replay And Reconfiguration Audit

Scope:

- Fixed recovery after a crash between atomic snapshot installation and command/recorder log compaction by using the snapshot `next_apply` cursor as a fixed replay floor.
- Prevented obsolete pre-snapshot command entries from failing recovery after their applied results have been pruned.
- Prevented obsolete recorder entries from being resurrected while preserving all post-snapshot recorder state.
- Added a regression recreating the exact pre-compaction crash state with more applied slots than the retained history window, an uncompacted full command log, and mixed old/future recorder entries.
- Exhaustively compared the runtime reconfiguration predicate with concrete old/new majority-quorum intersection for all 961 non-empty membership-set pairs over five nodes.
- Documented durable-write, snapshot/compaction, recovery, generation-fencing, and reconfiguration evidence and boundaries.

Proof:

- `cargo fmt --all`
- `cargo fmt --check`
- `cargo test -p meerkat-node recovery_after_snapshot_install_before_log_compaction_skips_obsolete_entries -- --nocapture`
- `cargo test -p meerkat-node reload_quorum_intersection_check_matches_exhaustive_quorum_pairs -- --nocapture`
- `cargo test` (workspace: 112 unit tests and all doc tests passed)
- `scripts/verify-formal.sh` (all harnesses successful; every reported cover property satisfied)
- `scripts/live-test.sh` (three-node live test passed)

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported` (`patch is correct`, confidence `0.84`).

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-10 - FV6: Majority-Driven Runtime Liveness

Scope:

- Removed the production 256-round protocol cutoff from both `quepaxa-core` defaults and the HTTP node while preserving explicit bounded simulator configurations.
- Made protocol step advancement overflow-safe.
- Removed the 64 competing-slot attempt ceiling, the 1,024 catch-up-batch ceiling, and the three-second ordered-result wait ceiling.
- Removed the default three-second total deadline from peer quorum clients and client consensus submissions; operational point queries retain bounded timeouts.
- Preserved majority responsiveness by returning on the first valid quorum and added a live slow-minority proposal regression.
- Added regressions that decide beyond the former round limit and succeed after more than the former slot-attempt limit.
- Verified runtime OS priorities exclude reserved values.
- Aborted losing hedged proposer tasks and bounded detached best-effort apply broadcasts to prevent unbounded orphan work; anti-entropy repairs missed broadcasts.
- Documented pending-under-delay semantics and external deadline/retry guidance.

Proof:

- `cargo fmt --all`
- `cargo fmt --check`
- `cargo test -p meerkat-node --lib` (75 tests passed)
- `cargo test -p meerkat-node proposer_continues_beyond_the_legacy_round_limit -- --nocapture`
- `cargo test -p meerkat-node client_command_retries_past_the_legacy_slot_attempt_limit -- --nocapture`
- `cargo test -p meerkat-node proposal_does_not_wait_for_a_non_quorum_slow_peer -- --nocapture`
- `cargo test` (workspace: 116 unit tests and all doc tests passed)
- `scripts/verify-formal.sh` (all harnesses successful; every reported cover property satisfied)
- `scripts/live-test.sh` (three-node live test passed)

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported` (`patch is correct`, confidence `0.86`).

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-10 - FV7a: Epoch-Based Adaptive Leader Exploration

Scope:

- Added fixed eight-command hedge epochs and rotated every configured replica through two complete exploration epochs before exploitation.
- Preserved configured leader/local/peer ordering as the exploration baseline.
- Reused measured proposer latency and failure penalties to select the first proposer after exploration.
- Added a signed `priority_leader` nomination to peer-local command activation so the first scheduled proposer receives the reserved phase-zero fast-path priority.
- Propagated leader nomination through local batching; any batch containing a nominated activation is proposed with leader priority.
- Added tests for stable epochs, two rotations per replica, post-exploration exploitation, and nominated-leader fast-path control.
- Documented that locally learned schedules may differ without affecting safety and that disagreement costs only fast-path efficiency.

Proof:

- `cargo fmt --all`
- `cargo test -p meerkat-node hedge_epochs -- --nocapture` (2 tests passed)
- `cargo test -p meerkat-node nominated_epoch_leader_controls_fast_path_priority -- --nocapture`
- `cargo test` (workspace: 119 unit tests and all doc tests passed)
- `scripts/verify-formal.sh` (all harnesses successful; every reported cover property satisfied)
- `scripts/live-test.sh` (three-node live test passed)

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported` (`patch is correct`, confidence `0.84`).

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-10 - FV7b: Bounded Multi-Slot Proposal Pipelining

Scope:

- Removed whole-command serialization after retaining atomic slot reservation and ordered decision application.
- Changed the client batch driver to launch each drained batch independently so later batches can enter consensus while earlier slots remain in flight.
- Added an eight-permit proposal semaphore to bound concurrent consensus instances and resource use.
- Preserved the 16-command per-slot batching cap, per-caller responses, request-ID semantics, and gap-buffered state-machine order.
- Added a deterministic regression that holds every pipeline permit, submits 17 commands, proves both batches drain before either proposal can start, then releases the pipeline and requires successful completion in exactly two slots.
- Documented the concurrency bound, unique-slot reservation, and out-of-order-decision handling.

Proof:

- `cargo fmt --all`
- `cargo fmt --check`
- `cargo test -p meerkat-node batcher_drains_later_batches_while_earlier_slots_are_in_flight -- --nocapture`
- `cargo test` (workspace: 120 unit tests and all doc tests passed)
- `scripts/verify-formal.sh` (all harnesses successful; every reported cover property satisfied)
- `scripts/live-test.sh` (three-node live test passed)

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Infrastructure disposition: the first invocation reached the Codex engine usage limit before producing a review; the identical bundle was rerun after the stated reset time.
- Final result: `autoreview clean: no accepted/actionable findings reported` (`patch is correct`, confidence `0.82`).

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-10 - FV7c: Compact Batch-ID Consensus And Fetch-On-Miss

Scope:

- Added SHA-256 `BatchId` values and a consensus-value layer that keeps ordinary commands inline while replacing automatic batch contents with compact IDs.
- Added signed, generation-fenced batch store/fetch endpoints and concurrent pre-consensus dissemination to a remote quorum.
- Required recorders missing proposed batch content to fetch it from the signed proposer, verify the requested ID, recompute the content hash, and store it before recording.
- Added peer-racing resolution when a proposer catches up to a decided batch ID absent from its local cache.
- Kept full commands in apply/catch-up durability, persisted validated batch content in snapshots, and reconstructed content while replaying command logs.
- Added backward-compatible deserialization for legacy recorder logs containing raw `Command` proposal values.
- Coupled validated batch content to each durable recorder-log ID entry before acknowledging the recorder mutation, ensuring a crash before apply/snapshot cannot orphan an ID.
- Required a proposer to resolve adopted batch IDs before re-proposal, so the next recorder can fetch the content from its immediate signed sender.
- Bounded cached batch content to active proposals, unapplied recorder references, pending decisions, and retained applied history.
- Applied compact-ID consensus to explicit request-wrapped client batches as well as automatically formed batches.
- Included batch-dissemination envelope size in peer request-budget calculations.
- Added compact-wire-size, hash-tamper, real fetch-on-miss, snapshot-recovery, and legacy-replay tests.

Proof:

- `cargo fmt --all`
- `cargo test -p meerkat-node batch_ -- --nocapture` (4 focused tests passed before the snapshot/legacy additions)
- `cargo test -p meerkat-node --lib` (84 tests passed)
- `cargo test -p meerkat-node recorder_log -- --nocapture` (2 tests passed after the review fix)
- `cargo test -p meerkat-node --lib` (85 tests passed after the review fix)
- `cargo test` (workspace: 125 unit tests and all doc tests passed before review)
- `scripts/verify-formal.sh` (all harnesses successful; every reported cover property satisfied)
- `scripts/live-test.sh` (three-node live test passed with automatic batch-ID consensus)
- Post-review rerun: `cargo test` (workspace: 126 unit tests and all doc tests passed), `scripts/verify-formal.sh` (all harnesses and covers successful), and `scripts/live-test.sh` (three-node live test passed).
- Final post-fix rerun: `cargo fmt --all -- --check`; `cargo test` (workspace: 130 unit tests and all doc tests passed); `scripts/verify-formal.sh` (6/6 harnesses successful and every cover property satisfied); `scripts/live-test.sh` (three-node live test passed, including explicit client batch-ID consensus).

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Accepted P1 finding: compact batch IDs were durable in the recorder log before their in-memory content necessarily reached apply/snapshot, so a crash could orphan a recorded ID. Fixed by writing validated content in the durable-only recorder envelope before acknowledging the mutation and added a pre-apply crash/recovery regression.
- Accepted P1 finding: an adopted batch ID could be re-proposed before the adopter fetched its content, leaving downstream recorders unable to fetch from their immediate sender. Fixed by resolving every adopted ID before re-proposal and added a signed two-node adoption regression.
- Accepted P2 finding: validated batch content had no pruning path and could grow without bound. Fixed by retaining only active, unapplied-recorder, pending-decision, and bounded applied-history references and added a cache-bound regression.
- Accepted P1 finding: pre-FV7c snapshots decode without a batch cache even when retained history contains batches, so an upgraded node could synthesize IDs it could not serve. Fixed by validating and rebuilding the cache from retained applied/pending commands during startup and snapshot installation, with a legacy-snapshot regression.
- Final result: `autoreview clean: no accepted/actionable findings reported` (`patch is correct`, confidence `0.82`).

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-10 - FV8a: Automatic Fault-Domain-Aware Placement

Scope:

- Replaced placement metadata's future-hook status with a deterministic planner over developer/operator-approved locations.
- Required explicit region and zone labels and odd `2f+1` replica counts.
- Preferred unused zones, unused regions, and then the least represented fault domains with stable node-ID tie-breaking.
- Computed quorum, replica-fault tolerance, region/zone diversity, and single-domain-loss survivability for every result.
- Rejected plans that cannot retain quorum after any single selected-zone loss.
- Added `cluster-plan-placement` to write a generation-zero boot manifest without overwriting existing output unless `--force` is explicit.
- Documented the deliberate boundary between automatic fault-domain placement and non-claimed live latency optimization.
- Replaced an unrelated fixed 40ms pipeline-test sleep exposed by the full gate with a bounded state-based wait; the regression then passed five consecutive focused runs.

Proof:

- `cargo fmt --all -- --check`
- `cargo test -p meerkat-node placement -- --nocapture` (4 focused tests passed before alias hardening)
- `cargo test -p meerkat-node placement_output_cannot_alias_its_allowed_location_input -- --nocapture`
- `cargo test -p meerkat-node batcher_drains_later_batches_while_earlier_slots_are_in_flight -- --nocapture` (5 consecutive runs passed)
- `cargo test` (workspace: 134 unit tests and all doc tests passed)
- `scripts/verify-formal.sh` (6/6 harnesses successful; every cover property satisfied)
- `scripts/live-test.sh` (three-node live test passed)

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Accepted P2 finding: `--force` compared raw path spellings and could overwrite the allowed-location input through an equivalent or symlinked output path. Fixed by comparing canonical filesystem identities (or a canonical parent plus filename for new output) and added alias regressions.
- Final result: `autoreview clean: no accepted/actionable findings reported` (`patch is correct`, confidence `0.86`).

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-10 - FV8b: Application-Neutral Replicated State Machines

Scope:

- Added a generic `StateMachine` contract and `ReplicatedStateMachine` driver that applies only consensus-decided event values.
- Added serializable opaque `ApplicationEvent` and deterministic `ApplicationSnapshot` envelopes.
- Added a cloneable named `ApplicationHost` that routes multiple application types, rejects empty/duplicate/unknown names, and uses copy-on-write application dispatch so failed events cannot partially mutate state.
- Made multi-application restore atomic by validating exact application sets and restoring into a cloned host before commit.
- Implemented the state-machine contract for `KvState`, refactored `KvStore` through the generic driver, and added a JSON `KvApplication` command/result/snapshot adapter.
- Exercised two isolated KV applications through one replicated arbitrary-event log and restored their hosted snapshots.
- Documented that the SDK is application-neutral while the shipped HTTP/CLI surface remains the built-in KV adapter rather than a dynamic code loader.

Proof:

- `cargo fmt --all -- --check`
- `cargo test -p meerkat-log -p meerkat-kv` (18 focused unit tests passed)
- `cargo test -p meerkat-kv multiple_kv_applications_share_an_arbitrary_event_log -- --nocapture`
- `cargo test` (workspace: 137 unit tests and all doc tests passed)
- `scripts/verify-formal.sh` (6/6 harnesses successful; every cover property satisfied)
- `scripts/live-test.sh` (three-node live test passed)

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Accepted P2 finding: a public `state_mut` accessor allowed callers to bypass the decided log and directly mutate replicated state. Removed the escape hatch and replaced it with a narrow `SnapshotStateMachine` capture/install recovery contract; the multi-KV test now performs every normal mutation through decided events.
- Final result: `autoreview clean: no accepted/actionable findings reported` (`patch is correct`, confidence `0.84`).

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-10 - FV8c: Global-Scale Fault And Latency Evaluation

Scope:

- Added a deterministic JSON evaluation command and wrapper script.
- Drove the production recorder/simulator proposer transitions at 3, 5, 9, 25, and 50 replicas.
- Required progress at the maximum crash minority, blocking when one additional crash removes quorum, progress after healing, and agreement between competing reversed-quorum proposers at every size.
- Added an explicit symmetric synthetic RTT matrix for the paper's five AWS regions and modeled healthy, slow, hedged, crashed-leader, and majority-loss cases.
- Serialized every latency-model input and labeled all milliseconds as model outputs rather than measurements or throughput claims.
- Added a reproducibility regression and a claim-scoped evaluation note distinguishing local protocol evidence from the external real-deployment boundary.
- Kept the report-only binary out of Kani builds with a no-op proof configuration entry point after the formal gate exposed the initial conditional-compilation mismatch.

Proof:

- `cargo fmt --all -- --check`
- `cargo test -p quepaxa-sim global_evaluation_is_reproducible_and_covers_blog_scale -- --nocapture`
- `scripts/evaluate-global.sh` (deterministic JSON report generated with all five scale rows and WAN model inputs/results)
- `cargo test` (workspace: 138 unit tests and all doc tests passed)
- `scripts/verify-formal.sh` (6/6 harnesses successful; every cover property satisfied)
- `scripts/live-test.sh` (three-node live test passed)

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported` (`patch is correct`, confidence `0.84`).

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-10 - FV9: Final Claim-To-Evidence Reconciliation

Scope:

- Audited the QuePaxa paper and Cloudflare blog claims against implementation symbols, formal/model checks, deterministic simulation, and live integration evidence.
- Added a claim matrix classifying closed implementation evidence, bounded/model limitations, and external deployment validation without inflating synthetic results into benchmarks.
- Reconciled stale parent roadmap boxes whose complete sub-milestones were already committed.
- Replaced the obsolete “future higher-level model” boundary with the actual bounded model/generated/scale/live evidence and its precise finite limits.
- Added `scripts/verify-all.sh` as the single formatting, workspace, formal-cover, live-cluster, and deterministic-report gate.

Proof:

- `scripts/verify-all.sh`
  - `cargo fmt --all -- --check`
  - `cargo test` (workspace: 138 unit tests and all doc tests passed)
  - `scripts/verify-formal.sh` (6/6 harnesses successful; every cover property satisfied)
  - `scripts/live-test.sh` (three-node durable/reconfiguration/restart live test passed)
  - `scripts/evaluate-global.sh` (non-empty deterministic JSON report generated)
- `rg -n '\[ \]' README.md docs crates scripts --glob '!docs/sources/*'` (no unchecked in-repository ledger items)

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported` (`patch is correct`, confidence `0.83`).

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P0: Production Target Ledger

Scope:

- Corrected the project boundary from experimental/MVP to production-ready database.
- Added the production roadmap and required milestone gates to the README.
- Added this completion ledger so future milestones track status, proof, review, and commit history in one place.

Proof:

- `cargo fmt --check`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Accepted finding: the first ledger draft reused `Milestone 1`, colliding with the existing MVP milestone history. Fixed by moving the production roadmap to the `P0`/`P1` series.
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P1a: Runtime Priorities And Client Hedge Schedule

Scope:

- Added `RandomPriorities`, an OS-random `PrioritySource`, to `quepaxa-core`.
- Switched the default `meerkat-log` append path from deterministic priorities to `RandomPriorities`.
- Replaced the network node's deterministic non-leader phase-0 priority function with OS-random priorities while keeping the highest priority reserved for the configured fast-path leader.
- Added global CLI `--hedge-delay-ms` and changed client multi-node submissions to activate nodes in listed order with `delay * index`.
- Documented the runtime/test priority distinction and hedge-delay behavior in the README.

Proof:

- `cargo fmt --check`
- `cargo check`
- `cargo test`
- `scripts/live-test.sh`
- `scripts/verify-formal.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P1b: Server-Side Hedged Proposer Activation

Scope:

- Added peer-only `/command/local` so replicas can ask another replica to propose a command without recursively invoking client-facing hedging.
- Changed client-facing `/command` handling to activate proposers through a server-side hedge schedule.
- Ordered server-side hedges as configured leader first, then the receiving node, then remaining configured peers.
- Added pre-activation cancellation for delayed hedges after the first successful proposer response while allowing already-started proposer tasks to complete.
- Changed the default hedge delay to 25ms while preserving `--hedge-delay-ms 0` for all-at-once activation.
- Added schedule tests and README documentation for server-side hedging.

Proof:

- `cargo fmt --check`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P2a: Adaptive Server-Side Hedge Ordering

Scope:

- Added per-node in-memory hedge observations for proposer successes, active-proposal latency, and failures.
- Changed server-side hedged `/command` handling to record the winning proposer and feed future hedge schedules from observed outcomes.
- Preserved the configured leader, local node, then configured-peer order as the cold-start schedule before observations are available.
- Added deterministic unit coverage for cold-start ordering, low-latency peer promotion, and failed-peer demotion.
- Documented the adaptive scheduling behavior in the README.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Accepted finding: successful peers were sorted primarily by raw latency, so a once-fast peer could remain ahead after repeated later failures. Fixed by folding failures into the effective latency score and adding a regression test.
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P3a: Peer Decision Catch-Up

Scope:

- Added peer-only `/decisions/{from}` batches that return applied and pending learned decisions from a node's local durable log state.
- Added best-effort peer catch-up before local proposal so restarted or lagging nodes can drain missed decisions before choosing a new slot.
- Changed conflicting learned decisions for the same slot from a placeholder state-machine result into an explicit error.
- Extended the live test so node 1 misses a leaderless write, restarts, pulls the missed decision through catch-up, and then serves the caught-up value.
- Added regression coverage for catch-up gaps larger than one decision batch.
- Added regression coverage proving catch-up does not wait for a non-quorum slow peer before proposal.
- Documented the decision catch-up endpoint and authentication boundary in the README.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Accepted finding: catch-up originally fetched only one bounded batch, so a node lagging by more than the batch size plus proposal-attempt limit could reject valid writes before reaching a free slot. Fixed by draining catch-up batches until `next_apply` stops advancing and adding a multi-batch regression test.
- Accepted finding: catch-up waited for every remote peer even though peer errors were ignored, putting a slow or down non-quorum peer on the write critical path. Fixed by stopping each catch-up batch after enough successful remote responses for the local quorum context and adding a slow-peer regression test.
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P3b: Background Anti-Entropy Catch-Up

Scope:

- Added `catch_up_interval` to node runtime configuration and `--catch-up-interval-ms` / `MEERKAT_CATCH_UP_INTERVAL_MS` on `serve`.
- Spawned a background anti-entropy loop from `serve` that periodically drains peer decision batches using the existing quorum-bounded catch-up path.
- Preserved proposal-time catch-up and allowed `--catch-up-interval-ms 0` to disable only the background loop.
- Added focused coverage proving a lagging node catches up from the background task without directly invoking proposal-time catch-up.
- Extended the live test so a restarted node that missed a write serves the missed value through `stale-get` before any proposing read/write is sent to that node.
- Documented the background catch-up behavior and tuning knob in the README and operations runbook.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P3c: Bounded Automatic Client-Command Batching

Scope:

- Added an in-process proposer batch queue for local client commands.
- Coalesced concurrent commands for a bounded window into one replicated `Command::Batch` slot, capped at 16 commands per batch.
- Split drained batches before their worst-case serialized peer `/record` or `/apply` body would exceed the configured peer request limit.
- Preserved the existing caller-facing `ClientResponse` shape by returning each caller's request-id wrapped command and matching element result.
- Kept slot proposal serialized per drained batch, so batching reduces consensus rounds without widening the existing local proposal race surface.
- Added regression coverage proving concurrent client commands share one applied batch slot, still return individual write results, and split before exceeding peer request budgets.
- Documented automatic batching behavior in the README.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Accepted finding: the first batcher draft could combine individually valid client commands into a peer `/record` or `/apply` body larger than the configured peer request limit. Fixed by sizing candidate batches against worst-case serialized peer request bodies and splitting before the limit.
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P4a: Durable Node Snapshots

Scope:

- Added a durable node snapshot containing KV state, pending decided slots, applied command history, applied results, and proposal/apply cursors.
- Restored snapshots before replaying command-log tails during startup recovery.
- Persisted snapshots atomically after applied-slot progress reaches the snapshot interval.
- Compacted the command log after successful snapshot installation so replay can start from the snapshot plus later tail entries.
- Extended unit coverage for snapshot restore and command-log compaction.
- Extended the live test to delete node 1's command log before restart and verify the node still serves state restored from its snapshot.
- Documented snapshot plus log-tail recovery in the README.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-kv -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`
- `scripts/verify-formal.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Accepted finding: deriving serde/equality traits for `KvState` unconditionally broke the `cfg(kani)` `SmallMap` build used by formal verification. Fixed by gating the new snapshot-only derives to non-Kani builds and rerunning `scripts/verify-formal.sh`.
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P4b: Checksummed Durable Frames

Scope:

- Added versioned durable envelopes for node snapshots, command-log records, and recorder-log records.
- Stored the exact serialized payload string with a deterministic checksum so replay can detect silent byte corruption.
- Kept backward-compatible replay for existing raw JSON command and recorder log records.
- Treated malformed or corrupted complete log records as recovery errors while continuing to ignore syntactically incomplete torn final log records.
- Added recovery tests for framed writes, legacy replay, corrupted non-final command log records, corrupted final command and recorder log records, corrupted snapshots, and torn final framed log records.
- Documented checksummed snapshot/log replay behavior in the README.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Accepted finding: the first replay loop treated any final-line decode error as a torn write, so a complete final framed record with a checksum mismatch could be silently dropped. Fixed by ignoring only syntactically incomplete final JSON and adding command-log and record-log final corruption regressions.
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P4c: Recorder Log Garbage Collection

Scope:

- Added recorder-log compaction after successful durable snapshots.
- Dropped recorder records for slots below `next_apply`, where applied-slot reads are already served from applied command history.
- Retained recorder records for pending and future slots so recorder state survives restart for undecided or in-progress slots.
- Reused the durable record decoder and torn-final-record handling used by recovery.
- Extended snapshot compaction coverage to prove applied recorder entries are removed, pending recorder entries remain on disk, and retained recorder state replays after restart.
- Updated README and operations runbook text to describe command and recorder log compaction.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local` reported no accepted/actionable findings.

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P5a: Atomic KV Transactions

Scope:

- Added a replicated `Transaction` command containing KV `put` and `compare-and-swap` operations.
- Applied transactions against a cloned KV state and committed the clone only when every operation succeeds.
- Returned per-operation transaction results plus an overall `applied` flag.
- Added CLI support for `meerkat-node txn` with `put:key=value` and `cas:key:expected=value` operations.
- Extended unit coverage for successful transaction commit and failed-CAS rollback.
- Extended the live test with a successful transaction and a failed transaction that verifies rollback through stale reads.
- Added formal coverage for the CAS-guarded transaction rollback invariant.
- Documented transaction CLI usage in the README.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-kv -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`
- `scripts/verify-formal.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P5b: Lease API Hardening

Scope:

- Added a replicated `GetLease` command so clients can perform linearized lease inspection.
- Added lease-guarded KV writes that require the current replicated lease holder and epoch to match before mutating a key.
- Added lease-guarded writes to transaction operations so stale lease guards fail the transaction and roll back earlier writes.
- Added CLI support for `lease-get`, `lease-put`, and transaction `lease-put:name:holder:epoch:key=value` operations.
- Extended unit coverage for lease inspection, guarded writes, transaction rollback on failed lease guards, and transaction parser coverage.
- Extended the live test with successful and rejected lease-guarded writes plus a failed lease-guarded transaction rollback.
- Added formal coverage for the lease-guarded write invariant.
- Documented the lease-guarded API contract in the README and formal verification notes.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-kv -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`
- `scripts/verify-formal.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P5c: Application Serializability Tests

Scope:

- Added an independent serial model for the KV state-machine test suite.
- Checked every permutation of a small mixed history containing lease acquire, lease-guarded write, transaction, CAS, and read commands against the serial model.
- Added explicit duplicate-request-ID serial replay coverage for transactional side effects.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-kv -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`
- `scripts/verify-formal.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P6a: Static Cluster Manifest Bootstrap

Scope:

- Added a JSON cluster manifest for static membership bootstrap, including an optional fast-path leader and per-member placement metadata.
- Added manifest validation for non-empty membership, local-node membership, unique member IDs, leader membership, peer URL policy, and non-empty placement labels.
- Added `meerkat-node serve --cluster-config PATH` while retaining the existing repeated `--peer id=url` development path and rejecting mixed configuration sources.
- Kept client and cluster tokens outside the manifest so bootstrap metadata is separate from credentials.
- Updated the live test and README manual cluster flow to boot nodes from a shared manifest.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P6b: Manifest Join Remove Workflows

Scope:

- Added reusable manifest read/write helpers with validation and same-directory atomic replacement.
- Added validated manifest mutation helpers for adding members, removing members, and changing the configured leader.
- Added `cluster-show`, `cluster-join`, `cluster-remove`, and `cluster-set-leader` CLI commands for future-start membership workflows.
- Guarded removal of the current leader so operators must choose a replacement leader.
- Extended the live test to build the boot manifest through join/remove commands before starting the three-node cluster.
- Documented the manifest management workflow and the remaining limitation that running nodes do not hot-reload membership yet.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Accepted finding: filename-only manifest paths like `cluster.json` were installed and then reported failure because parent-directory sync tried to open an empty parent path. Fixed by treating an empty parent as `.` and adding coverage.
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P6c: Manifest Membership Generations

Scope:

- Added a manifest `generation` field with backwards-compatible defaulting for older manifests.
- Advanced the generation exactly once for successful `cluster-join`, `cluster-remove`, and `cluster-set-leader` mutations.
- Made manifest mutation helpers transactional so invalid joins/removes do not alter the in-memory manifest or generation before returning an error.
- Carried the booted cluster generation into `NodeConfig` and exposed it through `/health`.
- Extended the live test to verify the generated manifest reaches generation `4` and that node health reports the same boot generation.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P6d: Runtime Manifest Reload

Scope:

- Changed runtime node configuration to use cloned snapshots so peer and leader configuration can be replaced between operations without holding locks across async network calls.
- Added peer-authenticated `/admin/reload-cluster` and CLI `cluster-reload` support.
- Reloads read the node's boot manifest path, validate local membership, reject older generations, and no-op on the current generation.
- Newer manifests update the node's active generation, leader, and peer endpoints in memory when the member ID set is unchanged.
- Runtime reload rejects member-set changes until joint reconfiguration / membership epochs are implemented, preventing disjoint old/new consensus quorums.
- Extended unit coverage for successful reload and stale-generation rejection.
- Extended the live test to mutate the running manifest, reload node `1`, and verify `/health` reports the newer active generation.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Accepted finding: unrestricted runtime member-set replacement could create disjoint old/new quorums before joint reconfiguration exists. Fixed by rejecting member ID changes during reload and adding coverage.
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P6e: Runtime Member-Set Manifest Adoption

Scope:

- Changed `cluster-reload` to adopt newer manifest member-set changes instead of rejecting all changed member IDs.
- Kept reload guarded by manifest generation, static manifest validation, local-node membership, old/new majority quorum intersection, and full runtime `NodeConfig` validation.
- Allowed future peer verifier keys to be pre-provisioned before a member joins, while still rejecting self keys, empty keys, duplicate keys, and active remote peers without verifier material.
- Added unit coverage for successful member-set adoption with pre-provisioned keys, rejection when a new active member lacks verifier keys, and rejection when old/new member sets do not guarantee quorum intersection.
- Extended the live test to add a fourth node, start it from the new manifest, reload the original nodes to four-member quorum, verify cluster status, then remove the fourth node and reload back to three members.
- Updated README and operations runbook guidance for add/remove reload workflows and the remaining coordinated membership-epoch gap.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Accepted finding: allowing arbitrary member-set replacement could create disjoint old/new majorities and break consensus safety during rolling reloads. Fixed by requiring old/new quorum intersection before applying a runtime member-set change and adding regression coverage.
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P6f: Generation-Fenced Peer Replication

Scope:

- Added manifest generation fields to peer-only `/record`, `/apply`, and `/command/local` request envelopes.
- Added manifest generation to peer decision batches returned by `/decisions/{from}`.
- Rejected signed peer replication requests and catch-up batches whose generation does not match the receiver's active manifest generation.
- Kept durable command and recorder logs backward-compatible by leaving generation fencing at the peer RPC envelope layer instead of changing replay payload semantics.
- Updated peer request budget sizing for automatic client batching to include the new generation envelopes.
- Added endpoint-level regression coverage proving a correctly signed stale-generation `/apply` request is rejected before state mutation.
- Updated README and operations runbook language for generation-fenced rolling reloads.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Pending autoreview. The Codex autoreview engine hit the account usage limit during the gate, `gpt-5` is unsupported for this account, and no alternate reviewer binaries are installed in this environment.

Commit:

- Pending.

## 2026-07-10 - Post-Review Reliability Fixes

Scope:

- Bounded request deduplication state to the retained applied-slot history and documented the retry window.
- Made peer snapshot installation transactional with respect to live in-memory state.
- Used one captured cluster configuration for peer identity, signature, and generation validation.
- Replaced crash-sensitive manifest lock-file ownership with an OS advisory lock.
- Returned specific HTTP status codes for authentication and generation failures.
- Cleared the strict Clippy warning in client batch sizing.

Proof:

- `cargo fmt --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test`
- `cargo audit`
- `scripts/live-test.sh`

## 2026-07-09 - P7a: Peer RPC Node Identity Binding

Scope:

- Added `x-meerkat-node-id` to node-to-node recorder, local-command, apply, and decision catch-up requests.
- Changed peer-only handlers to require both the shared cluster token and a configured remote node identity.
- Rejected missing, malformed, unknown, and self-spoofed peer node IDs.
- Kept admin reload on cluster-token authentication only because it is an operator action rather than a peer replication RPC.
- Added focused identity verifier coverage and a live-test rejection check for token-only peer RPCs.
- Documented that this is a node identity contract for later mTLS binding, not full production TLS yet.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P7b: Signed Peer RPCs

Scope:

- Added local node signing keys and per-peer verifier keys outside the cluster manifest.
- Required signing material whenever a node is configured with remote peers.
- Signed peer-only recorder, local-command, apply, and decision catch-up RPCs with HMAC-SHA256 over method, path, node ID, timestamp, and JSON body bytes.
- Verified `x-meerkat-timestamp-ms` and `x-meerkat-signature` on peer-only RPCs with a bounded replay window.
- Rejected missing, bad, and stale signatures in focused unit coverage.
- Extended the live test so token-only and unsigned node-ID peer RPCs are rejected while normal signed node traffic continues to pass.
- Documented that signed peer RPCs are a production identity step, while TLS/mTLS transport remains open.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Accepted finding: `meerkat-node serve` required `--node-signing-key` at the Clap layer even for self-only local configurations. Fixed by defaulting the CLI value to empty and adding a parser regression test so `validate_node_config` owns the remote-peer requirement.
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P7c: Peer Signing Key Rotation

Scope:

- Changed peer verifier configuration from one key per remote node to a per-node keyring.
- Allowed repeated `--peer-signing-key id=key` arguments for rolling rotation while rejecting duplicate exact key values.
- Kept outbound peer RPC signing on one local `--node-signing-key`.
- Verified inbound peer RPC signatures against every configured verifier key for the claimed remote node.
- Added focused unit coverage for parser grouping, duplicate key rejection, and accepting old plus current peer verifier keys.
- Extended the live test so node 1 accepts a peer-only request signed with node 2's old verifier key while normal traffic continues to use node 2's current signing key.
- Documented the operator rotation flow and kept signing material out of the cluster manifest.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P7d: HTTP Request Body Limits

Scope:

- Added node-level client and peer/admin request body limit policies.
- Exposed `--max-client-request-bytes` / `MEERKAT_MAX_CLIENT_REQUEST_BYTES` and `--max-peer-request-bytes` / `MEERKAT_MAX_PEER_REQUEST_BYTES` for deployment-specific request caps.
- Applied the configured caps through route-specific Axum extractor limits and tower-http request body limits.
- Rejected zero-byte request limits during node configuration validation.
- Required the peer/admin cap to leave protocol-envelope headroom above the client cap so accepted client commands can still be wrapped for peer replication.
- Added focused coverage proving an oversized client request returns `413 Payload Too Large` and does not advance the applied log.
- Added focused coverage rejecting a peer cap without enough client-envelope headroom.
- Extended the live test so an oversized `/command` request is rejected before normal client traffic.
- Documented the request cap and operator override in the README.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Accepted finding: applying one global body cap to both client `/command` and larger peer protocol envelopes could let a client request pass the edge cap but fail internal replication. Fixed by splitting client and peer/admin caps and validating explicit envelope headroom.
- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P7e: HTTPS Listener TLS

Scope:

- Added optional `--tls-cert` and `--tls-key` serve flags for running a node listener over HTTPS.
- Added `NodeTlsConfig` and an `axum-server` rustls serve path while preserving the existing loopback HTTP default.
- Kept graceful shutdown behavior for the TLS server path through `axum_server::Handle`.
- Added CLI validation and tests requiring certificate and key paths to be supplied together.
- Extended the live test with a self-signed HTTPS node smoke check against `/health`.
- Documented TLS listener usage, runbook handling, and the remaining mTLS gap.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P7f: Peer mTLS Transport Identity

Scope:

- Added optional listener-side client certificate verification with `--tls-client-ca-cert`.
- Added outbound TLS configuration for nodes and CLI/admin commands with global `--tls-ca-cert`, `--tls-client-cert`, and `--tls-client-key`.
- Routed peer replication, catch-up, cluster status, admin, health, readiness, metrics, stale read, and client command helpers through the TLS-aware HTTP client path.
- Extended the live test to prove an mTLS listener rejects requests without a client certificate and accepts both curl and `meerkat-node` CLI calls with the configured CA/client certificate.
- Updated README and operations runbook guidance for mTLS plus HMAC node identity binding.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P8a: Readiness And Metrics

Scope:

- Added unauthenticated `/ready` for load balancer readiness with `200` when the runtime config is ready and `503` when it is not.
- Added unauthenticated `/metrics` in Prometheus text format for node identity, cluster generation, peer count, quorum size, log cursors, pending/applied slot counts, snapshot progress, durability mode, and adaptive hedging observations.
- Added `meerkat-node ready --node` and `meerkat-node metrics --node` operator commands.
- Added focused coverage for readiness success, readiness failure on an invalid runtime leader, and metrics output after applied state plus hedging observations.
- Extended the live test to verify `/ready` and `/metrics` on the running three-node cluster.
- Documented the operational endpoints and scrape format in the README.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P8b: Durable Data Backup And Restore

Scope:

- Added offline `meerkat-node backup-data --id --data-dir --backup-dir` for durable node files.
- Added offline `meerkat-node restore-data --id --data-dir --backup-dir [--force]` for restoring durable node files from a checked backup manifest.
- Validated source backups and restored data by replaying existing checksummed durable node state.
- Copied only known node snapshot, command-log, and recorder-log files with atomic destination installs.
- Wrote a backup manifest containing the node ID, format version, copied files, and replay cursors.
- Rejected restore manifests with unexpected or duplicate file names and refused to overwrite existing node data unless `--force` is supplied.
- Added unit coverage for replayable backup/restore and overwrite refusal.
- Extended the live test to back up node 1, remove its data directory, restore it, then restart and verify existing replicated state.
- Documented the offline maintenance workflow in the README.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Accepted finding: `restore-data --force` removed existing durable files before proving the backup files existed and replayed successfully. Fixed by prechecking no-force overwrites before staging, validating the backup in a staging directory, preserving existing files in a rollback directory during forced install, and adding a regression test that an incomplete backup leaves existing state intact.
- Accepted finding: `backup-data` copied directly into an existing backup directory before writing the manifest, so a failed backup could corrupt the previous bundle. Fixed by staging the full backup directory, validating the staged copy, publishing it with rollback of the previous backup directory, and adding a regression test that a failed backup leaves the previous backup restorable.
- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P8c: Online Snapshot Administration

Scope:

- Added authenticated `POST /admin/snapshot` for forcing a running node to write a durable snapshot and compact its command log.
- Added `meerkat-node admin-snapshot --node --cluster-token` as the operator CLI wrapper.
- Returned structured snapshot status including node ID, durability mode, write status, and log cursors.
- Added focused coverage for durable snapshot writing, command-log compaction, replayability after forced snapshot, and cluster-token enforcement.
- Extended the live test to force a snapshot on a running node and verify the snapshot file is present.
- Documented the online snapshot maintenance command in the README.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P8d: Cluster Status Admin Tooling

Scope:

- Added `meerkat-node cluster-status --cluster-config` for manifest-based cluster inspection.
- Reads the manifest, fetches `/health` and `/ready` from each member, and returns per-member status plus probe errors.
- Reports reachability, current-generation count, ready current-generation count, quorum reachability, readiness quorum, and all-current-generation state.
- Added focused summary tests for ready quorum and stale-generation readiness.
- Extended the live test to verify a three-node manifest reports a ready current-generation quorum.
- Documented the cluster status command in the README.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P8e: Operational Doctor And Runbook

Scope:

- Added `operational` to the cluster status report so operators and scripts can consume one readiness predicate.
- Added `meerkat-node cluster-doctor --cluster-config`, which prints the cluster status report and exits non-zero unless reachability quorum, readiness quorum, and all-current-generation checks pass.
- Extended the live test to verify both `cluster-status` and `cluster-doctor` report an operational three-node cluster.
- Added `docs/runbooks/operations.md` covering startup, health checks, manifest reloads, signing key rotation, snapshots, backup/restore, and failure checks.
- Linked the runbook and doctor command from the README.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

## 2026-07-09 - P8f: Tracing And Observability Closeout

Scope:

- Documented the runtime HTTP tracing surface and `RUST_LOG` settings in the README.
- Added runbook guidance for request/response tracing, targeted debug logging, token handling in log aggregation, and client request ID correlation.
- Marked P8 complete after readiness, metrics, admin maintenance, backup/restore, cluster status, doctor automation, runbooks, and tracing guidance were all covered.

Proof:

- `cargo fmt --check`
- `cargo test -p meerkat-node`
- `cargo test`
- `scripts/live-test.sh`

Review:

- Command: `python3 /home/carluc/.codex/skills/autoreview/scripts/autoreview --mode local`
- Accepted finding: P8 was marked complete while the new P8f subtask was still unchecked. Fixed by marking P8f complete after its proof passed.
- Accepted finding: `tower-http` default request/response trace events are emitted at `DEBUG`, so the documented `tower_http=info` filter would not show the claimed request tracing. Fixed README and runbook guidance to use `tower_http=debug`.
- Final result: `autoreview clean: no accepted/actionable findings reported`

Commit:

- Landed in the milestone commit containing this log entry.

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
