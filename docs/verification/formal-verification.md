# Formal Verification

This project uses layered verification. The executable checks combine Kani proof harnesses over production Rust transitions, a bounded one-slot protocol model, deterministic generated fault schedules, live HTTP/storage integration, and claim-scoped scale/latency evaluation. The final source reconciliation is in [claim-evidence.md](claim-evidence.md).

Run the current Rust harnesses:

```bash
scripts/verify-formal.sh
```

The harnesses are compiled only with `cfg(kani)` and do not affect normal builds or tests. Every harness with reachability obligations uses `kani::cover!`; `scripts/verify-formal.sh` fails if Kani reports any unsatisfied cover property, so an unreachable assertion path cannot silently count as useful evidence.

## Current Rust Harnesses

- `quepaxa-core`: interval summary registers keep the first proposal for the current step, track the maximum current proposal, expose the previous aggregate when advancing exactly one step, drop the previous aggregate when steps are skipped, and ignore stale records without rewinding.
- `quepaxa-core`: catch-up to a higher recorder step only adopts proposals observed as `first_current`.
- `quepaxa-core`: fast-path decisions require a unanimous first proposal at the configured highest priority.
- `quepaxa-core`: phase-2 decisions require the working proposal to equal the best prior aggregate for the quorum.
- `quepaxa-core`: skipped recorder steps cannot leak stale prior aggregates into a later phase-2 decision.
- `quepaxa-core`: a three-recorder quorum tolerates one unavailable recorder and blocks when fewer than two recorders are live.
- `quepaxa-sim`: intersecting phase-2 quorums agree when the shared recorder carries the maximum prior aggregate.
- `quepaxa-sim`: majority delivery is enough to satisfy a three-recorder quorum.
- `meerkat-kv`: compare-and-swap only writes on an expected-value match. The harness invokes the same generic transition function used by the production state machine rather than a proof-only copy.
- `meerkat-kv`: leases never move to a lower epoch, cannot transfer to another holder at the same epoch, release requires the matching holder and epoch, and lease-guarded writes require the matching holder and epoch. These harnesses invoke the production lease transition and guard functions.

## Verification Plan

Use three layers rather than trying to verify the whole node at once.

1. Protocol model: model one-slot QuePaxa with TLA+/Apalache or Stateright. Check agreement, validity, no divergent decisions, and catch-up behavior under reordered, dropped, duplicated, and delayed messages.
2. Executable core: keep adding Kani proof harnesses for bounded Rust checks over core protocol/data-structure behavior. Prefer generic production transition functions that can be instantiated with small symbolic types; do not maintain proof-only shadow implementations.
3. Runtime/concurrency: use Loom only if the node introduces shared-memory concurrency. The current design should prefer message passing, deterministic simulation, and live cluster tests.

### Bounded One-Slot Protocol Model

`quepaxa-sim` includes an exhaustive eight-transition state explorer over the production `Recorder` and simulator proposer transitions. It explores two concurrent proposed values, the two symmetry-distinct intersecting majorities in a three-recorder cluster, and representative healthy, minority-crash, and majority-crash states. Every reached state checks:

- agreement: two decisions for the slot have the same value;
- validity: every decision is one of the proposed values;
- integrity: decisions belong to the modeled slot and each proposer records at most one decision;
- higher-step catch-up: a lagging proposer can adopt recorder state beyond its next local step;
- fault behavior: fast-path and phase-2 decisions are reachable, while majority loss is also exercised.

The model is bounded evidence, not an unbounded mathematical proof.

### Deterministic Fault-Schedule Simulation

`quepaxa-sim` exposes record requests as cloneable `RecordMessage` values and delivers them separately through `SimCluster::deliver`. This packet boundary lets tests retain and later deliver stale requests, deliver exact duplicates, reorder recipients, omit recipients, and deliver into crashed or recovered recorders.

A deterministic generated-schedule test runs 256 reproducible seeds with 24 fault actions each. Every schedule mixes two proposers with reordered and partial recipient lists, delayed and duplicate record messages, minority/majority crash masks, and recovery. It checks validity and agreement after every decision, then heals all faults and requires both proposers to converge within the configured protocol bound. A focused regression also checks exact-message idempotency and that simulated crash/recovery retains recorder state.

The generator prints its seed on a failure, making every counterexample directly reproducible. These tests explore substantially more schedules than hand-written examples, but they remain bounded testing rather than exhaustive proof over arbitrary executions.

### Ordered Application, Idempotency, And Reads

The production node buffers learned decisions by slot and applies only the contiguous prefix beginning at `next_apply`. Tests deliver a three-slot write/write/read history in all six permutations and require the same sequential result, an empty pending map, and a cursor advanced through every slot. Conflicting decisions are rejected for both pending and already-applied slots.

Request-ID tests cover retries in different log slots and require the original result without repeating the state change. This guarantee is scoped to the documented retained 1,024-slot history window; reusing an expired ID is unsupported.

Normal client `get` is a replicated command, not a local read. A client-path test requires a completed write to occupy an earlier slot than a subsequent read and requires that read to observe the write. A gap test places the read in a future slot, proves the result waiter remains blocked, closes the earlier gap with a write, and then requires the read to return the written value. The separately named `stale-get` endpoint intentionally bypasses consensus and provides no linearizability guarantee.

### Persistence, Compaction, And Reconfiguration

Durable command and recorder entries are checksummed and synced before acknowledgement. Snapshots and compacted logs use synced temporary files, atomic rename, and parent-directory sync. Recovery tests cover applied state, pending decisions, recorder state, torn final records, non-final corruption, snapshot corruption, snapshot installation, and compaction.

Snapshot installation intentionally precedes command/recorder log compaction. Recovery therefore treats the installed snapshot's `next_apply` as a fixed replay floor and ignores older entries in either still-uncompacted log. A regression recreates a crash after snapshot rename but before either compaction, with more applied slots than retained history, and requires successful recovery of the snapshot plus post-snapshot recorder state.

Runtime membership reloads require every old majority to intersect every new majority and fence peer traffic by manifest generation. An exhaustive test enumerates all 961 pairs of non-empty membership subsets over five node IDs, enumerates all majority quorums for both configurations, and proves the implementation predicate accepts exactly the pairs where every old/new quorum pair intersects. Integration tests also require rejected generation/member/key transitions to leave active configuration unchanged.

### Runtime Liveness Boundaries

Production proposer configuration uses the full `Step` domain rather than a 256-round cutoff, with overflow-safe advancement; bounded step limits remain available for simulation. The network node likewise retries competing slots, drains catch-up batches, and waits for ordered application without small fixed-attempt or wall-clock termination. Client consensus submissions and peer quorum RPCs have no default total HTTP deadline.

Quorum requests are concurrent and return after the first valid majority, dropping outstanding request futures. A live network test pairs local and responsive remote recorders with a third peer that accepts a connection but never responds, and requires a fast-path decision within one second. Other regressions catch up beyond the former round limit and win only after more than the former 64 competing-slot attempts. Runtime phase-0 priorities use `OsRng` and exclude the reserved zero and leader-maximum values.

Unbounded protocol waiting does not mean unbounded detached work: losing hedged proposer tasks are aborted after a winner, and best-effort apply broadcasts have a 30-second task lifetime. Missing broadcasts are repaired by anti-entropy. Callers that require a business deadline must cancel externally and retry with the same retained request ID; cancellation is not interpreted as consensus failure.

### Adaptive Leader Exploration

The hedge optimizer divides local submissions into fixed eight-command epochs. Starting from configured leader/local/peer order, it rotates every replica through the first position for two complete epochs, then exploits the latency/failure score learned from successful and failed proposer attempts. The selected first proposer remains at zero delay for its epoch; later proposers retain the configured stagger.

Leader selection affects the protocol rather than only client routing: the signed peer-local command carries a `priority_leader` nomination, and only the first scheduled proposer uses the reserved maximum priority in phase zero. All later hedges use OS-random non-reserved priorities. Tests require stable epoch leaders, two exploration epochs per replica, exploitation of the best measured replica, and fast-path control by the nominated leader. Schedules are local performance hints and may differ across frontends; QuePaxa safety permits concurrent maximum-priority attempts, while disagreement only reduces fast-path efficiency.

### Multi-Slot Pipelining

The client batcher launches consensus for later batches without waiting for earlier slots to decide, bounded by an eight-permit proposal semaphore. Slot reservation remains atomic under the node-state mutex, so concurrent instances receive distinct slots. Learned decisions continue through the same gap-buffered ordered apply path verified above, allowing later slots to finish consensus before earlier slots without reordering state-machine effects.

A pipeline regression acquires every proposal permit to hold consensus instances before slot reservation, submits 17 concurrent commands (one more than the 16-command batch cap), and requires the queue to drain into two proposal tasks while both remain blocked. After releasing permits, all commands must complete successfully in exactly two distinct slots. This distinguishes real pipeline draining from sequential batching while preserving a deterministic concurrency bound.

### Compact Batch-ID Consensus

Automatic `Command::Batch` values and explicit client batches wrapped in `Command::Request` are serialized canonically and identified by SHA-256. The proposer stores and concurrently disseminates full `BatchContent` to a remote quorum through a signed, generation-fenced endpoint before entering consensus. Recorder proposals contain `ConsensusValue::Batch(BatchId)` only; non-batch commands remain inline.

Before replying to an ID proposal, a recorder checks its content cache. On a miss it performs a signed fetch from the proposing peer, requires the returned ID to match the request, recomputes the hash over the command, and only then records the proposal. The durable recorder-log envelope couples every recorded batch ID with its validated content before the recorder mutation is acknowledged, closing the crash window before decision/application. A proposer resolves any adopted ID before re-proposing it and races fetches across configured peers when content is absent locally. Apply and catch-up traffic retain full commands, and snapshots persist the validated content cache so an installed ID remains resolvable after restart. Startup and remote snapshot installation validate cached hashes and rebuild missing entries from retained applied/pending commands, preserving rolling-upgrade compatibility with snapshots written before the cache field existed. Cache retention is bounded to active proposals, unapplied recorder references, pending decisions, and retained applied history. Legacy recorder logs containing raw command values deserialize as inline consensus values.

Tests require ID-only record requests for automatic and request-wrapped explicit batches to be at least eight times smaller than representative batches and contain none of their payload, reject a modified hash, exercise a real two-node fetch-on-miss exchange before the recorder replies, make an adopter fetch an unknown ID before re-proposal, recover content from a recorder-only crash before apply, bound the cache across retained history, preserve content through current and legacy snapshot recovery, and replay the legacy recorder-log representation.

### Automatic Fault-Domain Placement

The placement planner accepts only operator-approved manifest locations with explicit region and zone labels and an odd `2f+1` replica count. Its deterministic greedy selection prefers unused zones, then unused regions, then the least represented domains. The resulting boot manifest preserves an allowed leader when selected, otherwise chooses the lowest selected node ID, and resets membership generation to zero.

The planner computes majority size and the maximum replica faults tolerated, reports region and zone diversity, and refuses a plan unless quorum remains after removal of every individual selected zone. Focused tests require a three-replica plan to span three allowed regions/zones, preserve its selected leader, and reject even replica counts and an allowed set confined to one zone. This establishes deterministic fault-domain placement from allowed locations; it does not claim live latency-optimal placement.

### Application-Neutral Log Integration

`meerkat-log::StateMachine` separates consensus ordering from application event and output types, and `ReplicatedStateMachine` applies only the event returned by the decided log entry. It exposes immutable state inspection but no general mutable-state accessor; recovery is narrowed to the explicit `SnapshotStateMachine` capture/install contract. `ApplicationHost` provides the blog's arbitrary-event/multiple-application boundary: an `ApplicationEvent` carries a stable application name plus opaque bytes, and registered cloneable applications receive only their own payloads. Application errors use copy-on-write dispatch so a failed event cannot partially mutate hosted state.

The host snapshots every named application in deterministic name order and restores through a cloned candidate, rejecting mismatched application sets and leaving live state unchanged if any restore fails. `KvState` implements the typed state-machine contract, `KvStore` executes through the generic driver, and `KvApplication` provides JSON command/result/snapshot encoding for the existing transactional KV and lease implementation. Tests drive two isolated KV applications through one replicated arbitrary-event log and verify snapshot rollback. This is an in-process application SDK boundary; the shipped HTTP/CLI adapter intentionally exposes the built-in KV application rather than dynamic code loading.

### Global-Scale Fault And Latency Evaluation

`scripts/evaluate-global.sh` serializes a deterministic, claim-scoped report. Its scale half drives production recorder/simulator transitions at 3, 5, 9, 25, and 50 replicas. For every size it requires progress with the largest minority of crashed recorders, a quorum error after one more crash, progress after all recorders recover, and agreement between two competing proposers initially delivered to reversed quorums.

Its latency half uses a serialized symmetric synthetic RTT matrix for the paper's Tokyo, Mumbai, Singapore, Ireland, and São Paulo topology. It models the nominated leader as one quorum RTT, later hedges as three quorum RTTs, a 25ms activation stagger, and an explicit 500ms slow-leader penalty. A regression requires byte-for-value reproducibility across repeated reports, matrix symmetry/zero diagonal, lower modeled slow-leader completion with hedging, and no modeled completion after majority loss. These milliseconds are arithmetic model outputs, not measured benchmarks or source performance reproductions; real multi-region deployment evidence remains an external validation boundary.

## Tool Notes

- Kani is the best current fit for this repo's bounded Rust core checks. Keep harnesses small and avoid pulling async/networking code into Kani.
- Stateright is the most natural Rust-native option for a distributed-system model if we want an explicit model checker that resembles actor code.
- TLA+ plus Apalache is better for a clean mathematical model of one-slot agreement and log extension, independent of Rust implementation details.
- Deterministic seeded generators cover schedules and state-machine sequences too large for exhaustive model checking while keeping counterexamples reproducible. Proptest remains an option if shrinking becomes valuable.
- Loom is useful only if shared-memory concurrency becomes part of the correctness story.
- Verus or Creusot may be worth trying later for a stable small core such as the interval summary register or deterministic transition functions, but starting there would slow implementation learning.

## Boundaries

Kani and the one-slot model give bounded model checking, not an unbounded proof of the full distributed system. Generated schedules and 3–50 replica scenarios broaden executions but remain finite. The live test exercises HTTP, durable storage, authentication, restart, reconfiguration, and majority behavior on one machine; it is not a real multi-region deployment. The synthetic RTT report is not a benchmark. Unbounded protocol proof, independent verification, and measured production-WAN evidence remain external validation boundaries rather than claims made by this repository.
