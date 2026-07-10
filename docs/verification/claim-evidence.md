# QuePaxa And Meerkat Claim-To-Evidence Audit

This report reconciles the vendored [QuePaxa paper](../sources/quepaxa.pdf), [Cloudflare Meerkat introduction](../sources/cloudflare-meerkat-introduction.html), the implementation, and [formal-verification.md](formal-verification.md). “Closed” means the repository has an implementation and proportionate local evidence. It does not turn bounded checks into an unbounded proof or synthetic evaluation into deployment measurements.

| Source-shaped claim | Implementation | Evidence | Classification |
| --- | --- | --- | --- |
| ISR recorders return current-step first and prior aggregate state | `Recorder::record` and proposer phase logic in `quepaxa-core` | Shared-transition unit tests and Kani harnesses with mandatory covers | Closed; bounded formal evidence |
| Leader fast path decides in one logical phase; non-leaders use spread/gather/phase two | `Cluster::propose`, `SimProposer`, and HTTP proposer loop | Kani fast-path/phase-two/catch-up proofs, bounded model, live leader/leaderless writes | Closed; bounded formal plus integration evidence |
| Random priorities avoid deterministic asynchronous deadlock | OS-backed runtime priorities excluding reserved values | Runtime priority tests, 256 seeded schedules, no production step cutoff | Closed implementation; probabilistic liveness is not an unbounded proof |
| A reachable majority progresses; loss of majority blocks; healing recovers | Concurrent first-quorum RPC collection and persistent recorders | Slow-minority live regression, generated faults, and deterministic 3–50 replica evaluation | Closed; bounded/model and live local evidence |
| Any replica may propose; hedging masks a slow or failed preferred leader | Signed `/command/local` hedges and cancellation of losing attempts | Live slow-minority case, leaderless live case, modeled slow/crashed-leader report | Closed implementation; WAN milliseconds are modeled |
| Explore leaders, then exploit observed performance | Eight-command epochs, two rotations per replica, latency/failure score | Epoch exploration/exploitation and nominated-priority regressions | Closed |
| Submitter/proposer batching and multi-slot pipelining | Bounded client batcher and eight-slot proposal semaphore | Concurrent batching and 17-command/two-in-flight-slot regression | Closed |
| Consensus carries batch IDs while content is disseminated/fetched separately | SHA-256 `BatchId`, signed store/fetch, durable content coupling | Wire-size, tamper, real fetch, adoption, crash recovery, legacy snapshot, and cache-bound tests | Closed |
| Replicas build one ordered state-machine history; consistent reads see prior writes | Gap-buffered `next_apply`, replicated reads, request IDs | All slot permutations, read-gap, client write/read, idempotency, and serial-model tests | Closed within the retained request-ID contract |
| Crash/restart, snapshots, compaction, and lagging-replica catch-up preserve state | Checksummed synced logs/snapshots, atomic install, replay floor, anti-entropy | Corruption/torn-write/restart/compaction tests and live restart | Closed for crash-stop/local-disk model; Byzantine storage is out of scope |
| Transactional KV and leases can be layered over an application-neutral log | `StateMachine`, `ApplicationHost`, `KvApplication`, transactions and leases | Multi-application shared-log/snapshot test, serial model, Kani KV/lease transitions | Closed SDK boundary; shipped CLI is the built-in KV adapter |
| Developers supply allowed data centers and placement is automatic | `cluster-plan-placement` fault-domain planner | Diversity, single-zone-loss, invalid-count, and path-alias tests | Closed deterministic placement; live latency optimization is not claimed |
| Membership changes preserve safety | Atomic generated manifests, intersection-checked hot reload, generation-fenced peer RPCs | Exhaustive 961 old/new set pairs and reload rejection/integration tests | Closed for coordinated crash-stop reconfiguration |
| Global operation and up-to-50-replica fault behavior | `evaluate-global` protocol-scale and five-region model | Reproducible JSON report at 3/5/9/25/50 replicas | Closed local reproducibility gap; not a deployed global benchmark |
| Paper throughput/latency numbers and Cloudflare-scale production behavior | No matching deployment in this repository | Explicitly absent; synthetic results are labeled as such | External validation required; not claimed |
| Safety/liveness for every unbounded execution | No finite tool can establish the entire networked system claim here | Kani, bounded model, generated schedules, live tests, review | Not claimed; remains an inherent proof boundary |

## Final Gate

`scripts/verify-all.sh` is the single repository-level evidence command. It checks formatting, all unit/doc tests, every Kani harness and cover property, the live durable three-node workflow, and deterministic global report generation.

## Remaining External Validation

No known source-shaped implementation or local-verification item remains open in the repository ledger. The remaining work is environmental evidence: deploy release builds across real fault domains; run sustained workload/resource/latency measurements; exercise operator-coordinated failures; and independently review the protocol proof. Those activities can validate deployment claims, but their absence must not be disguised as a local proof or synthetic benchmark.
