# Formal Verification

This project uses Kani for bounded Rust model checking of the first protocol and state-machine properties.

Run:

```bash
scripts/verify-formal.sh
```

The harnesses are compiled only with `cfg(kani)` and do not affect normal builds or tests.

## Properties To Verify First

- `quepaxa-core`: interval summary registers keep the first proposal for the current step, track the maximum current proposal, expose the previous aggregate when advancing exactly one step, drop the previous aggregate when steps are skipped, and ignore stale records without rewinding.
- `quepaxa-core`: fast-path decisions require a unanimous first proposal at the configured highest priority.
- `quepaxa-core`: a three-recorder quorum tolerates one unavailable recorder and blocks when fewer than two recorders are live.
- `quepaxa-sim`: intersecting phase-2 quorums agree when the shared recorder carries the maximum prior aggregate.
- `quepaxa-sim`: majority delivery is enough to satisfy a three-recorder quorum.
- `meerkat-kv`: compare-and-swap only writes on an expected-value match.
- `meerkat-kv`: leases never move to a lower epoch, cannot transfer to another holder at the same epoch, and release requires the matching holder and epoch.
