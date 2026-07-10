# Meerkat Operations Runbook

This runbook describes the operational path supported by the current implementation. It assumes a static cluster manifest, per-node data directories, separate client and cluster tokens, per-node HMAC signing keys, and node-local TLS certificate/key files when HTTPS or mTLS listeners are enabled.

## Startup

1. Create or update the shared cluster manifest with `cluster-join`, `cluster-remove`, and `cluster-set-leader`.
2. Start each node with `--cluster-config`, `--data-dir`, `--cluster-token`, `--client-token`, `--node-signing-key`, and one `--peer-signing-key id=key` entry for each remote node. Add `--tls-cert <cert.pem> --tls-key <key.pem>` when serving HTTPS, and `--tls-client-ca-cert <ca.pem>` when clients and peers must present certificates.
3. Confirm each process serves `/health`, `/ready`, and `/metrics`.
4. Run `meerkat-node cluster-doctor --cluster-config <path>` and require `"operational": true` before admitting client traffic.

For a new cluster, list every developer-approved location as a manifest member with `region` and `zone`, then run `meerkat-node cluster-plan-placement --allowed-config <allowed.json> --replicas <odd-count> --output <cluster.json>`. Inspect the printed survivability report before provisioning. The command refuses a selection that loses quorum with one zone and refuses to replace an existing output unless `--force` is explicit.

## Health Checks

- Use `/health` for lightweight liveness and active generation reporting.
- Use `/ready` for load-balancer readiness. It returns `503` when the node does not have a known leader, durable state is invalid, or runtime configuration is not ready.
- Use `/metrics` for Prometheus-style scrape data covering peer count, quorum size, log cursors, snapshot progress, durability mode, and adaptive hedging observations.
- Use `cluster-status` for a full manifest-wide JSON report without failing the shell command.
- Use `cluster-doctor` in automation when a non-operational cluster must fail the deployment or recovery step.
- Use `--catch-up-interval-ms` to tune periodic anti-entropy catch-up. The default is 1000ms; `0` disables the background loop but leaves pre-proposal catch-up enabled.

## Tracing And Logs

- Run nodes with `RUST_LOG=meerkat_node=info,tower_http=debug` for HTTP request/response tracing.
- Use `RUST_LOG=meerkat_node=debug,tower_http=debug` only during targeted debugging, because peer RPCs and catch-up traffic can be noisy under load.
- Keep client and cluster tokens out of log aggregation queries and dashboards. The current tracing layer records request metadata and response outcomes, not request bodies.
- Correlate client retries with explicit `--request-id` values when reproducing idempotency or CAS behavior. Request IDs are retained for the most recent 1,024 applied slots; retries outside that window are treated as new requests.
- Consensus commands intentionally have no built-in total wall-clock deadline: under asynchronous delay or a lost majority they remain pending instead of converting delay into a protocol failure. Automation that needs a deadline should cancel externally and retry with the same request ID while it remains inside the retention window.
- Quorum RPC collection returns as soon as a valid majority responds and cancels losing hedged attempts, so an unresponsive minority does not hold successful operations open. Detached best-effort apply broadcasts are bounded to 30 seconds; periodic and pre-proposal catch-up repair any missed broadcast.

## TLS

- Use HTTPS peer URLs in the manifest for non-loopback deployments.
- Keep certificate and private-key paths out of the manifest; supply listener material per node with `--tls-cert` and `--tls-key`.
- Require transport client identity with `--tls-client-ca-cert <ca.pem>` on `serve`. The listener rejects TLS clients that do not present a certificate signed by that CA.
- Configure outbound node, CLI, and admin calls with global `--tls-ca-cert <ca.pem>` to trust a private CA, and `--tls-client-cert <client.pem> --tls-client-key <client-key.pem>` to present a client certificate.
- Rotate certificates by restarting the node with the new certificate/key pair, then running `cluster-doctor`.
- Keep HMAC peer signatures enabled. mTLS proves transport possession of a certificate, while HMAC peer signatures bind peer-only RPCs to configured Meerkat node IDs and keyrings.

## Manifest Reloads

1. Pre-provision verifier keys for any joining member on every existing node with `--peer-signing-key <joining-id>=<key>`.
2. Apply the manifest change with the manifest management commands.
3. Start any joining node from the updated manifest.
4. Run `cluster-show` and inspect the incremented generation.
5. Run `cluster-reload --node <url> --cluster-token <token>` on each retained running node.
6. Stop removed nodes after the retained members have reloaded.
7. Run `cluster-doctor --cluster-config <path>` and confirm every member reports the current generation.

Runtime reloads reject older manifest generations, reject new active remote members unless their verifier key material was already configured, and reject member-set jumps whose old/new majorities can be disjoint. Peer-only replication RPCs carry the sender's active generation and receivers reject stale/future generation traffic. This supports generation-fenced add/remove workflows from a manifest, but the rollout sequence is still operator-coordinated.

## Signing Key Rotation

1. Add the new verifier key beside the old key on every peer with repeated `--peer-signing-key id=key` entries.
2. Restart or reload processes according to the deployment environment.
3. Move the rotating node to the new `--node-signing-key`.
4. Run `cluster-doctor`.
5. Remove the retired verifier key after every peer has observed successful traffic from the new key.

## Snapshots And Backups

- Run `admin-snapshot --node <url> --cluster-token <token>` before maintenance that benefits from shorter replay and compacted command/recorder logs.
- Use `backup-data --id <id> --data-dir <dir> --backup-dir <dir>` only while the source node is stopped or quiesced.
- Use `restore-data --id <id> --data-dir <dir> --backup-dir <dir>` to restore into an empty data directory. Add `--force` only after confirming the target files can be replaced.
- Start the restored node and run `cluster-doctor` before returning it to service.

## Failure Checks

- If one node is down, writes can continue when a majority is reachable. Run `cluster-status` to see whether `quorum_reachable` and `quorum_ready` remain true.
- If `all_current_generation` is false, complete or roll back the manifest reload before admitting traffic.
- If `/ready` is false on a node, inspect its JSON response first, then inspect node logs around durable replay, cluster config, and peer authentication errors.
- If durable replay reports corruption, do not delete files in place. Preserve the data directory, restore the last validated backup into a new directory, and compare log cursors before restart.
