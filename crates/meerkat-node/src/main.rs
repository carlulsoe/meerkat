use std::collections::HashMap;
use std::fs;
use std::net::SocketAddr;
use std::path::Path;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use meerkat_kv::{Command, LeaseGuard, RequestId, TxnCommand};
use meerkat_node::{
    backup_node_data, fetch_cluster_status_with_tls, fetch_health_with_tls, fetch_metrics_with_tls,
    fetch_readiness_with_tls, force_remote_snapshot_with_tls, load_cluster_manifest, parse_peer,
    read_cluster_manifest, read_stale_with_tls, reload_cluster_with_tls, restore_node_data, serve,
    submit_to_any_with_tls, update_cluster_manifest, write_cluster_manifest, ClusterMember,
    NodeConfig, NodeTlsConfig, OutboundTlsConfig, Placement, DEFAULT_CATCH_UP_INTERVAL_MS,
    DEFAULT_MAX_CLIENT_REQUEST_BYTES, DEFAULT_MAX_PEER_REQUEST_BYTES,
};

#[derive(Debug, Parser)]
#[command(name = "meerkat-node")]
#[command(about = "Experimental Meerkat/QuePaxa node and client")]
struct Cli {
    #[arg(long, env = "MEERKAT_CLIENT_TOKEN", global = true)]
    token: Option<String>,
    #[arg(long, global = true)]
    request_id: Option<String>,
    #[arg(long, default_value_t = 25, global = true)]
    hedge_delay_ms: u64,
    #[arg(long, env = "MEERKAT_TLS_CA_CERT", global = true)]
    tls_ca_cert: Option<PathBuf>,
    #[arg(long, env = "MEERKAT_TLS_CLIENT_CERT", global = true)]
    tls_client_cert: Option<PathBuf>,
    #[arg(long, env = "MEERKAT_TLS_CLIENT_KEY", global = true)]
    tls_client_key: Option<PathBuf>,
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    Serve {
        #[arg(long)]
        id: u64,
        #[arg(long)]
        bind: SocketAddr,
        #[arg(long)]
        leader: Option<u64>,
        #[arg(long, env = "MEERKAT_CLUSTER_TOKEN")]
        cluster_token: String,
        #[arg(long, env = "MEERKAT_CLIENT_TOKEN")]
        client_token: String,
        #[arg(long, env = "MEERKAT_NODE_SIGNING_KEY", default_value = "")]
        node_signing_key: String,
        #[arg(long = "peer-signing-key")]
        peer_signing_keys: Vec<String>,
        #[arg(
            long,
            env = "MEERKAT_MAX_CLIENT_REQUEST_BYTES",
            default_value_t = DEFAULT_MAX_CLIENT_REQUEST_BYTES
        )]
        max_client_request_bytes: usize,
        #[arg(
            long,
            env = "MEERKAT_MAX_PEER_REQUEST_BYTES",
            default_value_t = DEFAULT_MAX_PEER_REQUEST_BYTES
        )]
        max_peer_request_bytes: usize,
        #[arg(
            long,
            env = "MEERKAT_CATCH_UP_INTERVAL_MS",
            default_value_t = DEFAULT_CATCH_UP_INTERVAL_MS
        )]
        catch_up_interval_ms: u64,
        #[arg(long)]
        data_dir: Option<PathBuf>,
        #[arg(long)]
        tls_cert: Option<PathBuf>,
        #[arg(long)]
        tls_key: Option<PathBuf>,
        #[arg(long, env = "MEERKAT_TLS_CLIENT_CA_CERT")]
        tls_client_ca_cert: Option<PathBuf>,
        #[arg(long)]
        cluster_config: Option<PathBuf>,
        #[arg(long = "peer")]
        peers: Vec<String>,
    },
    Put {
        #[arg(long = "node", required = true)]
        nodes: Vec<String>,
        key: String,
        value: String,
    },
    BatchPut {
        #[arg(long = "node", required = true)]
        nodes: Vec<String>,
        #[arg(required = true)]
        pairs: Vec<String>,
    },
    Txn {
        #[arg(long = "node", required = true)]
        nodes: Vec<String>,
        #[arg(required = true)]
        ops: Vec<String>,
    },
    Get {
        #[arg(long = "node", required = true)]
        nodes: Vec<String>,
        key: String,
    },
    Cas {
        #[arg(long = "node", required = true)]
        nodes: Vec<String>,
        key: String,
        #[arg(long)]
        expected: Option<String>,
        value: String,
    },
    LeaseAcquire {
        #[arg(long = "node", required = true)]
        nodes: Vec<String>,
        name: String,
        holder: String,
        epoch: u64,
    },
    LeaseGet {
        #[arg(long = "node", required = true)]
        nodes: Vec<String>,
        name: String,
    },
    LeaseRelease {
        #[arg(long = "node", required = true)]
        nodes: Vec<String>,
        name: String,
        holder: String,
        epoch: u64,
    },
    LeasePut {
        #[arg(long = "node", required = true)]
        nodes: Vec<String>,
        name: String,
        holder: String,
        epoch: u64,
        key: String,
        value: String,
    },
    StaleGet {
        #[arg(long)]
        node: String,
        key: String,
    },
    Health {
        #[arg(long)]
        node: String,
    },
    Ready {
        #[arg(long)]
        node: String,
    },
    Metrics {
        #[arg(long)]
        node: String,
    },
    BackupData {
        #[arg(long)]
        id: u64,
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        backup_dir: PathBuf,
    },
    RestoreData {
        #[arg(long)]
        id: u64,
        #[arg(long)]
        data_dir: PathBuf,
        #[arg(long)]
        backup_dir: PathBuf,
        #[arg(long)]
        force: bool,
    },
    ClusterShow {
        #[arg(long)]
        cluster_config: PathBuf,
    },
    ClusterPlanPlacement {
        #[arg(long)]
        allowed_config: PathBuf,
        #[arg(long)]
        replicas: usize,
        #[arg(long)]
        output: PathBuf,
        #[arg(long)]
        force: bool,
    },
    ClusterJoin {
        #[arg(long)]
        cluster_config: PathBuf,
        #[arg(long)]
        id: u64,
        #[arg(long)]
        url: String,
        #[arg(long)]
        region: Option<String>,
        #[arg(long)]
        zone: Option<String>,
    },
    ClusterRemove {
        #[arg(long)]
        cluster_config: PathBuf,
        #[arg(long)]
        id: u64,
        #[arg(long)]
        leader: Option<u64>,
    },
    ClusterSetLeader {
        #[arg(long)]
        cluster_config: PathBuf,
        #[arg(long)]
        leader: u64,
    },
    ClusterStatus {
        #[arg(long)]
        cluster_config: PathBuf,
    },
    ClusterDoctor {
        #[arg(long)]
        cluster_config: PathBuf,
    },
    ClusterReload {
        #[arg(long)]
        node: String,
        #[arg(long, env = "MEERKAT_CLUSTER_TOKEN")]
        cluster_token: String,
    },
    AdminSnapshot {
        #[arg(long)]
        node: String,
        #[arg(long, env = "MEERKAT_CLUSTER_TOKEN")]
        cluster_token: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "meerkat_node=info,tower_http=warn".into()),
        )
        .init();

    let cli = Cli::parse();
    let outbound_tls = outbound_tls_from_args(
        cli.tls_ca_cert.clone(),
        cli.tls_client_cert.clone(),
        cli.tls_client_key.clone(),
    )?;
    let request_id = RequestId(cli.request_id.unwrap_or_else(generate_request_id));
    let hedge_delay = Duration::from_millis(cli.hedge_delay_ms);

    match cli.command {
        Commands::Serve {
            id,
            bind,
            leader,
            cluster_token,
            client_token,
            node_signing_key,
            peer_signing_keys,
            max_client_request_bytes,
            max_peer_request_bytes,
            catch_up_interval_ms,
            data_dir,
            tls_cert,
            tls_key,
            tls_client_ca_cert,
            cluster_config,
            peers,
        } => {
            let cli_peers = peers
                .iter()
                .map(|peer| parse_peer(peer))
                .collect::<Result<Vec<_>>>()?;
            let cluster_config_path = cluster_config.clone();
            let (cluster_generation, manifest_leader, manifest_peers) =
                if let Some(path) = cluster_config.as_deref() {
                    load_cluster_manifest(path, id)?
                } else {
                    (0, None, Vec::new())
                };
            if !cli_peers.is_empty() && !manifest_peers.is_empty() {
                bail!("use either --cluster-config or --peer entries, not both");
            }
            let peer_signing_keys = parse_peer_signing_keys(&peer_signing_keys)?;
            let peers = if manifest_peers.is_empty() {
                cli_peers
            } else {
                manifest_peers
            };
            serve(
                NodeConfig {
                    id,
                    leader: leader.or(manifest_leader),
                    cluster_generation,
                    hedge_delay,
                    catch_up_interval: Duration::from_millis(catch_up_interval_ms),
                    cluster_token,
                    client_token,
                    node_signing_key,
                    peer_signing_keys,
                    max_client_request_bytes,
                    max_peer_request_bytes,
                    data_dir,
                    cluster_config_path,
                    outbound_tls: outbound_tls.clone(),
                    peers,
                },
                bind,
                tls_config_from_args(tls_cert, tls_key, tls_client_ca_cert)?,
            )
            .await
        }
        Commands::Put { nodes, key, value } => {
            print_response(
                submit_to_any_with_tls(
                    &nodes,
                    required_token(cli.token.as_deref())?,
                    request_id,
                    Command::Put { key, value },
                    hedge_delay,
                    &outbound_tls,
                )
                .await,
            );
            Ok(())
        }
        Commands::BatchPut { nodes, pairs } => {
            let commands = pairs
                .into_iter()
                .map(|pair| {
                    let (key, value) = pair
                        .split_once('=')
                        .ok_or_else(|| anyhow::anyhow!("batch-put entries must be key=value"))?;
                    Ok(Command::Put {
                        key: key.to_string(),
                        value: value.to_string(),
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            print_response(
                submit_to_any_with_tls(
                    &nodes,
                    required_token(cli.token.as_deref())?,
                    request_id,
                    Command::Batch { commands },
                    hedge_delay,
                    &outbound_tls,
                )
                .await,
            );
            Ok(())
        }
        Commands::Txn { nodes, ops } => {
            let commands = ops
                .iter()
                .map(|op| parse_txn_op(op))
                .collect::<Result<Vec<_>>>()?;
            print_response(
                submit_to_any_with_tls(
                    &nodes,
                    required_token(cli.token.as_deref())?,
                    request_id,
                    Command::Transaction { commands },
                    hedge_delay,
                    &outbound_tls,
                )
                .await,
            );
            Ok(())
        }
        Commands::Get { nodes, key } => {
            print_response(
                submit_to_any_with_tls(
                    &nodes,
                    required_token(cli.token.as_deref())?,
                    request_id,
                    Command::Get { key },
                    hedge_delay,
                    &outbound_tls,
                )
                .await,
            );
            Ok(())
        }
        Commands::Cas {
            nodes,
            key,
            expected,
            value,
        } => {
            print_response(
                submit_to_any_with_tls(
                    &nodes,
                    required_token(cli.token.as_deref())?,
                    request_id,
                    Command::CompareAndSwap {
                        key,
                        expected,
                        value,
                    },
                    hedge_delay,
                    &outbound_tls,
                )
                .await,
            );
            Ok(())
        }
        Commands::LeaseAcquire {
            nodes,
            name,
            holder,
            epoch,
        } => {
            print_response(
                submit_to_any_with_tls(
                    &nodes,
                    required_token(cli.token.as_deref())?,
                    request_id,
                    Command::AcquireLease {
                        name,
                        holder,
                        epoch,
                    },
                    hedge_delay,
                    &outbound_tls,
                )
                .await,
            );
            Ok(())
        }
        Commands::LeaseGet { nodes, name } => {
            print_response(
                submit_to_any_with_tls(
                    &nodes,
                    required_token(cli.token.as_deref())?,
                    request_id,
                    Command::GetLease { name },
                    hedge_delay,
                    &outbound_tls,
                )
                .await,
            );
            Ok(())
        }
        Commands::LeaseRelease {
            nodes,
            name,
            holder,
            epoch,
        } => {
            print_response(
                submit_to_any_with_tls(
                    &nodes,
                    required_token(cli.token.as_deref())?,
                    request_id,
                    Command::ReleaseLease {
                        name,
                        holder,
                        epoch,
                    },
                    hedge_delay,
                    &outbound_tls,
                )
                .await,
            );
            Ok(())
        }
        Commands::LeasePut {
            nodes,
            name,
            holder,
            epoch,
            key,
            value,
        } => {
            print_response(
                submit_to_any_with_tls(
                    &nodes,
                    required_token(cli.token.as_deref())?,
                    request_id,
                    Command::PutIfLease {
                        key,
                        value,
                        lease: LeaseGuard {
                            name,
                            holder,
                            epoch,
                        },
                    },
                    hedge_delay,
                    &outbound_tls,
                )
                .await,
            );
            Ok(())
        }
        Commands::StaleGet { node, key } => {
            println!(
                "{:?}",
                read_stale_with_tls(
                    &node,
                    required_token(cli.token.as_deref())?,
                    &key,
                    &outbound_tls,
                )
                .await?
            );
            Ok(())
        }
        Commands::Health { node } => {
            println!("{:#?}", fetch_health_with_tls(&node, &outbound_tls).await?);
            Ok(())
        }
        Commands::Ready { node } => {
            println!(
                "{:#?}",
                fetch_readiness_with_tls(&node, &outbound_tls).await?
            );
            Ok(())
        }
        Commands::Metrics { node } => {
            print!("{}", fetch_metrics_with_tls(&node, &outbound_tls).await?);
            Ok(())
        }
        Commands::BackupData {
            id,
            data_dir,
            backup_dir,
        } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&backup_node_data(id, data_dir, backup_dir)?)?
            );
            Ok(())
        }
        Commands::RestoreData {
            id,
            data_dir,
            backup_dir,
            force,
        } => {
            println!(
                "{}",
                serde_json::to_string_pretty(&restore_node_data(id, data_dir, backup_dir, force)?)?
            );
            Ok(())
        }
        Commands::ClusterShow { cluster_config } => {
            let manifest = read_cluster_manifest(cluster_config)?;
            manifest.validate_static()?;
            println!("{}", serde_json::to_string_pretty(&manifest)?);
            Ok(())
        }
        Commands::ClusterPlanPlacement {
            allowed_config,
            replicas,
            output,
            force,
        } => {
            if paths_refer_to_same_file(&allowed_config, &output)? {
                bail!("--output must differ from --allowed-config");
            }
            if output.exists() && !force {
                bail!(
                    "placement output {} already exists; pass --force to replace it",
                    output.display()
                );
            }
            let allowed = read_cluster_manifest(&allowed_config)?;
            let plan = allowed.plan_placement(replicas)?;
            write_cluster_manifest(&output, &plan.manifest)?;
            println!("{}", serde_json::to_string_pretty(&plan)?);
            Ok(())
        }
        Commands::ClusterJoin {
            cluster_config,
            id,
            url,
            region,
            zone,
        } => {
            let manifest = update_cluster_manifest(&cluster_config, |manifest| {
                manifest.add_member(ClusterMember {
                    id,
                    url,
                    placement: placement_from_args(region, zone),
                })
            })?;
            println!("{}", serde_json::to_string_pretty(&manifest)?);
            Ok(())
        }
        Commands::ClusterRemove {
            cluster_config,
            id,
            leader,
        } => {
            let manifest = update_cluster_manifest(&cluster_config, |manifest| {
                manifest.remove_member(id, leader)
            })?;
            println!("{}", serde_json::to_string_pretty(&manifest)?);
            Ok(())
        }
        Commands::ClusterSetLeader {
            cluster_config,
            leader,
        } => {
            let manifest =
                update_cluster_manifest(&cluster_config, |manifest| manifest.set_leader(leader))?;
            println!("{}", serde_json::to_string_pretty(&manifest)?);
            Ok(())
        }
        Commands::ClusterStatus { cluster_config } => {
            let manifest = read_cluster_manifest(&cluster_config)?;
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &fetch_cluster_status_with_tls(&manifest, &outbound_tls).await?
                )?
            );
            Ok(())
        }
        Commands::ClusterDoctor { cluster_config } => {
            let manifest = read_cluster_manifest(&cluster_config)?;
            let status = fetch_cluster_status_with_tls(&manifest, &outbound_tls).await?;
            println!("{}", serde_json::to_string_pretty(&status)?);
            if !status.operational {
                bail!(
                    "cluster is not operational: quorum_reachable={}, quorum_ready={}, all_current_generation={}",
                    status.quorum_reachable,
                    status.quorum_ready,
                    status.all_current_generation
                );
            }
            Ok(())
        }
        Commands::ClusterReload {
            node,
            cluster_token,
        } => {
            println!(
                "{:#?}",
                reload_cluster_with_tls(&node, &cluster_token, &outbound_tls).await?
            );
            Ok(())
        }
        Commands::AdminSnapshot {
            node,
            cluster_token,
        } => {
            println!(
                "{:#?}",
                force_remote_snapshot_with_tls(&node, &cluster_token, &outbound_tls).await?
            );
            Ok(())
        }
    }
}

fn placement_from_args(region: Option<String>, zone: Option<String>) -> Option<Placement> {
    if region.is_none() && zone.is_none() {
        None
    } else {
        Some(Placement { region, zone })
    }
}

fn paths_refer_to_same_file(input: &Path, output: &Path) -> Result<bool> {
    let input = fs::canonicalize(input)
        .with_context(|| format!("canonicalize input path {}", input.display()))?;
    let output = if output.exists() {
        fs::canonicalize(output)
            .with_context(|| format!("canonicalize output path {}", output.display()))?
    } else {
        let parent = output
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let parent = fs::canonicalize(parent)
            .with_context(|| format!("canonicalize output directory {}", parent.display()))?;
        let name = output
            .file_name()
            .ok_or_else(|| anyhow::anyhow!("output path {} has no file name", output.display()))?;
        parent.join(name)
    };
    Ok(input == output)
}

fn parse_peer_signing_key(raw: &str) -> Result<(u64, String)> {
    let (id, key) = raw
        .split_once('=')
        .ok_or_else(|| anyhow::anyhow!("peer signing keys must be formatted as id=key"))?;
    let id = id
        .parse()
        .with_context(|| format!("parse peer signing key id in {raw}"))?;
    Ok((id, key.to_string()))
}

fn parse_peer_signing_keys(raws: &[String]) -> Result<HashMap<u64, Vec<String>>> {
    let mut parsed = HashMap::with_capacity(raws.len());
    for raw in raws {
        let (id, key) = parse_peer_signing_key(raw)?;
        let keys = parsed.entry(id).or_insert_with(Vec::new);
        if keys.iter().any(|existing| existing == &key) {
            bail!("duplicate peer signing key for node id {id}");
        }
        keys.push(key);
    }
    Ok(parsed)
}

fn tls_config_from_args(
    cert_path: Option<PathBuf>,
    key_path: Option<PathBuf>,
    client_ca_cert_path: Option<PathBuf>,
) -> Result<Option<NodeTlsConfig>> {
    match (cert_path, key_path, client_ca_cert_path) {
        (Some(cert_path), Some(key_path), client_ca_cert_path) => Ok(Some(NodeTlsConfig {
            cert_path,
            key_path,
            client_ca_cert_path,
        })),
        (None, None, None) => Ok(None),
        (None, None, Some(_)) => bail!("--tls-client-ca-cert requires --tls-cert and --tls-key"),
        (Some(_), None, _) => bail!("--tls-cert requires --tls-key"),
        (None, Some(_), _) => bail!("--tls-key requires --tls-cert"),
    }
}

fn outbound_tls_from_args(
    ca_cert_path: Option<PathBuf>,
    client_cert_path: Option<PathBuf>,
    client_key_path: Option<PathBuf>,
) -> Result<OutboundTlsConfig> {
    match (&client_cert_path, &client_key_path) {
        (Some(_), Some(_)) | (None, None) => Ok(OutboundTlsConfig {
            ca_cert_path,
            client_cert_path,
            client_key_path,
        }),
        (Some(_), None) => bail!("--tls-client-cert requires --tls-client-key"),
        (None, Some(_)) => bail!("--tls-client-key requires --tls-client-cert"),
    }
}

fn required_token(token: Option<&str>) -> Result<&str> {
    token
        .ok_or_else(|| anyhow::anyhow!("client token required via --token or MEERKAT_CLIENT_TOKEN"))
}

fn generate_request_id() -> String {
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or_default();
    format!("{}:{timestamp}", std::process::id())
}

fn parse_txn_op(raw: &str) -> Result<TxnCommand> {
    if let Some(pair) = raw.strip_prefix("put:") {
        let (key, value) = pair
            .split_once('=')
            .ok_or_else(|| anyhow::anyhow!("txn put entries must be put:key=value"))?;
        return Ok(TxnCommand::Put {
            key: key.to_string(),
            value: value.to_string(),
        });
    }

    if let Some(rest) = raw.strip_prefix("cas:") {
        let (key, check) = rest
            .split_once(':')
            .ok_or_else(|| anyhow::anyhow!("txn cas entries must be cas:key:expected=value"))?;
        let (expected, value) = check
            .split_once('=')
            .ok_or_else(|| anyhow::anyhow!("txn cas entries must be cas:key:expected=value"))?;
        return Ok(TxnCommand::CompareAndSwap {
            key: key.to_string(),
            expected: parse_optional_value(expected),
            value: value.to_string(),
        });
    }

    if let Some(rest) = raw.strip_prefix("lease-put:") {
        let mut parts = rest.splitn(4, ':');
        let name = parts.next().ok_or_else(|| {
            anyhow::anyhow!("txn lease-put entries must be lease-put:name:holder:epoch:key=value")
        })?;
        let holder = parts.next().ok_or_else(|| {
            anyhow::anyhow!("txn lease-put entries must be lease-put:name:holder:epoch:key=value")
        })?;
        let epoch = parts
            .next()
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "txn lease-put entries must be lease-put:name:holder:epoch:key=value"
                )
            })?
            .parse()
            .with_context(|| {
                format!("txn lease-put entries must include a numeric epoch in {raw}")
            })?;
        let pair = parts.next().ok_or_else(|| {
            anyhow::anyhow!("txn lease-put entries must be lease-put:name:holder:epoch:key=value")
        })?;
        let (key, value) = pair.split_once('=').ok_or_else(|| {
            anyhow::anyhow!("txn lease-put entries must be lease-put:name:holder:epoch:key=value")
        })?;
        return Ok(TxnCommand::PutIfLease {
            key: key.to_string(),
            value: value.to_string(),
            lease: LeaseGuard {
                name: name.to_string(),
                holder: holder.to_string(),
                epoch,
            },
        });
    }

    Err(anyhow::anyhow!(
        "txn entries must be put:key=value, cas:key:expected=value, or lease-put:name:holder:epoch:key=value"
    ))
}

fn parse_optional_value(raw: &str) -> Option<String> {
    if raw == "_" {
        None
    } else {
        Some(raw.to_string())
    }
}

fn print_response<T: std::fmt::Debug>(response: Result<T>) {
    match response {
        Ok(response) => println!("{response:#?}"),
        Err(error) => {
            eprintln!("{error:#}");
            std::process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serve_allows_self_only_config_without_signing_key() {
        let cli = Cli::try_parse_from([
            "meerkat-node",
            "serve",
            "--id",
            "1",
            "--bind",
            "127.0.0.1:7201",
            "--cluster-token",
            "cluster",
            "--client-token",
            "client",
            "--peer",
            "1=http://127.0.0.1:7201",
        ])
        .unwrap();

        let Commands::Serve {
            node_signing_key, ..
        } = cli.command
        else {
            panic!("expected serve command");
        };
        assert!(node_signing_key.is_empty());
    }

    #[test]
    fn parses_tls_config_pair() {
        let config = tls_config_from_args(
            Some("cert.pem".into()),
            Some("key.pem".into()),
            Some("ca.pem".into()),
        )
        .unwrap()
        .unwrap();

        assert_eq!(
            config,
            NodeTlsConfig {
                cert_path: "cert.pem".into(),
                key_path: "key.pem".into(),
                client_ca_cert_path: Some("ca.pem".into()),
            }
        );
    }

    #[test]
    fn rejects_partial_tls_config() {
        let error = tls_config_from_args(Some("cert.pem".into()), None, None).unwrap_err();
        assert!(error.to_string().contains("--tls-cert requires --tls-key"));

        let error = tls_config_from_args(None, Some("key.pem".into()), None).unwrap_err();
        assert!(error.to_string().contains("--tls-key requires --tls-cert"));

        let error = tls_config_from_args(None, None, Some("ca.pem".into())).unwrap_err();
        assert!(error
            .to_string()
            .contains("--tls-client-ca-cert requires --tls-cert and --tls-key"));
    }

    #[test]
    fn parses_outbound_tls_config() {
        let config = outbound_tls_from_args(
            Some("ca.pem".into()),
            Some("client.pem".into()),
            Some("client-key.pem".into()),
        )
        .unwrap();

        assert_eq!(
            config,
            OutboundTlsConfig {
                ca_cert_path: Some("ca.pem".into()),
                client_cert_path: Some("client.pem".into()),
                client_key_path: Some("client-key.pem".into()),
            }
        );
    }

    #[test]
    fn rejects_partial_outbound_tls_config() {
        let error = outbound_tls_from_args(None, Some("client.pem".into()), None).unwrap_err();
        assert!(error
            .to_string()
            .contains("--tls-client-cert requires --tls-client-key"));

        let error = outbound_tls_from_args(None, None, Some("client-key.pem".into())).unwrap_err();
        assert!(error
            .to_string()
            .contains("--tls-client-key requires --tls-client-cert"));
    }

    #[test]
    fn parses_repeated_peer_signing_keys_for_rotation() {
        let keys = parse_peer_signing_keys(&[
            "2=old-node-2-key".into(),
            "2=current-node-2-key".into(),
            "3=node-3-key".into(),
        ])
        .unwrap();

        assert_eq!(
            keys.get(&2).unwrap(),
            &vec![
                "old-node-2-key".to_string(),
                "current-node-2-key".to_string()
            ]
        );
        assert_eq!(keys.get(&3).unwrap(), &vec!["node-3-key".to_string()]);
    }

    #[test]
    fn parses_automatic_placement_command() {
        let cli = Cli::try_parse_from([
            "meerkat-node",
            "cluster-plan-placement",
            "--allowed-config",
            "allowed.json",
            "--replicas",
            "5",
            "--output",
            "cluster.json",
        ])
        .unwrap();

        assert!(matches!(
            cli.command,
            Commands::ClusterPlanPlacement {
                allowed_config,
                replicas: 5,
                output,
                force: false,
            } if allowed_config == PathBuf::from("allowed.json")
                && output == PathBuf::from("cluster.json")
        ));
    }

    #[test]
    fn placement_output_cannot_alias_its_allowed_location_input() {
        let dir = tempfile::tempdir().unwrap();
        let input = dir.path().join("allowed.json");
        fs::write(&input, "{}").unwrap();
        let dotted_alias = dir.path().join(".").join("allowed.json");

        assert!(paths_refer_to_same_file(&input, &dotted_alias).unwrap());
        assert!(paths_refer_to_same_file(&input, &input).unwrap());
        #[cfg(unix)]
        {
            let symlink = dir.path().join("allowed-link.json");
            std::os::unix::fs::symlink(&input, &symlink).unwrap();
            assert!(paths_refer_to_same_file(&input, &symlink).unwrap());
        }
        assert!(!paths_refer_to_same_file(&input, &dir.path().join("cluster.json")).unwrap());
    }

    #[test]
    fn rejects_duplicate_peer_signing_key_value() {
        let result =
            parse_peer_signing_keys(&["2=same-node-2-key".into(), "2=same-node-2-key".into()]);

        assert!(result.is_err());
    }

    #[test]
    fn parses_transaction_lease_put_operation() {
        assert_eq!(
            parse_txn_op("lease-put:writer:node-a:7:key=value").unwrap(),
            TxnCommand::PutIfLease {
                key: "key".into(),
                value: "value".into(),
                lease: LeaseGuard {
                    name: "writer".into(),
                    holder: "node-a".into(),
                    epoch: 7,
                },
            }
        );
    }
}
