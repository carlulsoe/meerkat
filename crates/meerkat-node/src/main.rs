use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};
use meerkat_kv::Command;
use meerkat_node::{fetch_health, parse_peer, read_stale, serve, submit, NodeConfig};

#[derive(Debug, Parser)]
#[command(name = "meerkat-node")]
#[command(about = "Experimental Meerkat/QuePaxa node and client")]
struct Cli {
    #[arg(long, env = "MEERKAT_CLIENT_TOKEN", global = true)]
    token: Option<String>,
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
        #[arg(long)]
        data_dir: Option<PathBuf>,
        #[arg(long = "peer", required = true)]
        peers: Vec<String>,
    },
    Put {
        #[arg(long)]
        node: String,
        key: String,
        value: String,
    },
    Get {
        #[arg(long)]
        node: String,
        key: String,
    },
    Cas {
        #[arg(long)]
        node: String,
        key: String,
        #[arg(long)]
        expected: Option<String>,
        value: String,
    },
    LeaseAcquire {
        #[arg(long)]
        node: String,
        name: String,
        holder: String,
        epoch: u64,
    },
    LeaseRelease {
        #[arg(long)]
        node: String,
        name: String,
        holder: String,
        epoch: u64,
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

    match cli.command {
        Commands::Serve {
            id,
            bind,
            leader,
            cluster_token,
            client_token,
            data_dir,
            peers,
        } => {
            let peers = peers
                .iter()
                .map(|peer| parse_peer(peer))
                .collect::<Result<Vec<_>>>()?;
            serve(
                NodeConfig {
                    id,
                    leader,
                    cluster_token,
                    client_token,
                    data_dir,
                    peers,
                },
                bind,
            )
            .await
        }
        Commands::Put { node, key, value } => {
            print_response(
                submit(
                    &node,
                    required_token(cli.token.as_deref())?,
                    Command::Put { key, value },
                )
                .await,
            );
            Ok(())
        }
        Commands::Get { node, key } => {
            print_response(
                submit(
                    &node,
                    required_token(cli.token.as_deref())?,
                    Command::Get { key },
                )
                .await,
            );
            Ok(())
        }
        Commands::Cas {
            node,
            key,
            expected,
            value,
        } => {
            print_response(
                submit(
                    &node,
                    required_token(cli.token.as_deref())?,
                    Command::CompareAndSwap {
                        key,
                        expected,
                        value,
                    },
                )
                .await,
            );
            Ok(())
        }
        Commands::LeaseAcquire {
            node,
            name,
            holder,
            epoch,
        } => {
            print_response(
                submit(
                    &node,
                    required_token(cli.token.as_deref())?,
                    Command::AcquireLease {
                        name,
                        holder,
                        epoch,
                    },
                )
                .await,
            );
            Ok(())
        }
        Commands::LeaseRelease {
            node,
            name,
            holder,
            epoch,
        } => {
            print_response(
                submit(
                    &node,
                    required_token(cli.token.as_deref())?,
                    Command::ReleaseLease {
                        name,
                        holder,
                        epoch,
                    },
                )
                .await,
            );
            Ok(())
        }
        Commands::StaleGet { node, key } => {
            println!(
                "{:?}",
                read_stale(&node, required_token(cli.token.as_deref())?, &key).await?
            );
            Ok(())
        }
        Commands::Health { node } => {
            println!("{:#?}", fetch_health(&node).await?);
            Ok(())
        }
    }
}

fn required_token(token: Option<&str>) -> Result<&str> {
    token
        .ok_or_else(|| anyhow::anyhow!("client token required via --token or MEERKAT_CLIENT_TOKEN"))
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
