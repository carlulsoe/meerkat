use std::cmp::Reverse;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::convert::Infallible;
use std::fs::{self, OpenOptions};
use std::future::Future;
use std::io::{BufRead, BufReader, Write};
use std::net::SocketAddr;
use std::path::{Path as FsPath, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{anyhow, bail, Context, Result};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{header::CONTENT_TYPE, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post, MethodRouter};
use axum::{Json, Router};
use futures_util::stream::{FuturesUnordered, StreamExt};
use hmac::{Hmac, Mac};
use meerkat_kv::{Command, CommandResult, KvState, RequestId};
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use quepaxa_core::{
    NodeId, Priority, Proposal, RecordReply, Recorder, Slot, Step, FIRST_ROUND_STEP,
};
use rand::{rngs::OsRng, RngCore};
use reqwest::Client;
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use rustls_pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use serde::de::{DeserializeOwned, Error as _};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::sync::{oneshot, Mutex, Semaphore};
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::trace::TraceLayer;

type HmacSha256 = Hmac<Sha256>;

const DURABLE_FORMAT_VERSION: u32 = 1;
const HIGHEST_PRIORITY: Priority = u64::MAX;
const DECISION_BATCH_LIMIT: usize = 256;
const CLIENT_BATCH_LIMIT: usize = 16;
const CLIENT_BATCH_WINDOW: Duration = Duration::from_millis(10);
const CLIENT_PIPELINE_LIMIT: usize = 8;
const HEDGE_EPOCH_COMMANDS: u64 = 8;
const BEST_EFFORT_APPLY_TIMEOUT: Duration = Duration::from_secs(30);
const SNAPSHOT_INTERVAL: Slot = 8;
const RETAIN_APPLIED_SLOTS: u64 = 1024;
const PEER_SIGNATURE_WINDOW: Duration = Duration::from_secs(5 * 60);
const PEER_REQUEST_HEADROOM_BYTES: usize = 64 * 1024;
pub const DEFAULT_MAX_CLIENT_REQUEST_BYTES: usize = 1024 * 1024;
pub const DEFAULT_MAX_PEER_REQUEST_BYTES: usize = 2 * 1024 * 1024;
pub const DEFAULT_CATCH_UP_INTERVAL_MS: u64 = 1_000;
static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Peer {
    pub id: NodeId,
    pub url: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Placement {
    pub region: Option<String>,
    pub zone: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ClusterMember {
    pub id: NodeId,
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub placement: Option<Placement>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ClusterManifest {
    #[serde(default)]
    pub generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub leader: Option<NodeId>,
    pub members: Vec<ClusterMember>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct PlacementPlan {
    pub manifest: ClusterManifest,
    pub replica_count: usize,
    pub tolerated_replica_faults: usize,
    pub quorum_size: usize,
    pub distinct_regions: usize,
    pub distinct_zones: usize,
    pub survives_any_single_region_loss: bool,
    pub survives_any_single_zone_loss: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct BatchId(String);

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub enum ConsensusValue {
    Command(Command),
    Batch(BatchId),
}

#[derive(Deserialize)]
enum TaggedConsensusValue {
    Command(Command),
    Batch(BatchId),
}

impl<'de> Deserialize<'de> for ConsensusValue {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = serde_json::Value::deserialize(deserializer)?;
        if let Ok(tagged) = serde_json::from_value::<TaggedConsensusValue>(value.clone()) {
            return Ok(match tagged {
                TaggedConsensusValue::Command(command) => Self::Command(command),
                TaggedConsensusValue::Batch(id) => Self::Batch(id),
            });
        }
        serde_json::from_value::<Command>(value)
            .map(Self::Command)
            .map_err(D::Error::custom)
    }
}

#[derive(Clone, Debug)]
pub struct NodeConfig {
    pub id: NodeId,
    pub leader: Option<NodeId>,
    pub cluster_generation: u64,
    pub hedge_delay: Duration,
    pub catch_up_interval: Duration,
    pub cluster_token: String,
    pub client_token: String,
    pub node_signing_key: String,
    pub peer_signing_keys: HashMap<NodeId, Vec<String>>,
    pub max_client_request_bytes: usize,
    pub max_peer_request_bytes: usize,
    pub data_dir: Option<PathBuf>,
    pub cluster_config_path: Option<PathBuf>,
    pub outbound_tls: OutboundTlsConfig,
    pub peers: Vec<Peer>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NodeTlsConfig {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
    pub client_ca_cert_path: Option<PathBuf>,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct OutboundTlsConfig {
    pub ca_cert_path: Option<PathBuf>,
    pub client_cert_path: Option<PathBuf>,
    pub client_key_path: Option<PathBuf>,
}

#[derive(Clone)]
pub struct AppState {
    config: Arc<StdMutex<NodeConfig>>,
    client: Client,
    inner: Arc<Mutex<NodeState>>,
    client_batcher: Arc<Mutex<ClientBatcher>>,
    proposal_pipeline: Arc<Semaphore>,
    hedge_observations: Arc<StdMutex<HedgeObservations>>,
}

#[derive(Default)]
struct ClientBatcher {
    queue: VecDeque<QueuedClientCommand>,
    draining: bool,
}

struct QueuedClientCommand {
    command: Command,
    priority_leader: bool,
    reply: oneshot::Sender<ClientBatchResult>,
}

type ClientBatchResult = std::result::Result<ClientResponse, String>;

#[derive(Clone, Debug)]
struct NodeState {
    recorder: Recorder<ConsensusValue>,
    kv: KvState,
    batch_contents: HashMap<BatchId, Command>,
    active_batch_ids: HashSet<BatchId>,
    recorded_batch_ids: HashMap<BatchId, Slot>,
    decided: BTreeMap<Slot, Command>,
    applied_commands: BTreeMap<Slot, Command>,
    applied_results: BTreeMap<Slot, CommandResult>,
    snapshot_path: Option<PathBuf>,
    command_log_path: Option<PathBuf>,
    record_log_path: Option<PathBuf>,
    persisted_slots: HashSet<Slot>,
    last_snapshot_next_apply: Slot,
    next_apply: Slot,
    next_propose: Slot,
}

#[derive(Debug)]
struct HedgeAttemptSuccess {
    peer_id: NodeId,
    response: ClientResponse,
    elapsed: Duration,
}

#[derive(Clone, Debug, Default)]
struct HedgeObservations {
    peers: HashMap<NodeId, HedgePeerStats>,
    schedule_uses: u64,
}

#[derive(Clone, Debug, Default)]
struct HedgePeerStats {
    successes: u64,
    failures: u64,
    latency_score_micros: u128,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RecordRequest {
    pub slot: Slot,
    pub step: Step,
    pub proposal: Proposal<ConsensusValue>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct DurableRecordRequest {
    #[serde(flatten)]
    request: RecordRequest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    batch_content: Option<BatchContent>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct PeerRecordRequest {
    #[serde(default, skip_serializing_if = "is_zero")]
    cluster_generation: u64,
    #[serde(flatten)]
    request: RecordRequest,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ClientCommand {
    pub request_id: RequestId,
    pub command: Command,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct PeerClientCommand {
    #[serde(default, skip_serializing_if = "is_zero")]
    cluster_generation: u64,
    #[serde(default, skip_serializing_if = "is_false")]
    priority_leader: bool,
    #[serde(flatten)]
    request: ClientCommand,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct BatchContent {
    id: BatchId,
    command: Command,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct PeerBatchContent {
    #[serde(default, skip_serializing_if = "is_zero")]
    cluster_generation: u64,
    content: BatchContent,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct BatchFetchRequest {
    #[serde(default, skip_serializing_if = "is_zero")]
    cluster_generation: u64,
    id: BatchId,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ClientResponse {
    pub slot: Slot,
    pub decided: Command,
    pub result: CommandResult,
    pub fast_path: bool,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ApplyRequest {
    pub slot: Slot,
    pub command: Command,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct PeerApplyRequest {
    #[serde(default, skip_serializing_if = "is_zero")]
    cluster_generation: u64,
    #[serde(flatten)]
    request: ApplyRequest,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct DecisionBatch {
    #[serde(default)]
    pub cluster_generation: u64,
    pub from: Slot,
    pub next_apply: Slot,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<NodeSnapshot>,
    pub decisions: Vec<ApplyRequest>,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct DecisionQuery {
    #[serde(default)]
    cluster_generation: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Health {
    pub id: NodeId,
    pub cluster_generation: u64,
    pub next_apply: Slot,
    pub next_propose: Slot,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Readiness {
    pub ready: bool,
    pub id: NodeId,
    pub cluster_generation: u64,
    pub peer_count: usize,
    pub quorum_size: usize,
    pub leader: Option<NodeId>,
    pub leader_known: bool,
    pub durable: bool,
    pub next_apply: Slot,
    pub next_propose: Slot,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ReloadClusterResponse {
    pub previous_generation: u64,
    pub current_generation: u64,
    pub reloaded: bool,
    pub peer_count: usize,
    pub leader: Option<NodeId>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NodeDataBackupReport {
    pub node_id: NodeId,
    pub backup_format_version: u32,
    pub files: Vec<String>,
    pub next_apply: Slot,
    pub next_propose: Slot,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SnapshotResponse {
    pub node_id: NodeId,
    pub durable: bool,
    pub snapshot_written: bool,
    pub next_apply: Slot,
    pub next_propose: Slot,
    pub last_snapshot_next_apply: Slot,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ClusterStatusReport {
    pub cluster_generation: u64,
    pub expected_peer_count: usize,
    pub quorum_size: usize,
    pub reachable_count: usize,
    pub ready_count: usize,
    pub current_generation_count: usize,
    pub quorum_reachable: bool,
    pub quorum_ready: bool,
    pub all_current_generation: bool,
    pub operational: bool,
    pub members: Vec<ClusterMemberStatus>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ClusterMemberStatus {
    pub id: NodeId,
    pub url: String,
    pub reachable: bool,
    pub ready: bool,
    pub current_generation: bool,
    pub health: Option<Health>,
    pub readiness: Option<Readiness>,
    pub error: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct NodeSnapshot {
    next_apply: Slot,
    next_propose: Slot,
    kv: KvState,
    #[serde(default)]
    batch_contents: HashMap<BatchId, Command>,
    decided: BTreeMap<Slot, Command>,
    applied_commands: BTreeMap<Slot, Command>,
    applied_results: BTreeMap<Slot, CommandResult>,
}

#[derive(Debug, Deserialize)]
struct DurableEnvelope {
    version: u32,
    checksum: u64,
    payload: String,
}

#[derive(Debug, Serialize)]
struct DurableEnvelopeRef<'a> {
    version: u32,
    checksum: u64,
    payload: &'a str,
}

impl AppState {
    pub fn new(config: NodeConfig) -> Result<Self> {
        validate_node_config(&config)?;
        let node_state = load_node_state(config.id, config.data_dir.as_deref())?;
        let outbound_tls = config.outbound_tls.clone();

        Ok(Self {
            inner: Arc::new(Mutex::new(node_state)),
            config: Arc::new(StdMutex::new(config)),
            client_batcher: Arc::new(Mutex::new(ClientBatcher::default())),
            proposal_pipeline: Arc::new(Semaphore::new(CLIENT_PIPELINE_LIMIT)),
            hedge_observations: Arc::new(StdMutex::new(HedgeObservations::default())),
            client: build_http_client(Duration::ZERO, &outbound_tls)
                .context("build HTTP client")?,
        })
    }

    pub fn router(self) -> Router {
        let config = self.config();
        let max_client_request_bytes = config.max_client_request_bytes;
        let max_peer_request_bytes = config.max_peer_request_bytes;
        Router::new()
            .route("/health", get(health))
            .route("/ready", get(ready))
            .route("/metrics", get(metrics))
            .route("/record", limited(post(record), max_peer_request_bytes))
            .route("/batch", limited(post(store_batch), max_peer_request_bytes))
            .route(
                "/batch/fetch",
                limited(post(fetch_batch), max_peer_request_bytes),
            )
            .route("/command", limited(post(command), max_client_request_bytes))
            .route(
                "/command/local",
                limited(post(command_local), max_peer_request_bytes),
            )
            .route("/apply", limited(post(apply), max_peer_request_bytes))
            .route("/decisions/{from}", get(decisions))
            .route(
                "/admin/reload-cluster",
                limited(post(reload_cluster_handler), max_peer_request_bytes),
            )
            .route(
                "/admin/snapshot",
                limited(post(snapshot_handler), max_peer_request_bytes),
            )
            .route("/stale/{key}", get(stale_get))
            .layer(TraceLayer::new_for_http())
            .with_state(self)
    }

    fn config(&self) -> NodeConfig {
        self.config
            .lock()
            .expect("node config lock poisoned")
            .clone()
    }

    async fn readiness(&self) -> Readiness {
        let config = self.config();
        let inner = self.inner.lock().await;
        let peer_count = config.peers.len();
        let quorum_size = quorum_size(peer_count);
        let leader_known = config
            .leader
            .is_none_or(|leader| config.peers.iter().any(|peer| peer.id == leader));
        let cursors_valid = inner.next_propose >= inner.next_apply;
        Readiness {
            ready: peer_count > 0 && leader_known && cursors_valid,
            id: config.id,
            cluster_generation: config.cluster_generation,
            peer_count,
            quorum_size,
            leader: config.leader,
            leader_known,
            durable: config.data_dir.is_some(),
            next_apply: inner.next_apply,
            next_propose: inner.next_propose,
        }
    }

    async fn metrics_text(&self) -> String {
        let config = self.config();
        let inner = self.inner.lock().await;
        let next_apply = inner.next_apply;
        let next_propose = inner.next_propose;
        let pending_decisions = inner.decided.len();
        let applied_commands = inner.applied_commands.len();
        let applied_results = inner.applied_results.len();
        let last_snapshot_next_apply = inner.last_snapshot_next_apply;
        drop(inner);

        let observations = self
            .hedge_observations
            .lock()
            .expect("hedge observations lock poisoned")
            .peers
            .clone();
        let mut body = String::new();
        body.push_str("# HELP meerkat_node_info Static node identity and cluster generation.\n");
        body.push_str("# TYPE meerkat_node_info gauge\n");
        body.push_str(&format!(
            "meerkat_node_info{{node_id=\"{}\",cluster_generation=\"{}\"}} 1\n",
            config.id, config.cluster_generation
        ));
        body.push_str("# HELP meerkat_cluster_generation Active cluster manifest generation.\n");
        body.push_str("# TYPE meerkat_cluster_generation gauge\n");
        body.push_str(&format!(
            "meerkat_cluster_generation {}\n",
            config.cluster_generation
        ));
        body.push_str(
            "# HELP meerkat_peer_count Configured cluster peer count including this node.\n",
        );
        body.push_str("# TYPE meerkat_peer_count gauge\n");
        body.push_str(&format!("meerkat_peer_count {}\n", config.peers.len()));
        body.push_str("# HELP meerkat_quorum_size Majority quorum size for configured peers.\n");
        body.push_str("# TYPE meerkat_quorum_size gauge\n");
        body.push_str(&format!(
            "meerkat_quorum_size {}\n",
            quorum_size(config.peers.len())
        ));
        body.push_str("# HELP meerkat_log_next_apply Next slot the state machine will apply.\n");
        body.push_str("# TYPE meerkat_log_next_apply gauge\n");
        body.push_str(&format!("meerkat_log_next_apply {next_apply}\n"));
        body.push_str("# HELP meerkat_log_next_propose Next slot local proposers will reserve.\n");
        body.push_str("# TYPE meerkat_log_next_propose gauge\n");
        body.push_str(&format!("meerkat_log_next_propose {next_propose}\n"));
        body.push_str("# HELP meerkat_decided_pending_slots Decided slots retained pending application or catch-up export.\n");
        body.push_str("# TYPE meerkat_decided_pending_slots gauge\n");
        body.push_str(&format!(
            "meerkat_decided_pending_slots {pending_decisions}\n"
        ));
        body.push_str("# HELP meerkat_applied_command_slots Applied command history slots retained locally.\n");
        body.push_str("# TYPE meerkat_applied_command_slots gauge\n");
        body.push_str(&format!(
            "meerkat_applied_command_slots {applied_commands}\n"
        ));
        body.push_str(
            "# HELP meerkat_applied_result_slots Applied result history slots retained locally.\n",
        );
        body.push_str("# TYPE meerkat_applied_result_slots gauge\n");
        body.push_str(&format!("meerkat_applied_result_slots {applied_results}\n"));
        body.push_str(
            "# HELP meerkat_snapshot_next_apply Last next_apply value persisted in a snapshot.\n",
        );
        body.push_str("# TYPE meerkat_snapshot_next_apply gauge\n");
        body.push_str(&format!(
            "meerkat_snapshot_next_apply {last_snapshot_next_apply}\n"
        ));
        body.push_str(
            "# HELP meerkat_durable_enabled Whether this node was started with a data directory.\n",
        );
        body.push_str("# TYPE meerkat_durable_enabled gauge\n");
        body.push_str(&format!(
            "meerkat_durable_enabled {}\n",
            usize::from(config.data_dir.is_some())
        ));
        body.push_str("# HELP meerkat_hedge_peer_successes_total Successful hedged proposer responses by peer.\n");
        body.push_str("# TYPE meerkat_hedge_peer_successes_total counter\n");
        body.push_str(
            "# HELP meerkat_hedge_peer_failures_total Failed hedged proposer responses by peer.\n",
        );
        body.push_str("# TYPE meerkat_hedge_peer_failures_total counter\n");
        body.push_str(
            "# HELP meerkat_hedge_peer_latency_score_micros Adaptive latency score by peer.\n",
        );
        body.push_str("# TYPE meerkat_hedge_peer_latency_score_micros gauge\n");
        let mut peers = observations.into_iter().collect::<Vec<_>>();
        peers.sort_by_key(|(peer_id, _)| *peer_id);
        for (peer_id, stats) in peers {
            body.push_str(&format!(
                "meerkat_hedge_peer_successes_total{{peer_id=\"{peer_id}\"}} {}\n",
                stats.successes
            ));
            body.push_str(&format!(
                "meerkat_hedge_peer_failures_total{{peer_id=\"{peer_id}\"}} {}\n",
                stats.failures
            ));
            body.push_str(&format!(
                "meerkat_hedge_peer_latency_score_micros{{peer_id=\"{peer_id}\"}} {}\n",
                stats.latency_score_micros
            ));
        }
        body
    }

    fn reload_cluster_manifest(&self) -> Result<ReloadClusterResponse> {
        let current = self.config();
        let path = current
            .cluster_config_path
            .clone()
            .ok_or_else(|| anyhow!("node was not started with --cluster-config"))?;
        let (generation, leader, peers) = load_cluster_manifest(&path, current.id)?;

        let mut guard = self.config.lock().expect("node config lock poisoned");
        if generation < guard.cluster_generation {
            bail!(
                "cluster manifest generation {generation} is older than loaded generation {}",
                guard.cluster_generation
            );
        }
        if generation == guard.cluster_generation {
            return Ok(ReloadClusterResponse {
                previous_generation: guard.cluster_generation,
                current_generation: guard.cluster_generation,
                reloaded: false,
                peer_count: guard.peers.len(),
                leader: guard.leader,
            });
        }
        ensure_reload_quorum_intersection(&guard.peers, &peers)?;
        let previous_generation = guard.cluster_generation;
        let mut updated = guard.clone();
        updated.cluster_generation = generation;
        updated.leader = leader;
        updated.peers = peers;
        validate_node_config(&updated)?;
        *guard = updated;
        Ok(ReloadClusterResponse {
            previous_generation,
            current_generation: generation,
            reloaded: true,
            peer_count: guard.peers.len(),
            leader: guard.leader,
        })
    }

    async fn force_snapshot(&self) -> Result<SnapshotResponse> {
        let config = self.config();
        let mut inner = self.inner.lock().await;
        let durable = inner.snapshot_path.is_some();
        inner.persist_snapshot()?;
        Ok(SnapshotResponse {
            node_id: config.id,
            durable,
            snapshot_written: durable,
            next_apply: inner.next_apply,
            next_propose: inner.next_propose,
            last_snapshot_next_apply: inner.last_snapshot_next_apply,
        })
    }

    async fn record_local(&self, request: RecordRequest) -> Result<RecordReply<ConsensusValue>> {
        let config = self.config();
        let mut state = self.inner.lock().await;
        if request.slot < state.next_apply {
            let command = state
                .applied_commands
                .get(&request.slot)
                .cloned()
                .ok_or_else(|| {
                    anyhow!("slot {} is already applied but unavailable", request.slot)
                })?;
            let proposal = Proposal::new(
                HIGHEST_PRIORITY,
                config.id,
                consensus_value_for_command(&command)?,
            );
            return Ok(RecordReply {
                recorder: config.id,
                step: request.step,
                first_current: Some(proposal.clone()),
                aggregate_prior: Some(proposal),
            });
        }
        state.persist_record(&request)?;
        Ok(state
            .recorder
            .record(request.slot, request.step, request.proposal))
    }

    async fn apply_local(&self, request: ApplyRequest) -> Result<CommandResult> {
        let mut state = self.inner.lock().await;
        state.apply_decision(request.slot, request.command)
    }

    async fn decisions_since(&self, from: Slot) -> DecisionBatch {
        let config = self.config();
        let state = self.inner.lock().await;
        state.decisions_since(from, DECISION_BATCH_LIMIT, config.cluster_generation)
    }

    async fn catch_up_from_peers(&self) -> Result<()> {
        loop {
            let before = self.next_apply().await;
            self.catch_up_batch(before).await?;
            let after = self.next_apply().await;
            if after == before {
                return Ok(());
            }
        }
    }

    async fn next_apply(&self) -> Slot {
        let state = self.inner.lock().await;
        state.next_apply
    }

    async fn catch_up_batch(&self, from: Slot) -> Result<()> {
        let current = {
            let state = self.inner.lock().await;
            state.next_apply
        };
        if from < current {
            return Ok(());
        }

        let mut pending = FuturesUnordered::new();
        let config = self.config();
        let quorum = (config.peers.len() / 2) + 1;

        let remote_peer_count = config
            .peers
            .iter()
            .filter(|peer| peer.id != config.id)
            .count();
        if remote_peer_count == 0 {
            return Ok(());
        }
        let required_successes = quorum.saturating_sub(1).max(1).min(remote_peer_count);

        for peer in config.peers.iter().filter(|peer| peer.id != config.id) {
            let client = self.client.clone();
            let token = config.cluster_token.clone();
            let sender = config.id;
            let signing_key = config.node_signing_key.clone();
            let cluster_generation = config.cluster_generation;
            let peer = peer.clone();
            pending.push(async move {
                fetch_decisions_from_peer(
                    &client,
                    &peer.url,
                    PeerRequestAuth {
                        token: &token,
                        sender,
                        signing_key: &signing_key,
                    },
                    cluster_generation,
                    from,
                )
                .await
                .map(|batch| (peer.id, batch))
            });
        }

        let mut merged = BTreeMap::new();
        let mut snapshot = None;
        let mut successful_responses = 0;
        while let Some(result) = pending.next().await {
            let (_peer_id, batch) = match result {
                Ok(batch) => batch,
                Err(_) => continue,
            };
            if ensure_cluster_generation(&config, batch.cluster_generation).is_err() {
                continue;
            }
            successful_responses += 1;
            if let Some(peer_snapshot) = batch.snapshot {
                if snapshot.as_ref().is_none_or(|snapshot: &NodeSnapshot| {
                    peer_snapshot.next_apply > snapshot.next_apply
                }) {
                    snapshot = Some(peer_snapshot);
                }
            }
            for decision in batch.decisions {
                if let Some(existing) = merged.insert(decision.slot, decision.command.clone()) {
                    if existing != decision.command {
                        bail!("conflicting catch-up decision for slot {}", decision.slot);
                    }
                }
            }
            if successful_responses >= required_successes {
                break;
            }
        }

        if merged.is_empty() && snapshot.is_none() {
            return Ok(());
        }

        let mut state = self.inner.lock().await;
        if let Some(snapshot) = snapshot {
            state.install_snapshot(snapshot)?;
        }
        for (slot, command) in merged {
            if slot < state.next_apply {
                continue;
            }
            state.apply_decision(slot, command)?;
        }

        Ok(())
    }

    async fn propose_client_command_with_role(
        &self,
        request_id: RequestId,
        command: Command,
        priority_leader: bool,
    ) -> Result<ClientResponse> {
        let command = Command::Request {
            id: request_id,
            command: Box::new(command),
        };
        let (reply, should_drive) = {
            let (sender, reply) = oneshot::channel();
            let mut batcher = self.client_batcher.lock().await;
            batcher.queue.push_back(QueuedClientCommand {
                command,
                priority_leader,
                reply: sender,
            });
            let should_drive = !batcher.draining;
            if should_drive {
                batcher.draining = true;
            }
            (reply, should_drive)
        };

        if should_drive {
            let state = self.clone();
            tokio::spawn(async move {
                state.drive_client_batches().await;
            });
        }

        reply
            .await
            .map_err(|_| anyhow!("client batcher closed before replying"))?
            .map_err(anyhow::Error::msg)
    }

    async fn drive_client_batches(self) {
        loop {
            tokio::time::sleep(CLIENT_BATCH_WINDOW).await;
            let entries = {
                let mut batcher = self.client_batcher.lock().await;
                if batcher.queue.is_empty() {
                    batcher.draining = false;
                    return;
                }
                let config = self.config();
                let take = client_batch_take(&batcher.queue, &config);
                batcher.queue.drain(..take).collect::<Vec<_>>()
            };

            let state = self.clone();
            tokio::spawn(async move {
                let responses = state.propose_client_batch(&entries).await;
                match responses {
                    Ok(responses) => {
                        for (entry, response) in entries.into_iter().zip(responses) {
                            let _ = entry.reply.send(Ok(response));
                        }
                    }
                    Err(error) => {
                        let error = error.to_string();
                        for entry in entries {
                            let _ = entry.reply.send(Err(error.clone()));
                        }
                    }
                }
            });
        }
    }

    async fn propose_client_batch(
        &self,
        entries: &[QueuedClientCommand],
    ) -> Result<Vec<ClientResponse>> {
        let _pipeline_permit = self
            .proposal_pipeline
            .acquire()
            .await
            .map_err(|_| anyhow!("proposal pipeline closed"))?;
        self.catch_up_from_peers().await?;
        let commands = entries
            .iter()
            .map(|entry| entry.command.clone())
            .collect::<Vec<_>>();
        let priority_leader = entries.iter().any(|entry| entry.priority_leader);
        let proposed = if commands.len() == 1 {
            commands[0].clone()
        } else {
            Command::Batch {
                commands: commands.clone(),
            }
        };

        loop {
            let slot = self.reserve_slot().await;
            let decision = self
                .propose_slot(slot, proposed.clone(), priority_leader)
                .await?;
            let result = self
                .apply_and_broadcast(decision.slot, decision.value.clone())
                .await?;

            if decision.value == proposed {
                let results = if commands.len() == 1 {
                    vec![result]
                } else {
                    match result {
                        CommandResult::Batch(results) if results.len() == commands.len() => results,
                        CommandResult::Batch(results) => bail!(
                            "batch result length {} did not match command length {}",
                            results.len(),
                            commands.len()
                        ),
                        other => bail!("batch command returned non-batch result {other:?}"),
                    }
                };
                return Ok(commands
                    .iter()
                    .cloned()
                    .zip(results)
                    .map(|(command, result)| ClientResponse {
                        slot: decision.slot,
                        decided: command,
                        result,
                        fast_path: decision.fast_path,
                    })
                    .collect());
            }
        }
    }

    async fn propose_client_command_with_hedging(
        &self,
        request_id: RequestId,
        command: Command,
    ) -> Result<ClientResponse> {
        let config = self.config();
        let schedule = self.hedge_schedule(&config);
        let cancel_pending = Arc::new(AtomicBool::new(false));
        let mut pending = FuturesUnordered::new();

        for (index, peer) in schedule.into_iter().enumerate() {
            let delay = scheduled_hedge_delay(config.hedge_delay, index);
            let priority_leader = index == 0;
            let cancel_pending = Arc::clone(&cancel_pending);
            let request_id = request_id.clone();
            let command = command.clone();
            let peer_id = peer.id;

            if peer_id == config.id {
                let state = self.clone();
                pending.push(tokio::spawn(async move {
                    let result = async {
                        sleep_before_hedge(delay, &cancel_pending).await?;
                        let started = Instant::now();
                        state
                            .propose_client_command_with_role(request_id, command, priority_leader)
                            .await
                            .map(|response| HedgeAttemptSuccess {
                                peer_id,
                                response,
                                elapsed: started.elapsed(),
                            })
                    }
                    .await;
                    (peer_id, result)
                }));
            } else {
                let client = self.client.clone();
                let token = config.cluster_token.clone();
                let sender = config.id;
                let signing_key = config.node_signing_key.clone();
                pending.push(tokio::spawn(async move {
                    let result = async {
                        sleep_before_hedge(delay, &cancel_pending).await?;
                        let started = Instant::now();
                        submit_local_command_to_peer(
                            &client,
                            &peer.url,
                            PeerRequestAuth {
                                token: &token,
                                sender,
                                signing_key: &signing_key,
                            },
                            config.cluster_generation,
                            priority_leader,
                            request_id,
                            command,
                        )
                        .await
                        .map(|response| HedgeAttemptSuccess {
                            peer_id,
                            response,
                            elapsed: started.elapsed(),
                        })
                    }
                    .await;
                    (peer_id, result)
                }));
            }
        }

        let mut last_error = None;
        while let Some(result) = pending.next().await {
            match result {
                Ok((_peer_id, Ok(success))) => {
                    self.record_hedge_success(success.peer_id, success.elapsed);
                    cancel_pending.store(true, Ordering::Release);
                    for attempt in pending.iter() {
                        attempt.abort();
                    }
                    return Ok(success.response);
                }
                Ok((peer_id, Err(error))) => {
                    self.record_hedge_failure(peer_id);
                    last_error = Some(error);
                }
                Err(error) => last_error = Some(anyhow!("hedged proposer task failed: {error}")),
            }
        }

        Err(last_error.unwrap_or_else(|| anyhow!("no hedged proposer attempts completed")))
    }

    fn hedge_schedule(&self, config: &NodeConfig) -> Vec<Peer> {
        self.hedge_observations
            .lock()
            .expect("hedge observations lock poisoned")
            .next_order(&config.peers, config.leader, config.id)
    }

    fn record_hedge_success(&self, peer_id: NodeId, elapsed: Duration) {
        self.hedge_observations
            .lock()
            .expect("hedge observations lock poisoned")
            .record_success(peer_id, elapsed);
    }

    fn record_hedge_failure(&self, peer_id: NodeId) {
        self.hedge_observations
            .lock()
            .expect("hedge observations lock poisoned")
            .record_failure(peer_id);
    }

    async fn reserve_slot(&self) -> Slot {
        let mut state = self.inner.lock().await;
        let slot = state.next_propose.max(state.next_apply);
        state.next_propose = slot + 1;
        slot
    }

    async fn prepare_consensus_value(&self, command: Command) -> Result<ConsensusValue> {
        let value = consensus_value_for_command(&command)?;
        if let ConsensusValue::Batch(id) = &value {
            let content = BatchContent {
                id: id.clone(),
                command,
            };
            self.store_batch_content(content.clone()).await?;
            self.inner.lock().await.active_batch_ids.insert(id.clone());
            if let Err(error) = self.disseminate_batch(content).await {
                let mut state = self.inner.lock().await;
                state.active_batch_ids.remove(id);
                state.prune_batch_contents();
                return Err(error);
            }
        }
        Ok(value)
    }

    async fn store_batch_content(&self, content: BatchContent) -> Result<()> {
        validate_batch_content(&content)?;
        let mut state = self.inner.lock().await;
        if let Some(existing) = state.batch_contents.get(&content.id) {
            if existing != &content.command {
                bail!("conflicting content for batch {}", content.id.0);
            }
            return Ok(());
        }
        state.batch_contents.insert(content.id, content.command);
        Ok(())
    }

    async fn disseminate_batch(&self, content: BatchContent) -> Result<()> {
        let config = self.config();
        let required_remote = quorum_size(config.peers.len()).saturating_sub(1);
        if required_remote == 0 {
            return Ok(());
        }
        let mut pending = FuturesUnordered::new();
        for peer in config.peers.iter().filter(|peer| peer.id != config.id) {
            let client = self.client.clone();
            let url = peer.url.clone();
            let token = config.cluster_token.clone();
            let signing_key = config.node_signing_key.clone();
            let sender = config.id;
            let request = PeerBatchContent {
                cluster_generation: config.cluster_generation,
                content: content.clone(),
            };
            pending.push(async move {
                signed_json_request(
                    &client,
                    reqwest::Method::POST,
                    &url,
                    "/batch",
                    PeerRequestAuth {
                        token: &token,
                        sender,
                        signing_key: &signing_key,
                    },
                    &request,
                )
                .await?
                .error_for_status()
                .context("store batch on peer")?;
                Ok::<_, anyhow::Error>(())
            });
        }

        let mut stored = 0;
        let mut errors = Vec::new();
        while let Some(result) = pending.next().await {
            match result {
                Ok(()) => {
                    stored += 1;
                    if stored >= required_remote {
                        return Ok(());
                    }
                }
                Err(error) => errors.push(error.to_string()),
            }
        }
        bail!(
            "stored batch {} on {stored} remote peers, need {required_remote}: {}",
            content.id.0,
            errors.join("; ")
        )
    }

    async fn ensure_batch_content(&self, id: &BatchId, sender: NodeId) -> Result<()> {
        if self.inner.lock().await.batch_contents.contains_key(id) {
            return Ok(());
        }
        let content = self.fetch_batch_content(id, sender).await?;
        self.store_batch_content(content).await
    }

    async fn fetch_batch_content(&self, id: &BatchId, sender: NodeId) -> Result<BatchContent> {
        let config = self.config();
        let peer = config
            .peers
            .iter()
            .find(|peer| peer.id == sender)
            .ok_or_else(|| anyhow!("unknown batch source node {sender}"))?;
        let request = BatchFetchRequest {
            cluster_generation: config.cluster_generation,
            id: id.clone(),
        };
        let response = signed_json_request(
            &self.client,
            reqwest::Method::POST,
            &peer.url,
            "/batch/fetch",
            PeerRequestAuth {
                token: &config.cluster_token,
                sender: config.id,
                signing_key: &config.node_signing_key,
            },
            &request,
        )
        .await?
        .error_for_status()
        .context("fetch missing batch content")?;
        let content = response
            .json::<BatchContent>()
            .await
            .context("decode fetched batch content")?;
        if &content.id != id {
            bail!(
                "batch source returned ID {} while {} was requested",
                content.id.0,
                id.0
            );
        }
        validate_batch_content(&content)?;
        Ok(content)
    }

    async fn resolve_consensus_value(&self, value: &ConsensusValue) -> Result<Command> {
        match value {
            ConsensusValue::Command(command) => Ok(command.clone()),
            ConsensusValue::Batch(id) => {
                if let Some(command) = self.inner.lock().await.batch_contents.get(id).cloned() {
                    return Ok(command);
                }
                let config = self.config();
                let mut pending = FuturesUnordered::new();
                for peer in config.peers.iter().filter(|peer| peer.id != config.id) {
                    pending.push(self.fetch_batch_content(id, peer.id));
                }
                let mut errors = Vec::new();
                while let Some(result) = pending.next().await {
                    match result {
                        Ok(content) => {
                            let command = content.command.clone();
                            self.store_batch_content(content).await?;
                            return Ok(command);
                        }
                        Err(error) => errors.push(error.to_string()),
                    }
                }
                bail!(
                    "missing content for decided batch {}: {}",
                    id.0,
                    errors.join("; ")
                )
            }
        }
    }

    async fn propose_slot(
        &self,
        slot: Slot,
        value: Command,
        priority_leader: bool,
    ) -> Result<NetworkDecision> {
        let consensus_value = self.prepare_consensus_value(value).await?;
        let active_id = match &consensus_value {
            ConsensusValue::Batch(id) => Some(id.clone()),
            ConsensusValue::Command(_) => None,
        };
        let result = self
            .propose_consensus_slot(slot, consensus_value, priority_leader)
            .await;
        let resolved = match result {
            Ok(decision) => self
                .resolve_consensus_value(&decision.value)
                .await
                .map(|value| NetworkDecision {
                    slot: decision.slot,
                    value,
                    step: decision.step,
                    fast_path: decision.fast_path,
                }),
            Err(error) => Err(error),
        };
        if let Some(id) = active_id {
            let mut state = self.inner.lock().await;
            state.active_batch_ids.remove(&id);
            state.prune_batch_contents();
        }
        resolved
    }

    async fn propose_consensus_slot(
        &self,
        slot: Slot,
        value: ConsensusValue,
        priority_leader: bool,
    ) -> Result<ConsensusDecision> {
        let mut step = FIRST_ROUND_STEP;
        let mut proposal = Proposal::new(HIGHEST_PRIORITY, self.config().id, value);

        loop {
            let phase = step % 4;
            let replies = self
                .record_quorum(slot, step, &proposal, priority_leader)
                .await?;

            if replies.iter().all(|reply| reply.step == step) {
                match phase {
                    0 => {
                        if let Some(fast_path) =
                            unanimous_first_with_priority(&replies, HIGHEST_PRIORITY)
                        {
                            return Ok(ConsensusDecision {
                                slot,
                                value: fast_path.value,
                                step,
                                fast_path: true,
                            });
                        }
                        proposal = best_first(&replies)
                            .ok_or_else(|| anyhow!("missing phase-0 proposal at step {step}"))?;
                        self.resolve_consensus_value(&proposal.value).await?;
                    }
                    1 => {}
                    2 => {
                        let best = best_prior(&replies).ok_or_else(|| {
                            anyhow!("missing phase-2 prior aggregate at step {step}")
                        })?;
                        if proposal == best {
                            return Ok(ConsensusDecision {
                                slot,
                                value: proposal.value,
                                step,
                                fast_path: false,
                            });
                        }
                    }
                    3 => {
                        proposal = best_prior(&replies).ok_or_else(|| {
                            anyhow!("missing phase-3 prior aggregate at step {step}")
                        })?;
                        self.resolve_consensus_value(&proposal.value).await?;
                    }
                    _ => unreachable!("phase is step modulo 4"),
                }
                step = step
                    .checked_add(1)
                    .ok_or_else(|| anyhow!("protocol step overflow for slot {slot}"))?;
            } else if let Some(reply) = replies
                .iter()
                .filter(|reply| reply.step > step)
                .max_by_key(|reply| reply.step)
            {
                step = reply.step;
                proposal = reply
                    .first_current
                    .clone()
                    .ok_or_else(|| anyhow!("missing catch-up proposal at step {step}"))?;
                self.resolve_consensus_value(&proposal.value).await?;
            } else {
                step = step
                    .checked_add(1)
                    .ok_or_else(|| anyhow!("protocol step overflow for slot {slot}"))?;
            }
        }
    }

    async fn record_quorum(
        &self,
        slot: Slot,
        step: Step,
        proposal: &Proposal<ConsensusValue>,
        priority_leader: bool,
    ) -> Result<Vec<RecordReply<ConsensusValue>>> {
        let config = self.config();
        let quorum = (config.peers.len() / 2) + 1;
        let mut replies = Vec::with_capacity(quorum);
        let mut seen_recorders = HashSet::with_capacity(quorum);
        let phase = step % 4;
        type RecordFuture =
            Pin<Box<dyn Future<Output = Result<(NodeId, RecordReply<ConsensusValue>)>> + Send>>;
        let mut pending = FuturesUnordered::<RecordFuture>::new();
        let mut errors = Vec::new();

        for peer in &config.peers {
            let mut peer_proposal = proposal.clone();
            if phase == 0 && (step > FIRST_ROUND_STEP || !priority_leader) {
                peer_proposal.priority = random_non_leader_priority();
            }

            let request = RecordRequest {
                slot,
                step,
                proposal: peer_proposal,
            };

            if peer.id == config.id {
                let state = self.clone();
                let peer_id = peer.id;
                pending.push(Box::pin(async move {
                    state
                        .record_local(request)
                        .await
                        .map(|reply| (peer_id, reply))
                        .with_context(|| format!("record peer {peer_id} locally"))
                }));
            } else {
                let client = self.client.clone();
                let token = config.cluster_token.clone();
                let url = peer.url.clone();
                let peer_id = peer.id;
                let sender = config.id;
                let signing_key = config.node_signing_key.clone();
                pending.push(Box::pin(async move {
                    let request = PeerRecordRequest {
                        cluster_generation: config.cluster_generation,
                        request,
                    };
                    let response = signed_json_request(
                        &client,
                        reqwest::Method::POST,
                        &url,
                        "/record",
                        PeerRequestAuth {
                            token: &token,
                            sender,
                            signing_key: &signing_key,
                        },
                        &request,
                    )
                    .await
                    .with_context(|| format!("record peer {peer_id} send"))?;
                    if !response.status().is_success() {
                        let status = response.status();
                        let body = response.text().await.unwrap_or_default();
                        bail!("record peer {peer_id} status {status}: {body}");
                    }
                    response
                        .json::<RecordReply<ConsensusValue>>()
                        .await
                        .map(|reply| (peer_id, reply))
                        .with_context(|| format!("record peer {peer_id} decode"))
                }));
            }
        }

        while let Some(result) = pending.next().await {
            let (peer_id, reply) = match result {
                Ok(reply) => reply,
                Err(error) => {
                    errors.push(error.to_string());
                    continue;
                }
            };
            if reply.recorder != peer_id {
                errors.push(format!(
                    "record peer {peer_id} returned recorder {}",
                    reply.recorder
                ));
                continue;
            }
            if !seen_recorders.insert(reply.recorder) {
                errors.push(format!("record peer {peer_id} returned duplicate recorder"));
                continue;
            }

            replies.push(reply);
            if replies.len() == quorum {
                return Ok(replies);
            }
        }

        bail!(
            "not enough live recorders: got {}, need {}; {}",
            replies.len(),
            quorum,
            errors.join("; ")
        );
    }

    async fn apply_and_broadcast(&self, slot: Slot, command: Command) -> Result<CommandResult> {
        let request = ApplyRequest { slot, command };
        let mut result = self.apply_local(request.clone()).await?;
        let config = self.config();

        for peer in config.peers.iter().filter(|peer| peer.id != config.id) {
            let request = PeerApplyRequest {
                cluster_generation: config.cluster_generation,
                request: request.clone(),
            };
            let client = self.client.clone();
            let url = peer.url.clone();
            let token = config.cluster_token.clone();
            let sender = config.id;
            let signing_key = config.node_signing_key.clone();
            tokio::spawn(async move {
                if let Ok(Ok(response)) = tokio::time::timeout(
                    BEST_EFFORT_APPLY_TIMEOUT,
                    signed_json_request(
                        &client,
                        reqwest::Method::POST,
                        &url,
                        "/apply",
                        PeerRequestAuth {
                            token: &token,
                            sender,
                            signing_key: &signing_key,
                        },
                        &request,
                    ),
                )
                .await
                {
                    let _ = response.error_for_status();
                }
            });
        }

        if matches!(result, CommandResult::Pending { .. }) {
            result = self.wait_for_applied_result(slot).await?;
        }

        Ok(result)
    }

    async fn wait_for_applied_result(&self, slot: Slot) -> Result<CommandResult> {
        loop {
            {
                let state = self.inner.lock().await;
                if let Some(result) = state.applied_results.get(&slot) {
                    return Ok(result.clone());
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

fn limited<T>(
    route: MethodRouter<T, Infallible>,
    max_request_bytes: usize,
) -> MethodRouter<T, Infallible>
where
    T: Clone + Send + Sync + 'static,
{
    route
        .layer::<_, Infallible>(DefaultBodyLimit::max(max_request_bytes))
        .layer::<_, Infallible>(RequestBodyLimitLayer::new(max_request_bytes))
}

fn quorum_size(peer_count: usize) -> usize {
    peer_count / 2 + 1
}

fn ensure_cluster_generation(config: &NodeConfig, cluster_generation: u64) -> Result<()> {
    if cluster_generation == 0 && config.cluster_generation == 0 {
        return Ok(());
    }
    if cluster_generation != config.cluster_generation {
        bail!(
            "peer request generation {cluster_generation} does not match active generation {}",
            config.cluster_generation
        );
    }
    Ok(())
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

fn is_false(value: &bool) -> bool {
    !*value
}

fn is_batch_command(command: &Command) -> bool {
    match command {
        Command::Batch { .. } => true,
        Command::Request { command, .. } => is_batch_command(command),
        _ => false,
    }
}

fn batch_id(command: &Command) -> Result<BatchId> {
    if !is_batch_command(command) {
        bail!("batch IDs can only identify batch-bearing commands");
    }
    let encoded = serde_json::to_vec(command).context("encode command for batch ID")?;
    Ok(BatchId(encode_hex(&Sha256::digest(encoded))))
}

fn consensus_value_for_command(command: &Command) -> Result<ConsensusValue> {
    if is_batch_command(command) {
        Ok(ConsensusValue::Batch(batch_id(command)?))
    } else {
        Ok(ConsensusValue::Command(command.clone()))
    }
}

fn validate_batch_content(content: &BatchContent) -> Result<()> {
    let expected = batch_id(&content.command)?;
    if content.id != expected {
        bail!(
            "batch content hash mismatch: got {}, expected {}",
            content.id.0,
            expected.0
        );
    }
    Ok(())
}

fn collect_request_ids(command: &Command, retained: &mut HashSet<RequestId>) {
    match command {
        Command::Request { id, command } => {
            retained.insert(id.clone());
            collect_request_ids(command, retained);
        }
        Command::Batch { commands } => {
            for command in commands {
                collect_request_ids(command, retained);
            }
        }
        _ => {}
    }
}

fn client_batch_take(queue: &VecDeque<QueuedClientCommand>, config: &NodeConfig) -> usize {
    let limit = CLIENT_BATCH_LIMIT.min(queue.len());
    let mut commands = Vec::new();
    let mut take = 0;

    for (index, queued) in queue.iter().take(limit).enumerate() {
        let mut candidate = commands.clone();
        candidate.push(queued.command.clone());
        let proposed = if candidate.len() == 1 {
            candidate[0].clone()
        } else {
            Command::Batch {
                commands: candidate.clone(),
            }
        };

        if index > 0 && !command_fits_peer_request_budget(&proposed, config) {
            break;
        }

        commands = candidate;
        take += 1;
    }

    take.max(1)
}

fn command_fits_peer_request_budget(command: &Command, config: &NodeConfig) -> bool {
    peer_command_request_bytes(command, config)
        .map(|bytes| bytes <= config.max_peer_request_bytes)
        .unwrap_or(false)
}

fn peer_command_request_bytes(command: &Command, config: &NodeConfig) -> Result<usize> {
    let record = RecordRequest {
        slot: Slot::MAX,
        step: Step::MAX,
        proposal: Proposal::new(
            HIGHEST_PRIORITY,
            config.id,
            consensus_value_for_command(command)?,
        ),
    };
    let record = PeerRecordRequest {
        cluster_generation: config.cluster_generation,
        request: record,
    };
    let apply = ApplyRequest {
        slot: Slot::MAX,
        command: command.clone(),
    };
    let apply = PeerApplyRequest {
        cluster_generation: config.cluster_generation,
        request: apply,
    };

    let record_len = serde_json::to_vec(&record)
        .context("encode worst-case record request for batch sizing")?
        .len();
    let apply_len = serde_json::to_vec(&apply)
        .context("encode worst-case apply request for batch sizing")?
        .len();
    let batch_len = if is_batch_command(command) {
        let content = PeerBatchContent {
            cluster_generation: config.cluster_generation,
            content: BatchContent {
                id: batch_id(command)?,
                command: command.clone(),
            },
        };
        serde_json::to_vec(&content)
            .context("encode batch dissemination request for batch sizing")?
            .len()
    } else {
        0
    };
    Ok(record_len.max(apply_len).max(batch_len))
}

impl NodeState {
    fn decisions_since(&self, from: Slot, limit: usize, cluster_generation: u64) -> DecisionBatch {
        let mut decisions = BTreeMap::new();
        let retained_floor = self.retained_decision_floor();
        let snapshot = (from < retained_floor).then(|| self.snapshot_record());
        for (slot, command) in self.applied_commands.range(from..) {
            decisions.insert(
                *slot,
                ApplyRequest {
                    slot: *slot,
                    command: command.clone(),
                },
            );
            if decisions.len() >= limit {
                break;
            }
        }
        if decisions.len() < limit {
            for (slot, command) in self.decided.range(from..) {
                decisions.insert(
                    *slot,
                    ApplyRequest {
                        slot: *slot,
                        command: command.clone(),
                    },
                );
                if decisions.len() >= limit {
                    break;
                }
            }
        }

        DecisionBatch {
            cluster_generation,
            from,
            next_apply: self.next_apply,
            snapshot,
            decisions: decisions.into_values().collect(),
        }
    }

    fn retained_decision_floor(&self) -> Slot {
        self.applied_commands
            .first_key_value()
            .map(|(slot, _)| *slot)
            .unwrap_or(self.next_apply)
    }

    fn snapshot_record(&self) -> NodeSnapshot {
        NodeSnapshot {
            next_apply: self.next_apply,
            next_propose: self.next_propose,
            kv: self.kv.clone(),
            batch_contents: self.batch_contents.clone(),
            decided: self.decided.clone(),
            applied_commands: self.applied_commands.clone(),
            applied_results: self.applied_results.clone(),
        }
    }

    fn install_snapshot(&mut self, snapshot: NodeSnapshot) -> Result<()> {
        if snapshot.next_apply <= self.next_apply {
            return Ok(());
        }
        let mut candidate = self.clone();
        let future_decisions = self
            .decided
            .range(snapshot.next_apply..)
            .map(|(slot, command)| (*slot, command.clone()))
            .collect::<Vec<_>>();
        let protected_batch_contents = self
            .batch_contents
            .iter()
            .filter(|(id, _)| {
                self.active_batch_ids.contains(*id) || self.recorded_batch_ids.contains_key(*id)
            })
            .map(|(id, command)| (id.clone(), command.clone()))
            .collect::<Vec<_>>();
        candidate.kv = snapshot.kv;
        candidate.batch_contents = snapshot.batch_contents;
        for (id, command) in protected_batch_contents {
            if let Some(existing) = candidate.batch_contents.get(&id) {
                if existing != &command {
                    bail!(
                        "conflicting protected content while installing batch {}",
                        id.0
                    );
                }
            } else {
                candidate.batch_contents.insert(id, command);
            }
        }
        candidate.decided = snapshot.decided;
        candidate.applied_commands = snapshot.applied_commands;
        candidate.applied_results = snapshot.applied_results;
        candidate.next_apply = snapshot.next_apply;
        candidate.next_propose = snapshot.next_propose.max(snapshot.next_apply);
        for (slot, command) in future_decisions {
            if let Some(existing) = candidate.decided.get(&slot) {
                if existing != &command {
                    bail!("conflicting future decision while installing snapshot for slot {slot}");
                }
            } else {
                candidate.decided.insert(slot, command);
            }
        }
        candidate.validate_and_index_batch_contents()?;
        candidate.last_snapshot_next_apply = snapshot.next_apply;
        candidate.persisted_slots = candidate
            .applied_commands
            .keys()
            .chain(candidate.decided.keys())
            .copied()
            .collect();
        candidate.prune_retained_history();
        candidate.persist_snapshot()?;
        *self = candidate;
        Ok(())
    }

    fn apply_decision(&mut self, slot: Slot, command: Command) -> Result<CommandResult> {
        if is_batch_command(&command) {
            let id = batch_id(&command)?;
            self.batch_contents.insert(id, command.clone());
        }
        if let Some(existing) = self.applied_commands.get(&slot) {
            if existing != &command {
                bail!("conflicting decision for already-applied slot {slot}");
            }
        }
        if let Some(result) = self.applied_results.get(&slot) {
            return Ok(result.clone());
        }
        if slot < self.next_apply {
            bail!("slot {slot} is already applied but its result has been pruned");
        }

        if let Some(existing) = self.decided.get(&slot) {
            if existing != &command {
                bail!("conflicting decision for slot {slot}");
            }
        }

        if !self.decided.contains_key(&slot) {
            self.persist_decision(slot, &command)?;
            self.decided.insert(slot, command);
        }
        let mut requested_result = None;

        while let Some(command) = self.decided.get(&self.next_apply).cloned() {
            let applied_slot = self.next_apply;
            self.decided.remove(&self.next_apply);
            let result = self.kv.apply(command.clone());
            self.applied_commands.insert(applied_slot, command);
            self.applied_results.insert(applied_slot, result.clone());
            if applied_slot == slot {
                requested_result = Some(result);
            }
            self.next_apply += 1;
        }

        self.next_propose = self.next_propose.max(self.next_apply);
        self.prune_retained_history();
        self.persist_snapshot_if_due()?;
        Ok(requested_result.unwrap_or(CommandResult::Pending { slot }))
    }

    fn prune_retained_history(&mut self) {
        let retain_from = self.next_apply.saturating_sub(RETAIN_APPLIED_SLOTS);
        self.applied_commands.retain(|slot, _| *slot >= retain_from);
        self.applied_results.retain(|slot, _| *slot >= retain_from);
        let mut retained_request_ids = HashSet::new();
        for command in self.applied_commands.values().chain(self.decided.values()) {
            collect_request_ids(command, &mut retained_request_ids);
        }
        self.kv.retain_request_ids(&retained_request_ids);
        self.prune_batch_contents();
    }

    fn prune_batch_contents(&mut self) {
        let mut retained = self.active_batch_ids.clone();
        self.recorded_batch_ids
            .retain(|_, slot| *slot >= self.next_apply);
        retained.extend(self.recorded_batch_ids.keys().cloned());
        for command in self.applied_commands.values().chain(self.decided.values()) {
            if is_batch_command(command) {
                if let Ok(id) = batch_id(command) {
                    retained.insert(id);
                }
            }
        }
        self.batch_contents.retain(|id, _| retained.contains(id));
    }

    fn validate_and_index_batch_contents(&mut self) -> Result<()> {
        for (id, command) in &self.batch_contents {
            validate_batch_content(&BatchContent {
                id: id.clone(),
                command: command.clone(),
            })?;
        }
        let retained_commands = self
            .applied_commands
            .values()
            .chain(self.decided.values())
            .filter(|command| is_batch_command(command))
            .cloned()
            .collect::<Vec<_>>();
        for command in retained_commands {
            let id = batch_id(&command)?;
            if let Some(existing) = self.batch_contents.get(&id) {
                if existing != &command {
                    bail!("conflicting retained content for batch {}", id.0);
                }
            } else {
                self.batch_contents.insert(id, command);
            }
        }
        Ok(())
    }

    fn persist_snapshot_if_due(&mut self) -> Result<()> {
        if self.snapshot_path.is_none() {
            return Ok(());
        }
        if self.next_apply < self.last_snapshot_next_apply + SNAPSHOT_INTERVAL {
            return Ok(());
        }

        self.persist_snapshot()
    }

    fn persist_snapshot(&mut self) -> Result<()> {
        let Some(path) = &self.snapshot_path else {
            return Ok(());
        };
        let snapshot = self.snapshot_record();
        let temp_path = path.with_extension("json.tmp");
        {
            let mut file = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&temp_path)
                .with_context(|| format!("open snapshot temp {}", temp_path.display()))?;
            let line = encode_durable_record(&snapshot).context("encode node snapshot")?;
            writeln!(file, "{line}")
                .with_context(|| format!("write snapshot {}", temp_path.display()))?;
            file.sync_all()
                .with_context(|| format!("sync snapshot temp {}", temp_path.display()))?;
        }
        fs::rename(&temp_path, path).with_context(|| {
            format!(
                "install snapshot {} over {}",
                temp_path.display(),
                path.display()
            )
        })?;
        sync_parent_dir(path)?;

        self.last_snapshot_next_apply = self.next_apply;
        self.compact_command_log_after_snapshot()?;
        self.compact_record_log_after_snapshot()
    }

    fn compact_command_log_after_snapshot(&mut self) -> Result<()> {
        let Some(path) = &self.command_log_path else {
            return Ok(());
        };
        let temp_path = path.with_extension("jsonl.tmp");
        {
            let mut file = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&temp_path)
                .with_context(|| format!("open compacted command log {}", temp_path.display()))?;
            for (slot, command) in &self.decided {
                let line = encode_durable_record(&ApplyRequest {
                    slot: *slot,
                    command: command.clone(),
                })
                .context("encode compacted command log entry")?;
                writeln!(file, "{line}").with_context(|| {
                    format!("write compacted command log {}", temp_path.display())
                })?;
            }
            file.sync_all()
                .with_context(|| format!("sync compacted command log {}", temp_path.display()))?;
        }
        fs::rename(&temp_path, path).with_context(|| {
            format!(
                "install compacted command log {} over {}",
                temp_path.display(),
                path.display()
            )
        })?;
        sync_parent_dir(path)?;
        self.persisted_slots = self
            .applied_commands
            .keys()
            .chain(self.decided.keys())
            .copied()
            .collect();
        Ok(())
    }

    fn compact_record_log_after_snapshot(&mut self) -> Result<()> {
        let Some(path) = &self.record_log_path else {
            return Ok(());
        };
        if !path.exists() {
            return Ok(());
        }
        let file =
            fs::File::open(path).with_context(|| format!("open record log {}", path.display()))?;
        let lines = BufReader::new(file)
            .lines()
            .collect::<std::io::Result<Vec<_>>>()
            .with_context(|| format!("read record log {}", path.display()))?;
        let mut retained = Vec::new();
        for (index, line) in lines.iter().enumerate() {
            if line.trim().is_empty() {
                continue;
            }
            let entry: DurableRecordRequest = match decode_durable_record(line) {
                Ok(entry) => entry,
                Err(_) if index + 1 == lines.len() && is_torn_final_record(line) => break,
                Err(error) => return Err(error).context("decode record log entry"),
            };
            if entry.request.slot >= self.next_apply {
                retained.push(entry);
            }
        }

        let retained_batch_ids = retained
            .iter()
            .filter_map(|entry| match &entry.request.proposal.value {
                ConsensusValue::Batch(id) => Some((id.clone(), entry.request.slot)),
                ConsensusValue::Command(_) => None,
            })
            .fold(HashMap::new(), |mut ids, (id, slot)| {
                ids.entry(id)
                    .and_modify(|existing: &mut Slot| *existing = (*existing).max(slot))
                    .or_insert(slot);
                ids
            });
        let temp_path = path.with_extension("jsonl.tmp");
        {
            let mut file = OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&temp_path)
                .with_context(|| format!("open compacted record log {}", temp_path.display()))?;
            for entry in retained {
                let line =
                    encode_durable_record(&entry).context("encode compacted record log entry")?;
                writeln!(file, "{line}").with_context(|| {
                    format!("write compacted record log {}", temp_path.display())
                })?;
            }
            file.sync_all()
                .with_context(|| format!("sync compacted record log {}", temp_path.display()))?;
        }
        fs::rename(&temp_path, path).with_context(|| {
            format!(
                "install compacted record log {} over {}",
                temp_path.display(),
                path.display()
            )
        })?;
        sync_parent_dir(path)?;
        self.recorded_batch_ids = retained_batch_ids;
        self.prune_batch_contents();
        Ok(())
    }

    fn persist_decision(&mut self, slot: Slot, command: &Command) -> Result<()> {
        let Some(path) = &self.command_log_path else {
            return Ok(());
        };
        if self.persisted_slots.contains(&slot) {
            return Ok(());
        }

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .with_context(|| format!("open command log {}", path.display()))?;
        let line = encode_durable_record(&ApplyRequest {
            slot,
            command: command.clone(),
        })
        .context("encode command log entry")?;
        writeln!(file, "{line}")
            .with_context(|| format!("write command log {}", path.display()))?;
        file.sync_data()
            .with_context(|| format!("sync command log {}", path.display()))?;
        self.persisted_slots.insert(slot);
        Ok(())
    }

    fn persist_record(&mut self, request: &RecordRequest) -> Result<()> {
        let batch_content = match &request.proposal.value {
            ConsensusValue::Batch(id) => Some(BatchContent {
                id: id.clone(),
                command: self
                    .batch_contents
                    .get(id)
                    .cloned()
                    .ok_or_else(|| anyhow!("cannot persist batch {} without content", id.0))?,
            }),
            ConsensusValue::Command(_) => None,
        };
        let Some(path) = &self.record_log_path else {
            if let ConsensusValue::Batch(id) = &request.proposal.value {
                self.recorded_batch_ids
                    .entry(id.clone())
                    .and_modify(|slot| *slot = (*slot).max(request.slot))
                    .or_insert(request.slot);
            }
            return Ok(());
        };

        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .with_context(|| format!("open record log {}", path.display()))?;
        let line = encode_durable_record(&DurableRecordRequest {
            request: request.clone(),
            batch_content,
        })
        .context("encode record log entry")?;
        writeln!(file, "{line}").with_context(|| format!("write record log {}", path.display()))?;
        file.sync_data()
            .with_context(|| format!("sync record log {}", path.display()))?;
        if let ConsensusValue::Batch(id) = &request.proposal.value {
            self.recorded_batch_ids
                .entry(id.clone())
                .and_modify(|slot| *slot = (*slot).max(request.slot))
                .or_insert(request.slot);
        }
        Ok(())
    }
}

impl HedgeObservations {
    fn next_order(&mut self, peers: &[Peer], leader: Option<NodeId>, local: NodeId) -> Vec<Peer> {
        if peers.is_empty() {
            return Vec::new();
        }
        let epoch = self.schedule_uses / HEDGE_EPOCH_COMMANDS;
        self.schedule_uses = self.schedule_uses.saturating_add(1);
        let exploration_epochs = (peers.len() as u64).saturating_mul(2);
        if epoch < exploration_epochs {
            let mut ordered = hedged_peer_order(peers, leader, local);
            let leader_index = (epoch as usize) % ordered.len();
            ordered.rotate_left(leader_index);
            return ordered;
        }
        self.order_peers(peers, leader, local)
    }

    fn record_success(&mut self, peer_id: NodeId, elapsed: Duration) {
        let stats = self.peers.entry(peer_id).or_default();
        let elapsed_micros = elapsed.as_micros().max(1);
        stats.latency_score_micros = if stats.successes == 0 {
            elapsed_micros
        } else {
            ((stats.latency_score_micros * 7) + elapsed_micros) / 8
        };
        stats.successes += 1;
    }

    fn record_failure(&mut self, peer_id: NodeId) {
        self.peers.entry(peer_id).or_default().failures += 1;
    }

    fn order_peers(&self, peers: &[Peer], leader: Option<NodeId>, local: NodeId) -> Vec<Peer> {
        let mut ordered = hedged_peer_order(peers, leader, local);
        let baseline = ordered
            .iter()
            .enumerate()
            .map(|(index, peer)| (peer.id, index))
            .collect::<HashMap<_, _>>();

        ordered.sort_by(|left, right| {
            let left_stats = self.peers.get(&left.id);
            let right_stats = self.peers.get(&right.id);
            match (
                left_stats.is_some_and(|stats| stats.successes > 0),
                right_stats.is_some_and(|stats| stats.successes > 0),
            ) {
                (true, true) => left_stats
                    .unwrap()
                    .effective_latency_score()
                    .cmp(&right_stats.unwrap().effective_latency_score())
                    .then_with(|| {
                        left_stats
                            .unwrap()
                            .failures
                            .cmp(&right_stats.unwrap().failures)
                    })
                    .then_with(|| baseline[&left.id].cmp(&baseline[&right.id])),
                (true, false) => std::cmp::Ordering::Less,
                (false, true) => std::cmp::Ordering::Greater,
                (false, false) => left_stats
                    .map_or(0, |stats| stats.failures)
                    .cmp(&right_stats.map_or(0, |stats| stats.failures))
                    .then_with(|| baseline[&left.id].cmp(&baseline[&right.id])),
            }
        });

        ordered
    }
}

impl HedgePeerStats {
    fn effective_latency_score(&self) -> u128 {
        let penalty_multiplier = u128::from(self.failures).saturating_add(1);
        self.latency_score_micros.saturating_mul(penalty_multiplier)
    }
}

fn encode_durable_record<T: Serialize>(payload: &T) -> Result<String> {
    let payload = serde_json::to_string(payload).context("encode durable payload")?;
    let envelope = DurableEnvelopeRef {
        version: DURABLE_FORMAT_VERSION,
        checksum: durable_checksum(payload.as_bytes()),
        payload: &payload,
    };
    serde_json::to_string(&envelope).context("encode durable envelope")
}

fn decode_durable_record<T: DeserializeOwned>(raw: &str) -> Result<T> {
    if let Ok(envelope) = serde_json::from_str::<DurableEnvelope>(raw) {
        if envelope.version != DURABLE_FORMAT_VERSION {
            bail!(
                "unsupported durable record version {}; expected {}",
                envelope.version,
                DURABLE_FORMAT_VERSION
            );
        }
        let checksum = durable_checksum(envelope.payload.as_bytes());
        if checksum != envelope.checksum {
            bail!(
                "durable record checksum mismatch: got {}, expected {}",
                checksum,
                envelope.checksum
            );
        }
        return serde_json::from_str(&envelope.payload).context("decode durable payload");
    }

    serde_json::from_str(raw).context("decode legacy durable record")
}

fn durable_checksum(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf29ce484222325;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn load_node_state(id: NodeId, data_dir: Option<&FsPath>) -> Result<NodeState> {
    let snapshot_path = data_dir.map(|dir| dir.join(format!("node-{id}-snapshot.json")));
    let command_log_path = data_dir.map(|dir| dir.join(format!("node-{id}-commands.jsonl")));
    let record_log_path = data_dir.map(|dir| dir.join(format!("node-{id}-records.jsonl")));
    if let Some(dir) = data_dir {
        fs::create_dir_all(dir).with_context(|| format!("create data dir {}", dir.display()))?;
        recover_interrupted_restore(id, dir)?;
    }

    let mut state = NodeState {
        recorder: Recorder::new(id),
        kv: KvState::default(),
        batch_contents: HashMap::new(),
        active_batch_ids: HashSet::new(),
        recorded_batch_ids: HashMap::new(),
        decided: BTreeMap::new(),
        applied_commands: BTreeMap::new(),
        applied_results: BTreeMap::new(),
        snapshot_path: None,
        command_log_path: None,
        record_log_path: None,
        persisted_slots: HashSet::new(),
        last_snapshot_next_apply: 0,
        next_apply: 0,
        next_propose: 0,
    };

    if let Some(path) = &snapshot_path {
        if path.exists() {
            let raw = fs::read_to_string(path)
                .with_context(|| format!("read snapshot {}", path.display()))?;
            let snapshot: NodeSnapshot = decode_durable_record(raw.trim_end())
                .with_context(|| format!("decode snapshot {}", path.display()))?;
            state.kv = snapshot.kv;
            state.batch_contents = snapshot.batch_contents;
            state.decided = snapshot.decided;
            state.applied_commands = snapshot.applied_commands;
            state.applied_results = snapshot.applied_results;
            state.next_apply = snapshot.next_apply;
            state.next_propose = snapshot.next_propose.max(snapshot.next_apply);
            state.last_snapshot_next_apply = snapshot.next_apply;
            state
                .validate_and_index_batch_contents()
                .with_context(|| format!("validate snapshot {} batch content", path.display()))?;
            state.persisted_slots = state
                .applied_commands
                .keys()
                .chain(state.decided.keys())
                .copied()
                .collect();
        }
    }
    let replay_floor = state.next_apply;

    if let Some(path) = &record_log_path {
        if path.exists() {
            let file = fs::File::open(path)
                .with_context(|| format!("open record log {}", path.display()))?;
            let lines = BufReader::new(file)
                .lines()
                .collect::<std::io::Result<Vec<_>>>()
                .with_context(|| format!("read record log {}", path.display()))?;
            for (index, line) in lines.iter().enumerate() {
                if line.trim().is_empty() {
                    continue;
                }
                let entry: DurableRecordRequest = match decode_durable_record(line) {
                    Ok(entry) => entry,
                    Err(_) if index + 1 == lines.len() && is_torn_final_record(line) => break,
                    Err(error) => return Err(error).context("decode record log entry"),
                };
                if entry.request.slot < replay_floor {
                    continue;
                }
                if let Some(content) = entry.batch_content {
                    validate_batch_content(&content)
                        .context("validate record-log batch content")?;
                    if let Some(existing) = state.batch_contents.get(&content.id) {
                        if existing != &content.command {
                            bail!("conflicting record-log content for batch {}", content.id.0);
                        }
                    } else {
                        state.batch_contents.insert(content.id, content.command);
                    }
                }
                if let ConsensusValue::Batch(id) = &entry.request.proposal.value {
                    state
                        .recorded_batch_ids
                        .entry(id.clone())
                        .and_modify(|slot| *slot = (*slot).max(entry.request.slot))
                        .or_insert(entry.request.slot);
                }
                state.recorder.record(
                    entry.request.slot,
                    entry.request.step,
                    entry.request.proposal,
                );
            }
        }
    }

    if let Some(path) = &command_log_path {
        if path.exists() {
            let file = fs::File::open(path)
                .with_context(|| format!("open command log {}", path.display()))?;
            let lines = BufReader::new(file)
                .lines()
                .collect::<std::io::Result<Vec<_>>>()
                .with_context(|| format!("read command log {}", path.display()))?;
            for (index, line) in lines.iter().enumerate() {
                if line.trim().is_empty() {
                    continue;
                }
                let entry: ApplyRequest = match decode_durable_record(line) {
                    Ok(entry) => entry,
                    Err(_) if index + 1 == lines.len() && is_torn_final_record(line) => break,
                    Err(error) => return Err(error).context("decode command log entry"),
                };
                if entry.slot < replay_floor {
                    continue;
                }
                state.apply_decision(entry.slot, entry.command)?;
                state.persisted_slots.insert(entry.slot);
            }
        }
    }

    state.snapshot_path = snapshot_path;
    state.command_log_path = command_log_path;
    state.record_log_path = record_log_path;
    Ok(state)
}

fn sync_parent_dir(path: &FsPath) -> Result<()> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    let parent = if parent.as_os_str().is_empty() {
        FsPath::new(".")
    } else {
        parent
    };
    fs::File::open(parent)
        .with_context(|| format!("open parent dir {}", parent.display()))?
        .sync_all()
        .with_context(|| format!("sync parent dir {}", parent.display()))
}

fn is_torn_final_record(raw: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(raw).is_err()
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct NetworkDecision {
    slot: Slot,
    value: Command,
    step: Step,
    fast_path: bool,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct ConsensusDecision {
    slot: Slot,
    value: ConsensusValue,
    step: Step,
    fast_path: bool,
}

pub fn parse_peer(raw: &str) -> Result<Peer> {
    let (id, url) = raw
        .split_once('=')
        .ok_or_else(|| anyhow!("peer must be formatted as id=url"))?;
    Ok(Peer {
        id: id
            .parse()
            .with_context(|| format!("parse peer id in {raw}"))?,
        url: url.trim_end_matches('/').to_string(),
    })
}

fn validate_node_config(config: &NodeConfig) -> Result<()> {
    if config.peers.is_empty() {
        bail!("node needs at least one peer, including itself");
    }
    if !config.peers.iter().any(|peer| peer.id == config.id) {
        bail!("peer list must include this node id {}", config.id);
    }
    let mut peer_ids = HashSet::with_capacity(config.peers.len());
    for peer in &config.peers {
        if !peer_ids.insert(peer.id) {
            bail!("duplicate peer id {}", peer.id);
        }
        validate_peer_url(&peer.url)?;
    }

    if config.cluster_token == config.client_token {
        bail!("cluster token and client token must be distinct");
    }
    if config.cluster_token.trim().is_empty() || config.client_token.trim().is_empty() {
        bail!("cluster token and client token must be non-empty");
    }
    if config.max_client_request_bytes == 0 || config.max_peer_request_bytes == 0 {
        bail!("max request bytes must be greater than zero");
    }
    let minimum_peer_limit = config
        .max_client_request_bytes
        .checked_add(PEER_REQUEST_HEADROOM_BYTES)
        .ok_or_else(|| anyhow!("max client request bytes is too large"))?;
    if config.max_peer_request_bytes < minimum_peer_limit {
        bail!(
            "max peer request bytes must be at least {PEER_REQUEST_HEADROOM_BYTES} bytes larger than max client request bytes"
        );
    }
    let remote_peers = config
        .peers
        .iter()
        .filter(|peer| peer.id != config.id)
        .map(|peer| peer.id)
        .collect::<HashSet<_>>();
    if !remote_peers.is_empty() && config.node_signing_key.trim().is_empty() {
        bail!("node signing key must be non-empty when remote peers are configured");
    }
    for peer_id in &remote_peers {
        let Some(keys) = config.peer_signing_keys.get(peer_id) else {
            bail!("missing signing key for peer node id {peer_id}");
        };
        if keys.is_empty() {
            bail!("at least one signing key for peer node id {peer_id} is required");
        }
        let mut seen = HashSet::with_capacity(keys.len());
        for key in keys {
            if key.trim().is_empty() {
                bail!("signing key for peer node id {peer_id} must be non-empty");
            }
            if !seen.insert(key) {
                bail!("duplicate signing key for peer node id {peer_id}");
            }
        }
    }
    for (peer_id, keys) in &config.peer_signing_keys {
        if *peer_id == config.id {
            bail!(
                "peer signing keys must not include this node id {}",
                config.id
            );
        }
        if keys.is_empty() {
            bail!("at least one signing key for peer node id {peer_id} is required");
        }
        let mut seen = HashSet::with_capacity(keys.len());
        for key in keys {
            if key.trim().is_empty() {
                bail!("signing key for peer node id {peer_id} must be non-empty");
            }
            if !seen.insert(key) {
                bail!("duplicate signing key for peer node id {peer_id}");
            }
        }
    }
    Ok(())
}

fn ensure_reload_quorum_intersection(current: &[Peer], next: &[Peer]) -> Result<()> {
    let current_ids = current.iter().map(|peer| peer.id).collect::<HashSet<_>>();
    let next_ids = next.iter().map(|peer| peer.id).collect::<HashSet<_>>();
    let union_size = current_ids.union(&next_ids).count();
    let current_quorum = quorum_size(current.len());
    let next_quorum = quorum_size(next.len());
    if current_quorum + next_quorum <= union_size {
        bail!(
            "runtime reload member set does not guarantee old/new quorum intersection; apply smaller add/remove steps"
        );
    }
    Ok(())
}

fn node_data_files(id: NodeId, dir: &FsPath) -> [(&'static str, PathBuf); 3] {
    [
        ("snapshot", dir.join(format!("node-{id}-snapshot.json"))),
        ("commands", dir.join(format!("node-{id}-commands.jsonl"))),
        ("records", dir.join(format!("node-{id}-records.jsonl"))),
    ]
}

fn backup_manifest_path(backup_dir: &FsPath, id: NodeId) -> PathBuf {
    backup_dir.join(format!("node-{id}-backup.json"))
}

fn sync_file(path: &FsPath) -> Result<()> {
    fs::File::open(path)
        .with_context(|| format!("open {} for sync", path.display()))?
        .sync_all()
        .with_context(|| format!("sync {}", path.display()))
}

fn copy_atomic(source: &FsPath, dest: &FsPath) -> Result<()> {
    let temp = unique_temp_path(dest, "tmp")?;
    fs::copy(source, &temp)
        .with_context(|| format!("copy {} to {}", source.display(), temp.display()))?;
    sync_file(&temp)?;
    fs::rename(&temp, dest)
        .with_context(|| format!("install {} over {}", temp.display(), dest.display()))?;
    sync_parent_dir(dest)
}

fn write_backup_manifest(path: &FsPath, report: &NodeDataBackupReport) -> Result<()> {
    let temp_path = path.with_extension("json.tmp");
    {
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&temp_path)
            .with_context(|| format!("open backup manifest temp {}", temp_path.display()))?;
        serde_json::to_writer_pretty(&mut file, report)
            .with_context(|| format!("write backup manifest {}", temp_path.display()))?;
        writeln!(file)
            .with_context(|| format!("finish backup manifest {}", temp_path.display()))?;
        file.sync_all()
            .with_context(|| format!("sync backup manifest temp {}", temp_path.display()))?;
    }
    fs::rename(&temp_path, path).with_context(|| {
        format!(
            "install backup manifest {} over {}",
            temp_path.display(),
            path.display()
        )
    })?;
    sync_parent_dir(path)
}

fn stable_parent(path: &FsPath) -> &FsPath {
    path.parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| FsPath::new("."))
}

fn rollback_directory_publish(dest: &FsPath, rollback_dir: &FsPath) {
    if dest.exists() {
        let _ = fs::remove_dir_all(dest);
    }
    if rollback_dir.exists() {
        let _ = fs::rename(rollback_dir, dest);
    }
}

fn publish_staged_directory(
    staging_dir: &FsPath,
    dest: &FsPath,
    rollback_dir: &FsPath,
) -> Result<()> {
    if dest.exists() {
        if !dest.is_dir() {
            bail!(
                "backup path {} exists but is not a directory",
                dest.display()
            );
        }
        fs::rename(dest, rollback_dir)
            .with_context(|| format!("move existing backup {} to rollback", dest.display()))?;
    }
    if let Err(error) = fs::rename(staging_dir, dest) {
        rollback_directory_publish(dest, rollback_dir);
        return Err(error).with_context(|| {
            format!(
                "publish staged backup {} to {}",
                staging_dir.display(),
                dest.display()
            )
        });
    }
    sync_parent_dir(dest)?;
    let _ = fs::remove_dir_all(rollback_dir);
    Ok(())
}

fn rollback_restore(id: NodeId, data_dir: &FsPath, rollback_dir: &FsPath, installed: &[String]) {
    for name in installed {
        let _ = fs::remove_file(data_dir.join(name));
    }
    for (_, dest) in node_data_files(id, data_dir) {
        let Some(name) = dest.file_name() else {
            continue;
        };
        let rollback = rollback_dir.join(name);
        if rollback.exists() {
            let _ = fs::rename(&rollback, &dest);
        }
    }
    let _ = fs::remove_dir_all(rollback_dir);
}

fn recover_interrupted_restore(id: NodeId, data_dir: &FsPath) -> Result<()> {
    if !data_dir.is_dir() {
        return Ok(());
    }
    let prefix = format!(".node-{id}-restore-rollback-");
    let mut rollback_dirs = fs::read_dir(data_dir)
        .with_context(|| format!("read data dir {}", data_dir.display()))?
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| {
            let path = entry.path();
            let name = path.file_name()?.to_str()?;
            (path.is_dir() && name.starts_with(&prefix)).then_some(path)
        })
        .collect::<Vec<_>>();
    rollback_dirs.sort();

    for rollback_dir in rollback_dirs {
        for (_, dest) in node_data_files(id, data_dir) {
            if dest.exists() {
                fs::remove_file(&dest).with_context(|| {
                    format!("remove interrupted restore file {}", dest.display())
                })?;
            }
        }
        for (_, dest) in node_data_files(id, data_dir) {
            let Some(name) = dest.file_name() else {
                continue;
            };
            let rollback = rollback_dir.join(name);
            if rollback.exists() {
                fs::rename(&rollback, &dest).with_context(|| {
                    format!(
                        "restore interrupted rollback {} to {}",
                        rollback.display(),
                        dest.display()
                    )
                })?;
            }
        }
        fs::remove_dir_all(&rollback_dir)
            .with_context(|| format!("remove restore rollback dir {}", rollback_dir.display()))?;
        sync_file(data_dir)?;
    }
    Ok(())
}

fn install_restored_node_files(
    id: NodeId,
    data_dir: &FsPath,
    staging_dir: &FsPath,
    files: &[String],
    force: bool,
) -> Result<()> {
    fs::create_dir_all(data_dir)
        .with_context(|| format!("create data dir {}", data_dir.display()))?;
    for (_, dest) in node_data_files(id, data_dir) {
        if dest.exists() && !force {
            bail!(
                "destination node data file {} exists; pass --force to replace it",
                dest.display()
            );
        }
    }

    let rollback_dir = data_dir.join(format!(
        ".node-{id}-restore-rollback-{}",
        unique_work_suffix()?
    ));
    fs::create_dir_all(&rollback_dir)
        .with_context(|| format!("create restore rollback dir {}", rollback_dir.display()))?;
    for (_, dest) in node_data_files(id, data_dir) {
        if !dest.exists() {
            continue;
        }
        let Some(name) = dest.file_name() else {
            bail!("node data path {} has no file name", dest.display());
        };
        fs::rename(&dest, rollback_dir.join(name))
            .with_context(|| format!("move {} to restore rollback", dest.display()))?;
    }

    let mut installed = Vec::new();
    for name in files {
        let source = staging_dir.join(name);
        let dest = data_dir.join(name);
        if let Err(error) = fs::rename(&source, &dest) {
            rollback_restore(id, data_dir, &rollback_dir, &installed);
            return Err(error).with_context(|| {
                format!(
                    "install restored node data {} over {}",
                    source.display(),
                    dest.display()
                )
            });
        }
        installed.push(name.clone());
    }
    if let Err(error) = sync_file(data_dir) {
        rollback_restore(id, data_dir, &rollback_dir, &installed);
        return Err(error);
    }
    fs::remove_dir_all(&rollback_dir)
        .with_context(|| format!("remove restore rollback dir {}", rollback_dir.display()))
}

pub fn backup_node_data(
    id: NodeId,
    data_dir: impl AsRef<FsPath>,
    backup_dir: impl AsRef<FsPath>,
) -> Result<NodeDataBackupReport> {
    let data_dir = data_dir.as_ref();
    let backup_dir = backup_dir.as_ref();
    if !data_dir.is_dir() {
        bail!("data dir {} does not exist", data_dir.display());
    }
    let state = load_node_state(id, Some(data_dir)).context("validate source node data")?;
    let backup_parent = stable_parent(backup_dir);
    fs::create_dir_all(backup_parent)
        .with_context(|| format!("create backup parent dir {}", backup_parent.display()))?;
    let staging_dir = backup_parent.join(format!(
        ".node-{id}-backup-staging-{}",
        unique_work_suffix()?
    ));
    let rollback_dir = backup_parent.join(format!(
        ".node-{id}-backup-rollback-{}",
        unique_work_suffix()?
    ));
    if staging_dir.exists() || rollback_dir.exists() {
        bail!("backup staging or rollback directory already exists");
    }
    fs::create_dir_all(&staging_dir)
        .with_context(|| format!("create backup staging dir {}", staging_dir.display()))?;
    let mut files = Vec::new();
    for (_, source) in node_data_files(id, data_dir) {
        if !source.exists() {
            continue;
        }
        let Some(name) = source.file_name() else {
            bail!("node data path {} has no file name", source.display());
        };
        let name = name.to_string_lossy().to_string();
        copy_atomic(&source, &staging_dir.join(&name))?;
        files.push(name);
    }
    files.sort();
    let report = NodeDataBackupReport {
        node_id: id,
        backup_format_version: DURABLE_FORMAT_VERSION,
        files,
        next_apply: state.next_apply,
        next_propose: state.next_propose,
    };
    write_backup_manifest(&backup_manifest_path(&staging_dir, id), &report)?;
    let staged = load_node_state(id, Some(&staging_dir)).context("validate staged backup data")?;
    if staged.next_apply != report.next_apply || staged.next_propose != report.next_propose {
        bail!(
            "staged backup cursors next_apply={} next_propose={} do not match source next_apply={} next_propose={}",
            staged.next_apply,
            staged.next_propose,
            report.next_apply,
            report.next_propose
        );
    }
    publish_staged_directory(&staging_dir, backup_dir, &rollback_dir)?;
    Ok(report)
}

pub fn restore_node_data(
    id: NodeId,
    data_dir: impl AsRef<FsPath>,
    backup_dir: impl AsRef<FsPath>,
    force: bool,
) -> Result<NodeDataBackupReport> {
    let data_dir = data_dir.as_ref();
    let backup_dir = backup_dir.as_ref();
    let manifest_path = backup_manifest_path(backup_dir, id);
    let raw = fs::read_to_string(&manifest_path)
        .with_context(|| format!("read backup manifest {}", manifest_path.display()))?;
    let report = serde_json::from_str::<NodeDataBackupReport>(&raw)
        .with_context(|| format!("parse backup manifest {}", manifest_path.display()))?;
    if report.node_id != id {
        bail!(
            "backup node id {} does not match requested node id {id}",
            report.node_id
        );
    }
    if report.backup_format_version != DURABLE_FORMAT_VERSION {
        bail!(
            "unsupported backup format version {}",
            report.backup_format_version
        );
    }
    let allowed_files = node_data_files(id, data_dir)
        .into_iter()
        .filter_map(|(_, path)| {
            path.file_name()
                .map(|name| name.to_string_lossy().to_string())
        })
        .collect::<HashSet<_>>();
    let mut expected_files = HashSet::with_capacity(report.files.len());
    for name in &report.files {
        if !allowed_files.contains(name) {
            bail!("backup manifest contains unexpected node data file {name}");
        }
        if !expected_files.insert(name.clone()) {
            bail!("backup manifest contains duplicate node data file {name}");
        }
    }
    for (_, dest) in node_data_files(id, data_dir) {
        if dest.exists() && !force {
            bail!(
                "destination node data file {} exists; pass --force to replace it",
                dest.display()
            );
        }
    }
    let staging_dir = data_dir.with_file_name(format!(
        ".node-{id}-restore-staging-{}",
        unique_work_suffix()?
    ));
    if staging_dir.exists() {
        bail!(
            "restore staging dir {} already exists",
            staging_dir.display()
        );
    }
    fs::create_dir_all(&staging_dir)
        .with_context(|| format!("create restore staging dir {}", staging_dir.display()))?;
    for name in &report.files {
        let source = backup_dir.join(name);
        if !source.is_file() {
            bail!("backup file {} is missing", source.display());
        }
        copy_atomic(&source, &staging_dir.join(name))?;
    }
    let restored = load_node_state(id, Some(&staging_dir)).context("validate staged node data")?;
    if restored.next_apply != report.next_apply || restored.next_propose != report.next_propose {
        bail!(
            "restored node cursors next_apply={} next_propose={} do not match backup next_apply={} next_propose={}",
            restored.next_apply,
            restored.next_propose,
            report.next_apply,
            report.next_propose
        );
    }
    install_restored_node_files(id, data_dir, &staging_dir, &report.files, force)?;
    fs::remove_dir_all(&staging_dir)
        .with_context(|| format!("remove restore staging dir {}", staging_dir.display()))?;
    Ok(report)
}

pub fn read_cluster_manifest(path: impl AsRef<FsPath>) -> Result<ClusterManifest> {
    let path = path.as_ref();
    let raw = fs::read_to_string(path)
        .with_context(|| format!("read cluster manifest {}", path.display()))?;
    serde_json::from_str::<ClusterManifest>(&raw)
        .with_context(|| format!("parse cluster manifest {}", path.display()))
}

pub fn write_cluster_manifest(path: impl AsRef<FsPath>, manifest: &ClusterManifest) -> Result<()> {
    manifest.validate_static()?;
    let path = path.as_ref();
    let _lock = ClusterManifestLock::acquire(path)?;
    write_cluster_manifest_unlocked(path, manifest)
}

pub fn update_cluster_manifest(
    path: impl AsRef<FsPath>,
    update: impl FnOnce(&mut ClusterManifest) -> Result<()>,
) -> Result<ClusterManifest> {
    let path = path.as_ref();
    let _lock = ClusterManifestLock::acquire(path)?;
    let mut manifest = read_cluster_manifest(path)?;
    update(&mut manifest)?;
    write_cluster_manifest_unlocked(path, &manifest)?;
    Ok(manifest)
}

fn write_cluster_manifest_unlocked(path: &FsPath, manifest: &ClusterManifest) -> Result<()> {
    manifest.validate_static()?;
    let temp_path = unique_temp_path(path, "json.tmp")?;
    {
        let mut file = OpenOptions::new()
            .create_new(true)
            .write(true)
            .truncate(true)
            .open(&temp_path)
            .with_context(|| format!("open cluster manifest temp {}", temp_path.display()))?;
        serde_json::to_writer_pretty(&mut file, manifest)
            .with_context(|| format!("write cluster manifest {}", temp_path.display()))?;
        writeln!(file)
            .with_context(|| format!("finish cluster manifest {}", temp_path.display()))?;
        file.sync_all()
            .with_context(|| format!("sync cluster manifest temp {}", temp_path.display()))?;
    }
    fs::rename(&temp_path, path).with_context(|| {
        format!(
            "install cluster manifest {} over {}",
            temp_path.display(),
            path.display()
        )
    })?;
    sync_parent_dir(path)
}

struct ClusterManifestLock {
    _file: fs::File,
}

impl ClusterManifestLock {
    fn acquire(path: &FsPath) -> Result<Self> {
        let lock_path = path.with_extension("json.lock");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&lock_path)
            .with_context(|| format!("acquire cluster manifest lock {}", lock_path.display()))?;
        file.try_lock().with_context(|| {
            format!(
                "cluster manifest lock {} is already held",
                lock_path.display()
            )
        })?;
        Ok(Self { _file: file })
    }
}

pub fn load_cluster_manifest(
    path: impl AsRef<FsPath>,
    local_id: NodeId,
) -> Result<(u64, Option<NodeId>, Vec<Peer>)> {
    let manifest = read_cluster_manifest(path)?;
    let peers = manifest.peers_for_node(local_id)?;
    Ok((manifest.generation, manifest.leader, peers))
}

impl ClusterManifest {
    pub fn validate_static(&self) -> Result<()> {
        if self.members.is_empty() {
            bail!("cluster manifest needs at least one member");
        }
        if let Some(leader) = self.leader {
            if !self.members.iter().any(|member| member.id == leader) {
                bail!("cluster manifest leader {leader} is not a member");
            }
        }

        let mut member_ids = HashSet::with_capacity(self.members.len());
        for member in &self.members {
            if !member_ids.insert(member.id) {
                bail!("duplicate cluster member id {}", member.id);
            }
            validate_peer_url(&member.url)?;
            validate_placement(member)?;
        }
        Ok(())
    }

    pub fn peers_for_node(&self, local_id: NodeId) -> Result<Vec<Peer>> {
        self.validate_static()?;
        if !self.members.iter().any(|member| member.id == local_id) {
            bail!("cluster manifest must include this node id {local_id}");
        }

        Ok(self
            .members
            .iter()
            .map(|member| Peer {
                id: member.id,
                url: member.url.trim_end_matches('/').to_string(),
            })
            .collect())
    }

    pub fn plan_placement(&self, replica_count: usize) -> Result<PlacementPlan> {
        self.validate_static()?;
        if replica_count == 0 || replica_count > self.members.len() {
            bail!(
                "replica count must be between 1 and the {} allowed members",
                self.members.len()
            );
        }
        if replica_count % 2 == 0 {
            bail!("replica count must be odd to form a 2f+1 crash-fault configuration");
        }

        let candidates = self
            .members
            .iter()
            .map(|member| {
                let placement = member.placement.as_ref().ok_or_else(|| {
                    anyhow!("allowed member {} needs placement metadata", member.id)
                })?;
                let region = placement
                    .region
                    .as_deref()
                    .ok_or_else(|| anyhow!("allowed member {} needs a region", member.id))?
                    .trim()
                    .to_string();
                let zone = placement
                    .zone
                    .as_deref()
                    .ok_or_else(|| anyhow!("allowed member {} needs a zone", member.id))?
                    .trim()
                    .to_string();
                Ok((member, region.clone(), format!("{region}/{zone}")))
            })
            .collect::<Result<Vec<_>>>()?;

        let mut selected = Vec::with_capacity(replica_count);
        let mut selected_ids = HashSet::with_capacity(replica_count);
        let mut region_counts = HashMap::<String, usize>::new();
        let mut zone_counts = HashMap::<String, usize>::new();
        while selected.len() < replica_count {
            let (member, region, zone) = candidates
                .iter()
                .filter(|(member, _, _)| !selected_ids.contains(&member.id))
                .max_by_key(|(member, region, zone)| {
                    (
                        !zone_counts.contains_key(zone),
                        !region_counts.contains_key(region),
                        Reverse(*zone_counts.get(zone).unwrap_or(&0)),
                        Reverse(*region_counts.get(region).unwrap_or(&0)),
                        Reverse(member.id),
                    )
                })
                .expect("validated replica count leaves an unselected candidate");
            selected_ids.insert(member.id);
            *region_counts.entry(region.clone()).or_default() += 1;
            *zone_counts.entry(zone.clone()).or_default() += 1;
            selected.push((*member).clone());
        }
        selected.sort_by_key(|member| member.id);

        let quorum = quorum_size(replica_count);
        let tolerated_replica_faults = replica_count - quorum;
        let survives_any_single_region_loss = region_counts
            .values()
            .all(|count| replica_count - count >= quorum);
        let survives_any_single_zone_loss = zone_counts
            .values()
            .all(|count| replica_count - count >= quorum);
        if !survives_any_single_zone_loss {
            bail!(
                "allowed locations cannot place {replica_count} replicas while retaining quorum after any single-zone loss"
            );
        }

        let leader = self
            .leader
            .filter(|leader| selected_ids.contains(leader))
            .or_else(|| selected.first().map(|member| member.id));
        Ok(PlacementPlan {
            manifest: ClusterManifest {
                generation: 0,
                leader,
                members: selected,
            },
            replica_count,
            tolerated_replica_faults,
            quorum_size: quorum,
            distinct_regions: region_counts.len(),
            distinct_zones: zone_counts.len(),
            survives_any_single_region_loss,
            survives_any_single_zone_loss,
        })
    }

    pub fn add_member(&mut self, mut member: ClusterMember) -> Result<()> {
        if self.members.iter().any(|current| current.id == member.id) {
            bail!("cluster member {} already exists", member.id);
        }
        member.url = member.url.trim_end_matches('/').to_string();
        let mut updated = self.clone();
        updated.members.push(member);
        updated.bump_generation()?;
        updated.validate_static()?;
        *self = updated;
        Ok(())
    }

    pub fn remove_member(&mut self, id: NodeId, replacement_leader: Option<NodeId>) -> Result<()> {
        let index = self
            .members
            .iter()
            .position(|member| member.id == id)
            .ok_or_else(|| anyhow!("cluster member {id} does not exist"))?;
        if self.members.len() == 1 {
            bail!("cannot remove the last cluster member");
        }
        if self.leader == Some(id) && replacement_leader.is_none() {
            bail!("removing the current leader requires a replacement leader");
        }
        if let Some(replacement_leader) = replacement_leader {
            if replacement_leader == id
                || !self
                    .members
                    .iter()
                    .any(|member| member.id == replacement_leader)
            {
                bail!("replacement leader {replacement_leader} is not a remaining member");
            }
        }

        let mut updated = self.clone();
        updated.members.remove(index);
        if updated.leader == Some(id) {
            updated.leader = replacement_leader;
        } else if let Some(replacement_leader) = replacement_leader {
            updated.leader = Some(replacement_leader);
        }
        updated.bump_generation()?;
        updated.validate_static()?;
        *self = updated;
        Ok(())
    }

    pub fn set_leader(&mut self, leader: NodeId) -> Result<()> {
        let mut updated = self.clone();
        updated.leader = Some(leader);
        updated.bump_generation()?;
        updated.validate_static()?;
        *self = updated;
        Ok(())
    }

    fn bump_generation(&mut self) -> Result<()> {
        self.generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| anyhow!("cluster manifest generation overflow"))?;
        Ok(())
    }
}

fn validate_placement(member: &ClusterMember) -> Result<()> {
    if let Some(placement) = &member.placement {
        validate_placement_label(member.id, "region", placement.region.as_deref())?;
        validate_placement_label(member.id, "zone", placement.zone.as_deref())?;
    }
    Ok(())
}

fn validate_placement_label(id: NodeId, field: &str, value: Option<&str>) -> Result<()> {
    if value.is_some_and(|value| value.trim().is_empty()) {
        bail!("cluster member {id} placement {field} must be non-empty when set");
    }
    Ok(())
}

fn validate_peer_url(raw: &str) -> Result<()> {
    let url = reqwest::Url::parse(raw).with_context(|| format!("parse peer URL {raw}"))?;
    match url.scheme() {
        "https" => Ok(()),
        "http" if is_loopback_host(url.host_str()) => Ok(()),
        "http" => bail!("peer URL {raw} uses cleartext HTTP outside loopback"),
        scheme => bail!("peer URL {raw} uses unsupported scheme {scheme}"),
    }
}

fn is_loopback_host(host: Option<&str>) -> bool {
    matches!(host, Some("localhost" | "127.0.0.1" | "::1" | "[::1]"))
}

pub async fn serve(
    config: NodeConfig,
    bind: SocketAddr,
    tls_config: Option<NodeTlsConfig>,
) -> Result<()> {
    if tls_config.is_none() && !bind.ip().is_loopback() {
        bail!("plain HTTP listener is only allowed on loopback; configure TLS for bind address {bind}");
    }
    let state = AppState::new(config)?;
    let catch_up_interval = state.config().catch_up_interval;
    spawn_anti_entropy_loop(state.clone(), catch_up_interval);
    let router = state.router();

    if let Some(tls_config) = tls_config {
        let server_config = build_server_tls_config(&tls_config).with_context(|| {
            format!(
                "load TLS certificate {} and key {}",
                tls_config.cert_path.display(),
                tls_config.key_path.display()
            )
        })?;
        let handle = axum_server::Handle::new();
        spawn_axum_server_shutdown(handle.clone());
        return axum_server::bind_rustls(bind, server_config)
            .handle(handle)
            .serve(router.into_make_service())
            .await
            .context("serve TLS node");
    }

    let listener = tokio::net::TcpListener::bind(bind)
        .await
        .with_context(|| format!("bind {bind}"))?;
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("serve node")
}

fn spawn_axum_server_shutdown(handle: axum_server::Handle<SocketAddr>) {
    tokio::spawn(async move {
        shutdown_signal().await;
        handle.graceful_shutdown(Some(Duration::from_secs(10)));
    });
}

fn spawn_anti_entropy_loop(
    state: AppState,
    interval: Duration,
) -> Option<tokio::task::JoinHandle<()>> {
    if interval.is_zero() {
        return None;
    }
    Some(tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        loop {
            ticker.tick().await;
            if let Err(error) = state.catch_up_from_peers().await {
                tracing::warn!(%error, "background catch-up failed");
            }
        }
    }))
}

fn build_server_tls_config(
    tls_config: &NodeTlsConfig,
) -> Result<axum_server::tls_rustls::RustlsConfig> {
    install_rustls_crypto_provider();
    let certs = read_pem_certificates(&tls_config.cert_path)?;
    let key = read_pem_private_key(&tls_config.key_path)?;
    let builder = ServerConfig::builder();
    let mut server_config = if let Some(client_ca_path) = &tls_config.client_ca_cert_path {
        let verifier_roots = Arc::new(read_root_cert_store(client_ca_path)?);
        let verifier = WebPkiClientVerifier::builder(verifier_roots)
            .build()
            .map_err(|error| anyhow!("build client certificate verifier: {error}"))?;
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .map_err(|error| anyhow!("build mTLS server config: {error}"))?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|error| anyhow!("build TLS server config: {error}"))?
    };
    server_config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(axum_server::tls_rustls::RustlsConfig::from_config(
        Arc::new(server_config),
    ))
}

fn build_http_client(timeout: Duration, tls_config: &OutboundTlsConfig) -> Result<Client> {
    let mut builder = Client::builder();
    if !timeout.is_zero() {
        builder = builder.timeout(timeout);
    }
    if tls_config.ca_cert_path.is_some() || tls_config.client_cert_path.is_some() {
        install_rustls_crypto_provider();
        builder = builder.use_rustls_tls();
    }
    if let Some(ca_cert_path) = &tls_config.ca_cert_path {
        let raw = fs::read(ca_cert_path)
            .with_context(|| format!("read TLS CA certificate {}", ca_cert_path.display()))?;
        let certs = reqwest::Certificate::from_pem_bundle(&raw)
            .context("parse TLS CA certificate bundle")?;
        if certs.is_empty() {
            bail!(
                "TLS CA certificate bundle {} is empty",
                ca_cert_path.display()
            );
        }
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    match (&tls_config.client_cert_path, &tls_config.client_key_path) {
        (Some(cert_path), Some(key_path)) => {
            let mut identity_pem = fs::read(cert_path)
                .with_context(|| format!("read TLS client certificate {}", cert_path.display()))?;
            let key = fs::read(key_path)
                .with_context(|| format!("read TLS client key {}", key_path.display()))?;
            identity_pem.extend_from_slice(b"\n");
            identity_pem.extend_from_slice(&key);
            let identity = reqwest::Identity::from_pem(&identity_pem).with_context(|| {
                format!(
                    "parse TLS client certificate {} and key {}",
                    cert_path.display(),
                    key_path.display()
                )
            })?;
            builder = builder.identity(identity);
        }
        (None, None) => {}
        (Some(_), None) => bail!("TLS client certificate requires a TLS client key"),
        (None, Some(_)) => bail!("TLS client key requires a TLS client certificate"),
    }
    builder.build().context("build HTTP client")
}

fn install_rustls_crypto_provider() {
    let _ = rustls::crypto::ring::default_provider().install_default();
}

fn read_root_cert_store(path: &FsPath) -> Result<RootCertStore> {
    let certs = read_pem_certificates(path)?;
    let mut roots = RootCertStore::empty();
    let (valid, invalid) = roots.add_parsable_certificates(certs);
    if invalid > 0 {
        bail!(
            "TLS CA bundle {} contains {invalid} invalid certificate(s)",
            path.display()
        );
    }
    if valid == 0 {
        bail!("TLS CA bundle {} contains no certificates", path.display());
    }
    Ok(roots)
}

fn read_pem_certificates(path: &FsPath) -> Result<Vec<CertificateDer<'static>>> {
    let raw = fs::read(path).with_context(|| format!("read certificate {}", path.display()))?;
    let certs = CertificateDer::pem_slice_iter(&raw)
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("parse certificate {}", path.display()))?;
    if certs.is_empty() {
        bail!(
            "certificate file {} contains no certificates",
            path.display()
        );
    }
    Ok(certs)
}

fn read_pem_private_key(path: &FsPath) -> Result<PrivateKeyDer<'static>> {
    let raw = fs::read(path).with_context(|| format!("read private key {}", path.display()))?;
    let mut keys = PrivateKeyDer::pem_slice_iter(&raw);
    let key = keys
        .next()
        .transpose()
        .with_context(|| format!("parse private key {}", path.display()))?
        .ok_or_else(|| anyhow!("private key file {} contains no key", path.display()))?;
    if keys.next().is_some() {
        bail!("private key file {} contains multiple keys", path.display());
    }
    Ok(key)
}

pub async fn submit(
    node: &str,
    token: &str,
    request_id: RequestId,
    command: Command,
) -> Result<ClientResponse> {
    submit_with_tls(
        node,
        token,
        request_id,
        command,
        &OutboundTlsConfig::default(),
    )
    .await
}

pub async fn submit_with_tls(
    node: &str,
    token: &str,
    request_id: RequestId,
    command: Command,
    tls_config: &OutboundTlsConfig,
) -> Result<ClientResponse> {
    let client = build_http_client(Duration::ZERO, tls_config)?;
    let response = client
        .post(format!("{}/command", node.trim_end_matches('/')))
        .header("x-meerkat-client-token", token)
        .json(&ClientCommand {
            request_id,
            command,
        })
        .send()
        .await
        .context("submit command")?;
    if !response.status().is_success() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        bail!("command status {status}: {body}");
    }
    response
        .json::<ClientResponse>()
        .await
        .context("decode command response")
}

async fn submit_local_command_to_peer(
    client: &Client,
    node: &str,
    auth: PeerRequestAuth<'_>,
    cluster_generation: u64,
    priority_leader: bool,
    request_id: RequestId,
    command: Command,
) -> Result<ClientResponse> {
    let response = signed_json_request(
        client,
        reqwest::Method::POST,
        node,
        "/command/local",
        auth,
        &PeerClientCommand {
            cluster_generation,
            priority_leader,
            request: ClientCommand {
                request_id,
                command,
            },
        },
    )
    .await
    .context("submit local command to peer")?;
    if !response.status().is_success() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        bail!("local command status {status}: {body}");
    }
    response
        .json::<ClientResponse>()
        .await
        .context("decode local command response")
}

async fn fetch_decisions_from_peer(
    client: &Client,
    node: &str,
    auth: PeerRequestAuth<'_>,
    cluster_generation: u64,
    from: Slot,
) -> Result<DecisionBatch> {
    let path = decision_path(from, cluster_generation);
    let response = signed_empty_request(client, reqwest::Method::GET, node, &path, auth)
        .await
        .context("fetch decisions from peer")?;
    if !response.status().is_success() {
        let status = response.status();
        let body = response.text().await.unwrap_or_default();
        bail!("decisions status {status}: {body}");
    }
    response
        .json::<DecisionBatch>()
        .await
        .context("decode decisions response")
}

fn decision_path(from: Slot, cluster_generation: u64) -> String {
    if cluster_generation == 0 {
        format!("/decisions/{from}")
    } else {
        format!("/decisions/{from}?cluster_generation={cluster_generation}")
    }
}

#[derive(Clone, Copy)]
struct PeerRequestAuth<'a> {
    token: &'a str,
    sender: NodeId,
    signing_key: &'a str,
}

async fn signed_json_request<T: Serialize>(
    client: &Client,
    method: reqwest::Method,
    node: &str,
    path: &str,
    auth: PeerRequestAuth<'_>,
    body: &T,
) -> Result<reqwest::Response> {
    let body = serde_json::to_vec(body).context("encode signed peer request")?;
    let (timestamp, signature) =
        peer_signature_headers(auth.signing_key, method.as_str(), path, auth.sender, &body)?;
    client
        .request(method, format!("{}{}", node.trim_end_matches('/'), path))
        .header("x-meerkat-cluster-token", auth.token)
        .header("x-meerkat-node-id", auth.sender.to_string())
        .header("x-meerkat-timestamp-ms", timestamp)
        .header("x-meerkat-signature", signature)
        .header(CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await
        .context("send signed peer request")
}

async fn signed_empty_request(
    client: &Client,
    method: reqwest::Method,
    node: &str,
    path: &str,
    auth: PeerRequestAuth<'_>,
) -> Result<reqwest::Response> {
    let (timestamp, signature) =
        peer_signature_headers(auth.signing_key, method.as_str(), path, auth.sender, &[])?;
    client
        .request(method, format!("{}{}", node.trim_end_matches('/'), path))
        .header("x-meerkat-cluster-token", auth.token)
        .header("x-meerkat-node-id", auth.sender.to_string())
        .header("x-meerkat-timestamp-ms", timestamp)
        .header("x-meerkat-signature", signature)
        .send()
        .await
        .context("send signed peer request")
}

pub async fn submit_to_any(
    nodes: &[String],
    token: &str,
    request_id: RequestId,
    command: Command,
    hedge_delay: Duration,
) -> Result<ClientResponse> {
    submit_to_any_with_tls(
        nodes,
        token,
        request_id,
        command,
        hedge_delay,
        &OutboundTlsConfig::default(),
    )
    .await
}

pub async fn submit_to_any_with_tls(
    nodes: &[String],
    token: &str,
    request_id: RequestId,
    command: Command,
    hedge_delay: Duration,
    tls_config: &OutboundTlsConfig,
) -> Result<ClientResponse> {
    if nodes.is_empty() {
        bail!("at least one node URL is required");
    }

    let mut pending = FuturesUnordered::new();
    for (index, node) in nodes.iter().enumerate() {
        let node = node.clone();
        let token = token.to_string();
        let request_id = request_id.clone();
        let command = command.clone();
        let delay = scheduled_hedge_delay(hedge_delay, index);
        let tls_config = tls_config.clone();
        pending.push(async move {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            submit_with_tls(&node, &token, request_id, command, &tls_config).await
        });
    }

    let mut last_error = None;
    while let Some(result) = pending.next().await {
        match result {
            Ok(response) => return Ok(response),
            Err(error) => last_error = Some(error),
        }
    }

    Err(last_error.unwrap_or_else(|| anyhow!("no submit attempts completed")))
}

pub async fn read_stale(node: &str, token: &str, key: &str) -> Result<Option<String>> {
    read_stale_with_tls(node, token, key, &OutboundTlsConfig::default()).await
}

pub async fn read_stale_with_tls(
    node: &str,
    token: &str,
    key: &str,
    tls_config: &OutboundTlsConfig,
) -> Result<Option<String>> {
    let client = build_http_client(Duration::from_secs(3), tls_config)?;
    let key = utf8_percent_encode(key, NON_ALPHANUMERIC);
    let response = client
        .get(format!("{}/stale/{}", node.trim_end_matches('/'), key))
        .header("x-meerkat-client-token", token)
        .send()
        .await
        .context("submit stale read")?
        .error_for_status()
        .context("stale read status")?
        .json::<HashMap<String, Option<String>>>()
        .await
        .context("decode stale read")?;
    Ok(response.get("value").cloned().flatten())
}

pub async fn fetch_health(node: &str) -> Result<Health> {
    fetch_health_with_tls(node, &OutboundTlsConfig::default()).await
}

pub async fn fetch_health_with_tls(node: &str, tls_config: &OutboundTlsConfig) -> Result<Health> {
    let client = build_http_client(Duration::from_secs(3), tls_config)?;
    client
        .get(format!("{}/health", node.trim_end_matches('/')))
        .send()
        .await
        .context("fetch health")?
        .error_for_status()
        .context("health status")?
        .json::<Health>()
        .await
        .context("decode health")
}

pub async fn fetch_readiness(node: &str) -> Result<Readiness> {
    fetch_readiness_with_tls(node, &OutboundTlsConfig::default()).await
}

pub async fn fetch_readiness_with_tls(
    node: &str,
    tls_config: &OutboundTlsConfig,
) -> Result<Readiness> {
    let client = build_http_client(Duration::from_secs(3), tls_config)?;
    client
        .get(format!("{}/ready", node.trim_end_matches('/')))
        .send()
        .await
        .context("fetch readiness")?
        .error_for_status()
        .context("readiness status")?
        .json::<Readiness>()
        .await
        .context("decode readiness")
}

pub async fn fetch_metrics(node: &str) -> Result<String> {
    fetch_metrics_with_tls(node, &OutboundTlsConfig::default()).await
}

pub async fn fetch_metrics_with_tls(node: &str, tls_config: &OutboundTlsConfig) -> Result<String> {
    let client = build_http_client(Duration::from_secs(3), tls_config)?;
    client
        .get(format!("{}/metrics", node.trim_end_matches('/')))
        .send()
        .await
        .context("fetch metrics")?
        .error_for_status()
        .context("metrics status")?
        .text()
        .await
        .context("decode metrics")
}

pub async fn reload_cluster(node: &str, token: &str) -> Result<ReloadClusterResponse> {
    reload_cluster_with_tls(node, token, &OutboundTlsConfig::default()).await
}

pub async fn reload_cluster_with_tls(
    node: &str,
    token: &str,
    tls_config: &OutboundTlsConfig,
) -> Result<ReloadClusterResponse> {
    let client = build_http_client(Duration::from_secs(3), tls_config)?;
    client
        .post(format!(
            "{}/admin/reload-cluster",
            node.trim_end_matches('/')
        ))
        .header("x-meerkat-cluster-token", token)
        .send()
        .await
        .context("reload cluster")?
        .error_for_status()
        .context("reload cluster status")?
        .json::<ReloadClusterResponse>()
        .await
        .context("decode reload cluster response")
}

pub async fn force_remote_snapshot(node: &str, token: &str) -> Result<SnapshotResponse> {
    force_remote_snapshot_with_tls(node, token, &OutboundTlsConfig::default()).await
}

pub async fn force_remote_snapshot_with_tls(
    node: &str,
    token: &str,
    tls_config: &OutboundTlsConfig,
) -> Result<SnapshotResponse> {
    let client = build_http_client(Duration::from_secs(3), tls_config)?;
    client
        .post(format!("{}/admin/snapshot", node.trim_end_matches('/')))
        .header("x-meerkat-cluster-token", token)
        .send()
        .await
        .context("force snapshot")?
        .error_for_status()
        .context("force snapshot status")?
        .json::<SnapshotResponse>()
        .await
        .context("decode snapshot response")
}

pub async fn fetch_cluster_status(manifest: &ClusterManifest) -> Result<ClusterStatusReport> {
    fetch_cluster_status_with_tls(manifest, &OutboundTlsConfig::default()).await
}

pub async fn fetch_cluster_status_with_tls(
    manifest: &ClusterManifest,
    tls_config: &OutboundTlsConfig,
) -> Result<ClusterStatusReport> {
    manifest.validate_static()?;
    let client = build_http_client(Duration::from_secs(3), tls_config)
        .context("build cluster status HTTP client")?;
    let mut members = Vec::with_capacity(manifest.members.len());
    for member in &manifest.members {
        members.push(fetch_member_status(&client, manifest.generation, member).await);
    }
    Ok(summarize_cluster_status(manifest.generation, members))
}

async fn fetch_member_status(
    client: &Client,
    cluster_generation: u64,
    member: &ClusterMember,
) -> ClusterMemberStatus {
    let health_result = client
        .get(format!("{}/health", member.url.trim_end_matches('/')))
        .send()
        .await
        .context("fetch health")
        .and_then(|response| response.error_for_status().context("health status"));
    let health = match health_result {
        Ok(response) => match response.json::<Health>().await.context("decode health") {
            Ok(health) => Some(health),
            Err(error) => {
                return ClusterMemberStatus {
                    id: member.id,
                    url: member.url.clone(),
                    reachable: false,
                    ready: false,
                    current_generation: false,
                    health: None,
                    readiness: None,
                    error: Some(error.to_string()),
                };
            }
        },
        Err(error) => {
            return ClusterMemberStatus {
                id: member.id,
                url: member.url.clone(),
                reachable: false,
                ready: false,
                current_generation: false,
                health: None,
                readiness: None,
                error: Some(error.to_string()),
            };
        }
    };
    let readiness = match client
        .get(format!("{}/ready", member.url.trim_end_matches('/')))
        .send()
        .await
        .context("fetch readiness")
    {
        Ok(response) => response.json::<Readiness>().await.ok(),
        Err(_) => None,
    };
    let current_generation = health
        .as_ref()
        .is_some_and(|health| health.cluster_generation == cluster_generation);
    let ready = readiness.as_ref().is_some_and(|readiness| readiness.ready);
    ClusterMemberStatus {
        id: member.id,
        url: member.url.clone(),
        reachable: true,
        ready,
        current_generation,
        health,
        readiness,
        error: None,
    }
}

fn summarize_cluster_status(
    cluster_generation: u64,
    members: Vec<ClusterMemberStatus>,
) -> ClusterStatusReport {
    let expected_peer_count = members.len();
    let quorum_size = quorum_size(expected_peer_count);
    let reachable_count = members.iter().filter(|member| member.reachable).count();
    let ready_count = members
        .iter()
        .filter(|member| member.ready && member.current_generation)
        .count();
    let current_generation_count = members
        .iter()
        .filter(|member| member.current_generation)
        .count();
    let quorum_reachable = reachable_count >= quorum_size;
    let quorum_ready = ready_count >= quorum_size;
    let all_current_generation = current_generation_count == expected_peer_count;
    ClusterStatusReport {
        cluster_generation,
        expected_peer_count,
        quorum_size,
        reachable_count,
        ready_count,
        current_generation_count,
        quorum_reachable,
        quorum_ready,
        all_current_generation,
        operational: quorum_reachable && quorum_ready && all_current_generation,
        members,
    }
}

async fn health(State(state): State<AppState>) -> Json<Health> {
    let config = state.config();
    let inner = state.inner.lock().await;
    Json(Health {
        id: config.id,
        cluster_generation: config.cluster_generation,
        next_apply: inner.next_apply,
        next_propose: inner.next_propose,
    })
}

async fn ready(State(state): State<AppState>) -> (StatusCode, Json<Readiness>) {
    let readiness = state.readiness().await;
    let status = if readiness.ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, Json(readiness))
}

async fn metrics(
    State(state): State<AppState>,
) -> ([(axum::http::HeaderName, &'static str); 1], String) {
    (
        [(CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        state.metrics_text().await,
    )
}

async fn record(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<PeerRecordRequest>,
) -> Result<Json<RecordReply<ConsensusValue>>, AppError> {
    let config = state.config();
    let sender = ensure_signed_cluster_peer(&config, &headers, "POST", "/record", &request)
        .map_err(AppError::forbidden)?;
    ensure_cluster_generation(&config, request.cluster_generation).map_err(AppError::conflict)?;
    if let ConsensusValue::Batch(id) = &request.request.proposal.value {
        state.ensure_batch_content(id, sender).await?;
    }
    Ok(Json(state.record_local(request.request).await?))
}

async fn store_batch(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<PeerBatchContent>,
) -> Result<StatusCode, AppError> {
    let config = state.config();
    ensure_signed_cluster_peer(&config, &headers, "POST", "/batch", &request)
        .map_err(AppError::forbidden)?;
    ensure_cluster_generation(&config, request.cluster_generation).map_err(AppError::conflict)?;
    state.store_batch_content(request.content).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn fetch_batch(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<BatchFetchRequest>,
) -> Result<Json<BatchContent>, AppError> {
    let config = state.config();
    ensure_signed_cluster_peer(&config, &headers, "POST", "/batch/fetch", &request)
        .map_err(AppError::forbidden)?;
    ensure_cluster_generation(&config, request.cluster_generation).map_err(AppError::conflict)?;
    let command = state
        .inner
        .lock()
        .await
        .batch_contents
        .get(&request.id)
        .cloned()
        .ok_or_else(|| AppError::not_found(anyhow!("unknown batch {}", request.id.0)))?;
    Ok(Json(BatchContent {
        id: request.id,
        command,
    }))
}

async fn command(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ClientCommand>,
) -> Result<Json<ClientResponse>, AppError> {
    ensure_client_token(&state, &headers).map_err(AppError::unauthorized)?;
    Ok(Json(
        state
            .propose_client_command_with_hedging(request.request_id, request.command)
            .await?,
    ))
}

async fn command_local(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<PeerClientCommand>,
) -> Result<Json<ClientResponse>, AppError> {
    let config = state.config();
    ensure_signed_cluster_peer(&config, &headers, "POST", "/command/local", &request)
        .map_err(AppError::forbidden)?;
    ensure_cluster_generation(&config, request.cluster_generation).map_err(AppError::conflict)?;
    Ok(Json(
        state
            .propose_client_command_with_role(
                request.request.request_id,
                request.request.command,
                request.priority_leader,
            )
            .await?,
    ))
}

async fn apply(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<PeerApplyRequest>,
) -> Result<Json<CommandResult>, AppError> {
    let config = state.config();
    ensure_signed_cluster_peer(&config, &headers, "POST", "/apply", &request)
        .map_err(AppError::forbidden)?;
    ensure_cluster_generation(&config, request.cluster_generation).map_err(AppError::conflict)?;
    Ok(Json(state.apply_local(request.request).await?))
}

async fn decisions(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(from): Path<Slot>,
    Query(query): Query<DecisionQuery>,
) -> Result<Json<DecisionBatch>, AppError> {
    let config = state.config();
    ensure_signed_cluster_peer_empty(
        &config,
        &headers,
        "GET",
        &decision_path(from, query.cluster_generation),
    )
    .map_err(AppError::forbidden)?;
    ensure_cluster_generation(&config, query.cluster_generation).map_err(AppError::conflict)?;
    Ok(Json(state.decisions_since(from).await))
}

async fn reload_cluster_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<ReloadClusterResponse>, AppError> {
    ensure_cluster_token(&state, &headers).map_err(AppError::unauthorized)?;
    Ok(Json(state.reload_cluster_manifest()?))
}

async fn snapshot_handler(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<SnapshotResponse>, AppError> {
    ensure_cluster_token(&state, &headers).map_err(AppError::unauthorized)?;
    Ok(Json(state.force_snapshot().await?))
}

async fn stale_get(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(key): Path<String>,
) -> Result<Json<HashMap<&'static str, Option<String>>>, AppError> {
    ensure_client_token(&state, &headers).map_err(AppError::unauthorized)?;
    let inner = state.inner.lock().await;
    Ok(Json(HashMap::from([(
        "value",
        inner.kv.stale_value(&key).map(ToOwned::to_owned),
    )])))
}

#[derive(Debug)]
struct AppError {
    status: StatusCode,
    error: anyhow::Error,
}

impl AppError {
    fn unauthorized(error: anyhow::Error) -> Self {
        Self {
            status: StatusCode::UNAUTHORIZED,
            error,
        }
    }

    fn forbidden(error: anyhow::Error) -> Self {
        Self {
            status: StatusCode::FORBIDDEN,
            error,
        }
    }

    fn conflict(error: anyhow::Error) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            error,
        }
    }

    fn not_found(error: anyhow::Error) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            error,
        }
    }
}

impl IntoResponse for AppError {
    fn into_response(self) -> axum::response::Response {
        (self.status, self.error.to_string()).into_response()
    }
}

impl From<anyhow::Error> for AppError {
    fn from(error: anyhow::Error) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            error,
        }
    }
}

fn best_first(replies: &[RecordReply<ConsensusValue>]) -> Option<Proposal<ConsensusValue>> {
    replies
        .iter()
        .filter_map(|reply| reply.first_current.clone())
        .max()
}

fn best_prior(replies: &[RecordReply<ConsensusValue>]) -> Option<Proposal<ConsensusValue>> {
    replies
        .iter()
        .filter_map(|reply| reply.aggregate_prior.clone())
        .max()
}

fn unanimous_first_with_priority(
    replies: &[RecordReply<ConsensusValue>],
    priority: Priority,
) -> Option<Proposal<ConsensusValue>> {
    let first = replies.first()?.first_current.as_ref()?;
    if first.priority != priority {
        return None;
    }
    if replies
        .iter()
        .all(|reply| reply.first_current.as_ref() == Some(first))
    {
        Some(first.clone())
    } else {
        None
    }
}

fn random_non_leader_priority() -> Priority {
    loop {
        let priority = OsRng.next_u64();
        if priority > 0 && priority < HIGHEST_PRIORITY {
            return priority;
        }
    }
}

fn scheduled_hedge_delay(base: Duration, index: usize) -> Duration {
    let multiplier = u32::try_from(index).unwrap_or(u32::MAX);
    base.saturating_mul(multiplier)
}

async fn sleep_before_hedge(delay: Duration, cancel_pending: &AtomicBool) -> Result<()> {
    if delay.is_zero() {
        return Ok(());
    }
    tokio::time::sleep(delay).await;
    if cancel_pending.load(Ordering::Acquire) {
        bail!("hedge activation cancelled");
    }
    Ok(())
}

fn hedged_peer_order(peers: &[Peer], leader: Option<NodeId>, local: NodeId) -> Vec<Peer> {
    let mut ordered = Vec::with_capacity(peers.len());
    let mut seen = HashSet::with_capacity(peers.len());

    if let Some(leader) = leader {
        push_peer_once(peers, leader, &mut seen, &mut ordered);
    }
    push_peer_once(peers, local, &mut seen, &mut ordered);

    for peer in peers {
        if seen.insert(peer.id) {
            ordered.push(peer.clone());
        }
    }

    ordered
}

fn push_peer_once(peers: &[Peer], id: NodeId, seen: &mut HashSet<NodeId>, ordered: &mut Vec<Peer>) {
    if let Some(peer) = peers.iter().find(|peer| peer.id == id) {
        if !seen.insert(id) {
            return;
        }
        ordered.push(peer.clone());
    }
}

fn ensure_cluster_token(state: &AppState, headers: &HeaderMap) -> Result<()> {
    let config = state.config();
    ensure_token(
        headers,
        "x-meerkat-cluster-token",
        config.cluster_token.as_str(),
    )
}

fn ensure_cluster_peer(config: &NodeConfig, headers: &HeaderMap) -> Result<NodeId> {
    ensure_token(
        headers,
        "x-meerkat-cluster-token",
        config.cluster_token.as_str(),
    )?;
    let raw = headers
        .get("x-meerkat-node-id")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| anyhow!("missing node identity"))?;
    let node_id = raw
        .parse::<NodeId>()
        .with_context(|| format!("parse node identity {raw}"))?;
    if node_id == config.id {
        bail!("peer RPC cannot claim this node's own id {}", config.id);
    }
    if !config.peers.iter().any(|peer| peer.id == node_id) {
        bail!("unknown peer node id {node_id}");
    }
    Ok(node_id)
}

fn ensure_signed_cluster_peer<T: Serialize>(
    config: &NodeConfig,
    headers: &HeaderMap,
    method: &str,
    path: &str,
    body: &T,
) -> Result<NodeId> {
    let body = serde_json::to_vec(body).context("encode peer request for signature check")?;
    ensure_signed_cluster_peer_bytes(config, headers, method, path, &body)
}

fn ensure_signed_cluster_peer_empty(
    config: &NodeConfig,
    headers: &HeaderMap,
    method: &str,
    path: &str,
) -> Result<NodeId> {
    ensure_signed_cluster_peer_bytes(config, headers, method, path, &[])
}

fn ensure_signed_cluster_peer_bytes(
    config: &NodeConfig,
    headers: &HeaderMap,
    method: &str,
    path: &str,
    body: &[u8],
) -> Result<NodeId> {
    let node_id = ensure_cluster_peer(config, headers)?;
    let keys = config
        .peer_signing_keys
        .get(&node_id)
        .ok_or_else(|| anyhow!("missing signing key for peer node id {node_id}"))?;
    let timestamp = headers
        .get("x-meerkat-timestamp-ms")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| anyhow!("missing peer request timestamp"))?
        .parse::<u128>()
        .context("parse peer request timestamp")?;
    let now = current_time_millis()?;
    if now.abs_diff(timestamp) > PEER_SIGNATURE_WINDOW.as_millis() {
        bail!("peer request timestamp outside replay window");
    }
    let signature = headers
        .get("x-meerkat-signature")
        .and_then(|value| value.to_str().ok())
        .ok_or_else(|| anyhow!("missing peer request signature"))?;
    let actual = decode_hex(signature)?;
    let mut matched = false;
    for key in keys {
        let expected = sign_peer_request(key, method, path, node_id, timestamp, body)?;
        matched |= constant_time_eq(&actual, &expected);
    }
    if !matched {
        bail!("invalid peer request signature");
    }
    Ok(node_id)
}

fn ensure_client_token(state: &AppState, headers: &HeaderMap) -> Result<()> {
    let config = state.config();
    ensure_token(
        headers,
        "x-meerkat-client-token",
        config.client_token.as_str(),
    )
}

fn ensure_token(headers: &HeaderMap, name: &'static str, expected: &str) -> Result<()> {
    let token = headers.get(name).and_then(|value| value.to_str().ok());

    if token.is_some_and(|token| constant_time_eq(token.as_bytes(), expected.as_bytes())) {
        Ok(())
    } else {
        bail!("missing or invalid token")
    }
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    let mut diff = left.len() ^ right.len();
    for index in 0..left.len().max(right.len()) {
        let left = left.get(index).copied().unwrap_or(0);
        let right = right.get(index).copied().unwrap_or(0);
        diff |= usize::from(left ^ right);
    }
    diff == 0
}

fn peer_signature_headers(
    key: &str,
    method: &str,
    path: &str,
    node_id: NodeId,
    body: &[u8],
) -> Result<(String, String)> {
    let timestamp = current_time_millis()?;
    let signature = sign_peer_request(key, method, path, node_id, timestamp, body)?;
    Ok((timestamp.to_string(), encode_hex(&signature)))
}

fn sign_peer_request(
    key: &str,
    method: &str,
    path: &str,
    node_id: NodeId,
    timestamp: u128,
    body: &[u8],
) -> Result<Vec<u8>> {
    let mut mac =
        HmacSha256::new_from_slice(key.as_bytes()).context("build peer request signer")?;
    mac.update(method.as_bytes());
    mac.update(b"\n");
    mac.update(path.as_bytes());
    mac.update(b"\n");
    mac.update(node_id.to_string().as_bytes());
    mac.update(b"\n");
    mac.update(timestamp.to_string().as_bytes());
    mac.update(b"\n");
    mac.update(body);
    Ok(mac.finalize().into_bytes().to_vec())
}

fn current_time_millis() -> Result<u128> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .context("system time before Unix epoch")?
        .as_millis())
}

fn unique_temp_path(path: &FsPath, suffix: &str) -> Result<PathBuf> {
    let file_name = path
        .file_name()
        .ok_or_else(|| anyhow!("path {} has no file name", path.display()))?
        .to_string_lossy();
    Ok(path.with_file_name(format!(".{file_name}.{}.{suffix}", unique_work_suffix()?)))
}

fn unique_work_suffix() -> Result<String> {
    let sequence = TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    Ok(format!(
        "{}.{}.{}",
        std::process::id(),
        current_time_millis()?,
        sequence
    ))
}

fn encode_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 0x0f) as usize] as char);
    }
    encoded
}

fn decode_hex(raw: &str) -> Result<Vec<u8>> {
    if !raw.len().is_multiple_of(2) {
        bail!("hex signature has odd length");
    }
    raw.as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            let high = decode_hex_nibble(pair[0])?;
            let low = decode_hex_nibble(pair[1])?;
            Ok((high << 4) | low)
        })
        .collect()
}

fn decode_hex_nibble(raw: u8) -> Result<u8> {
    match raw {
        b'0'..=b'9' => Ok(raw - b'0'),
        b'a'..=b'f' => Ok(raw - b'a' + 10),
        b'A'..=b'F' => Ok(raw - b'A' + 10),
        _ => bail!("invalid hex signature"),
    }
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn empty_node_state() -> NodeState {
        NodeState {
            recorder: Recorder::new(1),
            kv: KvState::default(),
            batch_contents: HashMap::new(),
            active_batch_ids: HashSet::new(),
            recorded_batch_ids: HashMap::new(),
            decided: BTreeMap::new(),
            applied_commands: BTreeMap::new(),
            applied_results: BTreeMap::new(),
            snapshot_path: None,
            command_log_path: None,
            record_log_path: None,
            persisted_slots: HashSet::new(),
            last_snapshot_next_apply: 0,
            next_apply: 0,
            next_propose: 0,
        }
    }

    fn command_proposal(
        priority: Priority,
        proposer: NodeId,
        command: Command,
    ) -> Proposal<ConsensusValue> {
        Proposal::new(priority, proposer, ConsensusValue::Command(command))
    }

    fn signing_keys(keys: &[(NodeId, &str)]) -> HashMap<NodeId, Vec<String>> {
        let mut parsed = HashMap::new();
        for (id, key) in keys {
            parsed
                .entry(*id)
                .or_insert_with(Vec::new)
                .push((*key).to_string());
        }
        parsed
    }

    fn single_peer_state() -> AppState {
        AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 0,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-1-key".into(),
            peer_signing_keys: HashMap::new(),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![Peer {
                id: 1,
                url: "http://127.0.0.1:1".into(),
            }],
        })
        .unwrap()
    }

    fn queued_client_command(command: Command) -> QueuedClientCommand {
        let (reply, _receiver) = oneshot::channel();
        QueuedClientCommand {
            command,
            priority_leader: false,
            reply,
        }
    }

    fn two_peer_state() -> AppState {
        AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 0,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-1-key".into(),
            peer_signing_keys: signing_keys(&[(2, "node-2-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![
                Peer {
                    id: 1,
                    url: "http://127.0.0.1:1".into(),
                },
                Peer {
                    id: 2,
                    url: "http://127.0.0.1:2".into(),
                },
            ],
        })
        .unwrap()
    }

    fn cluster_headers(node_id: Option<NodeId>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert("x-meerkat-cluster-token", "cluster".parse().unwrap());
        if let Some(node_id) = node_id {
            headers.insert("x-meerkat-node-id", node_id.to_string().parse().unwrap());
        }
        headers
    }

    fn signed_cluster_headers(
        node_id: NodeId,
        key: &str,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> HeaderMap {
        let mut headers = cluster_headers(Some(node_id));
        let timestamp = current_time_millis().unwrap();
        let signature = sign_peer_request(key, method, path, node_id, timestamp, body).unwrap();
        headers.insert(
            "x-meerkat-timestamp-ms",
            timestamp.to_string().parse().unwrap(),
        );
        headers.insert(
            "x-meerkat-signature",
            encode_hex(&signature).parse().unwrap(),
        );
        headers
    }

    #[test]
    fn rejects_duplicate_peer_ids() {
        let result = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 0,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "test".into(),
            client_token: "client".into(),
            node_signing_key: "node-1-key".into(),
            peer_signing_keys: signing_keys(&[(2, "node-2-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![
                Peer {
                    id: 1,
                    url: "http://127.0.0.1:1".into(),
                },
                Peer {
                    id: 1,
                    url: "http://127.0.0.1:2".into(),
                },
            ],
        });

        assert!(result.is_err());
    }

    #[test]
    fn cluster_peer_identity_accepts_configured_remote_peer() {
        let state = two_peer_state();
        let headers = cluster_headers(Some(2));

        assert_eq!(ensure_cluster_peer(&state.config(), &headers).unwrap(), 2);
    }

    #[test]
    fn cluster_peer_identity_rejects_missing_unknown_and_self_ids() {
        let state = two_peer_state();

        assert!(ensure_cluster_peer(&state.config(), &cluster_headers(None)).is_err());
        assert!(ensure_cluster_peer(&state.config(), &cluster_headers(Some(3))).is_err());
        assert!(ensure_cluster_peer(&state.config(), &cluster_headers(Some(1))).is_err());
    }

    #[test]
    fn signed_cluster_peer_accepts_valid_signature() {
        let state = two_peer_state();
        let request = ApplyRequest {
            slot: 7,
            command: Command::Get { key: "k".into() },
        };
        let body = serde_json::to_vec(&request).unwrap();
        let headers = signed_cluster_headers(2, "node-2-key", "POST", "/apply", &body);

        assert_eq!(
            ensure_signed_cluster_peer(&state.config(), &headers, "POST", "/apply", &request)
                .unwrap(),
            2
        );
    }

    #[test]
    fn signed_cluster_peer_accepts_rotated_verifier_keyring() {
        let state = two_peer_state();
        state
            .config
            .lock()
            .unwrap()
            .peer_signing_keys
            .insert(2, vec!["node-2-old-key".into(), "node-2-key".into()]);
        let request = ApplyRequest {
            slot: 7,
            command: Command::Get { key: "k".into() },
        };
        let body = serde_json::to_vec(&request).unwrap();
        let old_headers = signed_cluster_headers(2, "node-2-old-key", "POST", "/apply", &body);
        let current_headers = signed_cluster_headers(2, "node-2-key", "POST", "/apply", &body);

        assert_eq!(
            ensure_signed_cluster_peer(&state.config(), &old_headers, "POST", "/apply", &request)
                .unwrap(),
            2
        );
        assert_eq!(
            ensure_signed_cluster_peer(
                &state.config(),
                &current_headers,
                "POST",
                "/apply",
                &request
            )
            .unwrap(),
            2
        );
    }

    #[test]
    fn signed_cluster_peer_rejects_missing_bad_and_stale_signatures() {
        let state = two_peer_state();
        let request = ApplyRequest {
            slot: 7,
            command: Command::Get { key: "k".into() },
        };
        let body = serde_json::to_vec(&request).unwrap();

        let mut missing = cluster_headers(Some(2));
        missing.insert("x-meerkat-timestamp-ms", "1".parse().unwrap());
        assert!(
            ensure_signed_cluster_peer(&state.config(), &missing, "POST", "/apply", &request)
                .is_err()
        );

        let mut bad = signed_cluster_headers(2, "wrong-key", "POST", "/apply", &body);
        assert!(
            ensure_signed_cluster_peer(&state.config(), &bad, "POST", "/apply", &request).is_err()
        );

        let stale_timestamp = current_time_millis()
            .unwrap()
            .saturating_sub(PEER_SIGNATURE_WINDOW.as_millis() + 1);
        let stale_signature =
            sign_peer_request("node-2-key", "POST", "/apply", 2, stale_timestamp, &body).unwrap();
        bad.insert(
            "x-meerkat-timestamp-ms",
            stale_timestamp.to_string().parse().unwrap(),
        );
        bad.insert(
            "x-meerkat-signature",
            encode_hex(&stale_signature).parse().unwrap(),
        );
        assert!(
            ensure_signed_cluster_peer(&state.config(), &bad, "POST", "/apply", &request).is_err()
        );
    }

    #[tokio::test]
    async fn apply_endpoint_rejects_mismatched_peer_generation() {
        let state = two_peer_state();
        state.config.lock().unwrap().cluster_generation = 2;
        let request = PeerApplyRequest {
            cluster_generation: 1,
            request: ApplyRequest {
                slot: 0,
                command: Command::Put {
                    key: "stale-generation".into(),
                    value: "bad".into(),
                },
            },
        };
        let body = serde_json::to_vec(&request).unwrap();
        let headers = signed_cluster_headers(2, "node-2-key", "POST", "/apply", &body);

        let error = apply(State(state.clone()), headers, Json(request))
            .await
            .unwrap_err();
        assert_eq!(error.into_response().status(), StatusCode::CONFLICT);
        let inner = state.inner.lock().await;
        assert_eq!(inner.next_apply, 0);
        assert_eq!(inner.kv.stale_value("stale-generation"), None);
    }

    #[test]
    fn rejects_empty_tokens() {
        let result = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 0,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: " ".into(),
            client_token: "client".into(),
            node_signing_key: String::new(),
            peer_signing_keys: HashMap::new(),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![Peer {
                id: 1,
                url: "http://127.0.0.1:1".into(),
            }],
        });

        assert!(result.is_err());
    }

    #[test]
    fn rejects_zero_request_body_limit() {
        let result = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 0,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: String::new(),
            peer_signing_keys: HashMap::new(),
            max_client_request_bytes: 0,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![Peer {
                id: 1,
                url: "http://127.0.0.1:1".into(),
            }],
        });

        assert!(result.is_err());
    }

    #[test]
    fn rejects_peer_body_limit_without_envelope_headroom() {
        let result = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 0,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: String::new(),
            peer_signing_keys: HashMap::new(),
            max_client_request_bytes: 1024,
            max_peer_request_bytes: 1024 + PEER_REQUEST_HEADROOM_BYTES - 1,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![Peer {
                id: 1,
                url: "http://127.0.0.1:1".into(),
            }],
        });

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn oversized_client_request_is_rejected_before_apply() {
        let state = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 0,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: String::new(),
            peer_signing_keys: HashMap::new(),
            max_client_request_bytes: 64,
            max_peer_request_bytes: 64 + PEER_REQUEST_HEADROOM_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![Peer {
                id: 1,
                url: "http://127.0.0.1:1".into(),
            }],
        })
        .unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let node = format!("http://{}", listener.local_addr().unwrap());
        let server_state = state.clone();
        let server = tokio::spawn(async move {
            axum::serve(listener, server_state.router()).await.unwrap();
        });

        let response = Client::new()
            .post(format!("{node}/command"))
            .header("x-meerkat-client-token", "client")
            .header("content-type", "application/json")
            .body("x".repeat(1024))
            .send()
            .await
            .unwrap();

        assert_eq!(response.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(state.inner.lock().await.next_apply, 0);
        server.abort();
    }

    #[tokio::test]
    async fn readiness_reports_runtime_state() {
        let state = two_peer_state();

        let (status, Json(readiness)) = ready(State(state)).await;

        assert_eq!(status, StatusCode::OK);
        assert!(readiness.ready);
        assert_eq!(readiness.id, 1);
        assert_eq!(readiness.peer_count, 2);
        assert_eq!(readiness.quorum_size, 2);
        assert_eq!(readiness.leader, Some(1));
        assert!(readiness.leader_known);
        assert!(!readiness.durable);
        assert_eq!(readiness.next_apply, 0);
        assert_eq!(readiness.next_propose, 0);
    }

    #[tokio::test]
    async fn readiness_rejects_unknown_runtime_leader() {
        let state = two_peer_state();
        state.config.lock().unwrap().leader = Some(99);

        let (status, Json(readiness)) = ready(State(state)).await;

        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(!readiness.ready);
        assert!(!readiness.leader_known);
    }

    #[test]
    fn cluster_status_summary_reports_ready_quorum() {
        let report = summarize_cluster_status(
            4,
            vec![
                cluster_member_status(1, true, true, true),
                cluster_member_status(2, true, true, true),
                cluster_member_status(3, true, false, true),
            ],
        );

        assert_eq!(report.cluster_generation, 4);
        assert_eq!(report.expected_peer_count, 3);
        assert_eq!(report.quorum_size, 2);
        assert_eq!(report.reachable_count, 3);
        assert_eq!(report.ready_count, 2);
        assert_eq!(report.current_generation_count, 3);
        assert!(report.quorum_reachable);
        assert!(report.quorum_ready);
        assert!(report.all_current_generation);
        assert!(report.operational);
    }

    #[test]
    fn cluster_status_summary_requires_current_ready_quorum() {
        let report = summarize_cluster_status(
            7,
            vec![
                cluster_member_status(1, true, true, true),
                cluster_member_status(2, true, true, false),
                cluster_member_status(3, false, false, false),
            ],
        );

        assert_eq!(report.quorum_size, 2);
        assert_eq!(report.reachable_count, 2);
        assert_eq!(report.ready_count, 1);
        assert_eq!(report.current_generation_count, 1);
        assert!(report.quorum_reachable);
        assert!(!report.quorum_ready);
        assert!(!report.all_current_generation);
        assert!(!report.operational);
    }

    fn cluster_member_status(
        id: NodeId,
        reachable: bool,
        ready: bool,
        current_generation: bool,
    ) -> ClusterMemberStatus {
        ClusterMemberStatus {
            id,
            url: format!("http://127.0.0.1:720{id}"),
            reachable,
            ready,
            current_generation,
            health: None,
            readiness: None,
            error: if reachable {
                None
            } else {
                Some("fetch health".into())
            },
        }
    }

    #[tokio::test]
    async fn metrics_exports_cluster_log_and_hedge_gauges() {
        let state = two_peer_state();
        {
            let mut inner = state.inner.lock().await;
            inner
                .apply_decision(
                    0,
                    Command::Put {
                        key: "observed".into(),
                        value: "yes".into(),
                    },
                )
                .unwrap();
        }
        state.record_hedge_success(2, Duration::from_millis(5));
        state.record_hedge_failure(2);

        let (_, body) = metrics(State(state)).await;

        assert!(body.contains("meerkat_node_info{node_id=\"1\",cluster_generation=\"0\"} 1"));
        assert!(body.contains("meerkat_peer_count 2"));
        assert!(body.contains("meerkat_quorum_size 2"));
        assert!(body.contains("meerkat_log_next_apply 1"));
        assert!(body.contains("meerkat_log_next_propose 1"));
        assert!(body.contains("meerkat_applied_command_slots 1"));
        assert!(body.contains("meerkat_durable_enabled 0"));
        assert!(body.contains("meerkat_hedge_peer_successes_total{peer_id=\"2\"} 1"));
        assert!(body.contains("meerkat_hedge_peer_failures_total{peer_id=\"2\"} 1"));
    }

    #[tokio::test]
    async fn force_snapshot_writes_durable_snapshot_and_compacts_log() {
        let tempdir = tempfile::tempdir().unwrap();
        let state = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 0,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: String::new(),
            peer_signing_keys: HashMap::new(),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: Some(tempdir.path().to_path_buf()),
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![Peer {
                id: 1,
                url: "http://127.0.0.1:1".into(),
            }],
        })
        .unwrap();
        {
            let mut inner = state.inner.lock().await;
            inner
                .apply_decision(
                    0,
                    Command::Put {
                        key: "snapshot".into(),
                        value: "forced".into(),
                    },
                )
                .unwrap();
        }

        let response = state.force_snapshot().await.unwrap();
        let snapshot_path = tempdir.path().join("node-1-snapshot.json");
        let command_log_path = tempdir.path().join("node-1-commands.jsonl");

        assert_eq!(
            response,
            SnapshotResponse {
                node_id: 1,
                durable: true,
                snapshot_written: true,
                next_apply: 1,
                next_propose: 1,
                last_snapshot_next_apply: 1,
            }
        );
        assert!(snapshot_path.exists());
        assert_eq!(fs::read_to_string(command_log_path).unwrap(), "");
        assert_eq!(
            load_node_state(1, Some(tempdir.path()))
                .unwrap()
                .kv
                .stale_value("snapshot"),
            Some("forced")
        );
    }

    #[tokio::test]
    async fn snapshot_admin_endpoint_requires_cluster_token() {
        let state = two_peer_state();
        let headers = HeaderMap::new();

        assert!(snapshot_handler(State(state), headers).await.is_err());
    }

    #[test]
    fn cluster_manifest_loads_members_and_leader() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cluster.json");
        fs::write(
            &path,
            r#"{
  "leader": 1,
  "members": [
    {
      "id": 1,
      "url": "http://127.0.0.1:7201/",
      "placement": { "region": "local", "zone": "a" }
    },
    {
      "id": 2,
      "url": "http://127.0.0.1:7202",
      "placement": { "region": "local", "zone": "b" }
    }
  ]
}"#,
        )
        .unwrap();

        let (generation, leader, peers) = load_cluster_manifest(&path, 2).unwrap();

        assert_eq!(generation, 0);
        assert_eq!(leader, Some(1));
        assert_eq!(
            peers,
            vec![
                Peer {
                    id: 1,
                    url: "http://127.0.0.1:7201".into(),
                },
                Peer {
                    id: 2,
                    url: "http://127.0.0.1:7202".into(),
                },
            ]
        );
    }

    #[test]
    fn cluster_manifest_rejects_unknown_leader() {
        let manifest = ClusterManifest {
            generation: 0,
            leader: Some(2),
            members: vec![ClusterMember {
                id: 1,
                url: "http://127.0.0.1:7201".into(),
                placement: None,
            }],
        };

        assert!(manifest.peers_for_node(1).is_err());
    }

    #[test]
    fn cluster_manifest_rejects_empty_placement_labels() {
        let manifest = ClusterManifest {
            generation: 0,
            leader: Some(1),
            members: vec![ClusterMember {
                id: 1,
                url: "http://127.0.0.1:7201".into(),
                placement: Some(Placement {
                    region: Some(" ".into()),
                    zone: Some("a".into()),
                }),
            }],
        };

        assert!(manifest.peers_for_node(1).is_err());
    }

    #[test]
    fn placement_planner_spreads_replicas_across_allowed_fault_domains() {
        let locations = [
            (1, "eu", "a"),
            (2, "eu", "b"),
            (3, "us", "a"),
            (4, "us", "b"),
            (5, "ap", "a"),
        ];
        let manifest = ClusterManifest {
            generation: 9,
            leader: Some(3),
            members: locations
                .into_iter()
                .map(|(id, region, zone)| ClusterMember {
                    id,
                    url: format!("https://node-{id}.example"),
                    placement: Some(Placement {
                        region: Some(region.into()),
                        zone: Some(zone.into()),
                    }),
                })
                .collect(),
        };

        let plan = manifest.plan_placement(3).unwrap();

        assert_eq!(
            plan.manifest
                .members
                .iter()
                .map(|member| member.id)
                .collect::<Vec<_>>(),
            vec![1, 3, 5]
        );
        assert_eq!(plan.manifest.generation, 0);
        assert_eq!(plan.manifest.leader, Some(3));
        assert_eq!(plan.tolerated_replica_faults, 1);
        assert_eq!(plan.quorum_size, 2);
        assert_eq!(plan.distinct_regions, 3);
        assert_eq!(plan.distinct_zones, 3);
        assert!(plan.survives_any_single_region_loss);
        assert!(plan.survives_any_single_zone_loss);
    }

    #[test]
    fn placement_planner_rejects_even_counts_and_single_zone_quorum_loss() {
        let manifest = ClusterManifest {
            generation: 0,
            leader: None,
            members: (1..=3)
                .map(|id| ClusterMember {
                    id,
                    url: format!("https://node-{id}.example"),
                    placement: Some(Placement {
                        region: Some("eu".into()),
                        zone: Some("shared".into()),
                    }),
                })
                .collect(),
        };

        assert!(manifest
            .plan_placement(2)
            .unwrap_err()
            .to_string()
            .contains("odd"));
        assert!(manifest
            .plan_placement(3)
            .unwrap_err()
            .to_string()
            .contains("single-zone loss"));
    }

    #[test]
    fn cluster_manifest_add_remove_round_trip_uses_valid_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cluster.json");
        let mut manifest = ClusterManifest {
            generation: 0,
            leader: Some(1),
            members: vec![ClusterMember {
                id: 1,
                url: "http://127.0.0.1:7201/".into(),
                placement: None,
            }],
        };

        manifest
            .add_member(ClusterMember {
                id: 2,
                url: "http://127.0.0.1:7202/".into(),
                placement: Some(Placement {
                    region: Some("local".into()),
                    zone: Some("b".into()),
                }),
            })
            .unwrap();
        assert_eq!(manifest.generation, 1);
        write_cluster_manifest(&path, &manifest).unwrap();

        let mut restored = read_cluster_manifest(&path).unwrap();
        assert_eq!(
            restored.peers_for_node(2).unwrap(),
            vec![
                Peer {
                    id: 1,
                    url: "http://127.0.0.1:7201".into(),
                },
                Peer {
                    id: 2,
                    url: "http://127.0.0.1:7202".into(),
                },
            ]
        );

        restored.remove_member(2, None).unwrap();
        assert_eq!(restored.generation, 2);
        assert_eq!(restored.members.len(), 1);
        assert_eq!(restored.leader, Some(1));
    }

    #[test]
    fn cluster_manifest_remove_current_leader_requires_replacement() {
        let mut manifest = ClusterManifest {
            generation: 0,
            leader: Some(1),
            members: vec![
                ClusterMember {
                    id: 1,
                    url: "http://127.0.0.1:7201".into(),
                    placement: None,
                },
                ClusterMember {
                    id: 2,
                    url: "http://127.0.0.1:7202".into(),
                    placement: None,
                },
            ],
        };

        assert!(manifest.remove_member(1, None).is_err());
        assert_eq!(manifest.generation, 0);
        assert_eq!(manifest.members.len(), 2);
        manifest.remove_member(1, Some(2)).unwrap();
        assert_eq!(manifest.generation, 1);
        assert_eq!(manifest.leader, Some(2));
        assert_eq!(
            manifest
                .members
                .iter()
                .map(|member| member.id)
                .collect::<Vec<_>>(),
            vec![2]
        );
    }

    #[test]
    fn cluster_manifest_failed_join_does_not_mutate_generation_or_members() {
        let mut manifest = ClusterManifest {
            generation: 7,
            leader: Some(1),
            members: vec![ClusterMember {
                id: 1,
                url: "http://127.0.0.1:7201".into(),
                placement: None,
            }],
        };

        assert!(manifest
            .add_member(ClusterMember {
                id: 2,
                url: "http://not-loopback.invalid:7202".into(),
                placement: None,
            })
            .is_err());
        assert_eq!(manifest.generation, 7);
        assert_eq!(
            manifest
                .members
                .iter()
                .map(|member| member.id)
                .collect::<Vec<_>>(),
            vec![1]
        );
    }

    #[test]
    fn sync_parent_dir_accepts_filename_only_paths() {
        sync_parent_dir(FsPath::new("cluster.json")).unwrap();
    }

    #[test]
    fn reload_cluster_manifest_updates_runtime_config_to_newer_generation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cluster.json");
        write_cluster_manifest(
            &path,
            &ClusterManifest {
                generation: 1,
                leader: Some(1),
                members: vec![
                    ClusterMember {
                        id: 1,
                        url: "http://127.0.0.1:7201".into(),
                        placement: None,
                    },
                    ClusterMember {
                        id: 2,
                        url: "http://127.0.0.1:7202".into(),
                        placement: None,
                    },
                ],
            },
        )
        .unwrap();
        let state = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 1,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-1-key".into(),
            peer_signing_keys: signing_keys(&[(2, "node-2-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: Some(path.clone()),
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![
                Peer {
                    id: 1,
                    url: "http://127.0.0.1:7201".into(),
                },
                Peer {
                    id: 2,
                    url: "http://127.0.0.1:7202".into(),
                },
            ],
        })
        .unwrap();
        write_cluster_manifest(
            &path,
            &ClusterManifest {
                generation: 2,
                leader: Some(2),
                members: vec![
                    ClusterMember {
                        id: 1,
                        url: "http://127.0.0.1:7201".into(),
                        placement: None,
                    },
                    ClusterMember {
                        id: 2,
                        url: "http://127.0.0.1:7204".into(),
                        placement: None,
                    },
                ],
            },
        )
        .unwrap();

        let response = state.reload_cluster_manifest().unwrap();
        let config = state.config();

        assert_eq!(
            response,
            ReloadClusterResponse {
                previous_generation: 1,
                current_generation: 2,
                reloaded: true,
                peer_count: 2,
                leader: Some(2),
            }
        );
        assert_eq!(config.cluster_generation, 2);
        assert_eq!(config.leader, Some(2));
        assert_eq!(
            config.peers.iter().map(|peer| peer.id).collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert_eq!(config.peers[1].url, "http://127.0.0.1:7204");
    }

    #[test]
    fn reload_cluster_manifest_rejects_older_generation_without_mutating_config() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cluster.json");
        write_cluster_manifest(
            &path,
            &ClusterManifest {
                generation: 1,
                leader: Some(1),
                members: vec![ClusterMember {
                    id: 1,
                    url: "http://127.0.0.1:7201".into(),
                    placement: None,
                }],
            },
        )
        .unwrap();
        let state = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 2,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: String::new(),
            peer_signing_keys: HashMap::new(),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: Some(path),
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![Peer {
                id: 1,
                url: "http://127.0.0.1:7201".into(),
            }],
        })
        .unwrap();

        assert!(state.reload_cluster_manifest().is_err());
        let config = state.config();
        assert_eq!(config.cluster_generation, 2);
        assert_eq!(config.peers.len(), 1);
    }

    #[test]
    fn reload_cluster_manifest_adopts_member_set_changes_with_preprovisioned_keys() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cluster.json");
        write_cluster_manifest(
            &path,
            &ClusterManifest {
                generation: 2,
                leader: Some(1),
                members: vec![
                    ClusterMember {
                        id: 1,
                        url: "http://127.0.0.1:7201".into(),
                        placement: None,
                    },
                    ClusterMember {
                        id: 2,
                        url: "http://127.0.0.1:7202".into(),
                        placement: None,
                    },
                    ClusterMember {
                        id: 3,
                        url: "http://127.0.0.1:7203".into(),
                        placement: None,
                    },
                ],
            },
        )
        .unwrap();
        let state = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 1,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-1-key".into(),
            peer_signing_keys: signing_keys(&[(2, "node-2-key"), (3, "node-3-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: Some(path),
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![
                Peer {
                    id: 1,
                    url: "http://127.0.0.1:7201".into(),
                },
                Peer {
                    id: 2,
                    url: "http://127.0.0.1:7202".into(),
                },
            ],
        })
        .unwrap();

        let response = state.reload_cluster_manifest().unwrap();
        let config = state.config();
        assert_eq!(
            response,
            ReloadClusterResponse {
                previous_generation: 1,
                current_generation: 2,
                reloaded: true,
                peer_count: 3,
                leader: Some(1),
            }
        );
        assert_eq!(config.cluster_generation, 2);
        assert_eq!(
            config.peers.iter().map(|peer| peer.id).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }

    #[test]
    fn reload_cluster_manifest_rejects_new_member_without_preprovisioned_key() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cluster.json");
        write_cluster_manifest(
            &path,
            &ClusterManifest {
                generation: 2,
                leader: Some(1),
                members: vec![
                    ClusterMember {
                        id: 1,
                        url: "http://127.0.0.1:7201".into(),
                        placement: None,
                    },
                    ClusterMember {
                        id: 2,
                        url: "http://127.0.0.1:7202".into(),
                        placement: None,
                    },
                    ClusterMember {
                        id: 3,
                        url: "http://127.0.0.1:7203".into(),
                        placement: None,
                    },
                ],
            },
        )
        .unwrap();
        let state = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 1,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-1-key".into(),
            peer_signing_keys: signing_keys(&[(2, "node-2-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: Some(path),
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![
                Peer {
                    id: 1,
                    url: "http://127.0.0.1:7201".into(),
                },
                Peer {
                    id: 2,
                    url: "http://127.0.0.1:7202".into(),
                },
            ],
        })
        .unwrap();

        let error = state.reload_cluster_manifest().unwrap_err();
        assert!(error
            .to_string()
            .contains("missing signing key for peer node id 3"));
        let config = state.config();
        assert_eq!(config.cluster_generation, 1);
        assert_eq!(
            config.peers.iter().map(|peer| peer.id).collect::<Vec<_>>(),
            vec![1, 2]
        );
    }

    #[test]
    fn reload_cluster_manifest_rejects_member_set_without_quorum_intersection() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cluster.json");
        write_cluster_manifest(
            &path,
            &ClusterManifest {
                generation: 2,
                leader: Some(1),
                members: vec![
                    ClusterMember {
                        id: 1,
                        url: "http://127.0.0.1:7201".into(),
                        placement: None,
                    },
                    ClusterMember {
                        id: 4,
                        url: "http://127.0.0.1:7204".into(),
                        placement: None,
                    },
                    ClusterMember {
                        id: 5,
                        url: "http://127.0.0.1:7205".into(),
                        placement: None,
                    },
                ],
            },
        )
        .unwrap();
        let state = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 1,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-1-key".into(),
            peer_signing_keys: signing_keys(&[
                (2, "node-2-key"),
                (3, "node-3-key"),
                (4, "node-4-key"),
                (5, "node-5-key"),
            ]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: Some(path),
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![
                Peer {
                    id: 1,
                    url: "http://127.0.0.1:7201".into(),
                },
                Peer {
                    id: 2,
                    url: "http://127.0.0.1:7202".into(),
                },
                Peer {
                    id: 3,
                    url: "http://127.0.0.1:7203".into(),
                },
            ],
        })
        .unwrap();

        let error = state.reload_cluster_manifest().unwrap_err();
        assert!(error.to_string().contains("quorum intersection"));
        let config = state.config();
        assert_eq!(config.cluster_generation, 1);
        assert_eq!(
            config.peers.iter().map(|peer| peer.id).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
    }

    #[test]
    fn reload_quorum_intersection_check_matches_exhaustive_quorum_pairs() {
        fn peers(mask: u8) -> Vec<Peer> {
            (0..5)
                .filter(|bit| mask & (1 << bit) != 0)
                .map(|bit| Peer {
                    id: bit + 1,
                    url: format!("http://127.0.0.1:72{bit:02}"),
                })
                .collect()
        }

        fn quorums(member_mask: u8) -> Vec<u8> {
            let quorum = quorum_size(member_mask.count_ones() as usize) as u32;
            (1u8..32)
                .filter(|candidate| {
                    candidate & !member_mask == 0 && candidate.count_ones() >= quorum
                })
                .collect()
        }

        for current_mask in 1u8..32 {
            for next_mask in 1u8..32 {
                let every_pair_intersects = quorums(current_mask)
                    .iter()
                    .all(|current| quorums(next_mask).iter().all(|next| current & next != 0));
                assert_eq!(
                    ensure_reload_quorum_intersection(&peers(current_mask), &peers(next_mask))
                        .is_ok(),
                    every_pair_intersects,
                    "current={current_mask:05b} next={next_mask:05b}"
                );
            }
        }
    }

    #[test]
    fn hedge_schedule_staggers_nodes_by_index() {
        let base = Duration::from_millis(25);

        assert_eq!(scheduled_hedge_delay(base, 0), Duration::ZERO);
        assert_eq!(scheduled_hedge_delay(base, 1), base);
        assert_eq!(scheduled_hedge_delay(base, 3), Duration::from_millis(75));
    }

    #[test]
    fn hedged_peer_order_prefers_leader_then_local_then_configured_order() {
        let peers = vec![
            Peer {
                id: 2,
                url: "http://127.0.0.1:2".into(),
            },
            Peer {
                id: 1,
                url: "http://127.0.0.1:1".into(),
            },
            Peer {
                id: 3,
                url: "http://127.0.0.1:3".into(),
            },
        ];

        let ordered = hedged_peer_order(&peers, Some(1), 2)
            .into_iter()
            .map(|peer| peer.id)
            .collect::<Vec<_>>();

        assert_eq!(ordered, vec![1, 2, 3]);
    }

    #[test]
    fn hedge_observations_keep_static_order_before_successes() {
        let peers = vec![
            Peer {
                id: 2,
                url: "http://127.0.0.1:2".into(),
            },
            Peer {
                id: 1,
                url: "http://127.0.0.1:1".into(),
            },
            Peer {
                id: 3,
                url: "http://127.0.0.1:3".into(),
            },
        ];

        let ordered = HedgeObservations::default()
            .order_peers(&peers, Some(1), 2)
            .into_iter()
            .map(|peer| peer.id)
            .collect::<Vec<_>>();

        assert_eq!(ordered, vec![1, 2, 3]);
    }

    #[test]
    fn hedge_observations_promote_successful_low_latency_peer() {
        let peers = vec![
            Peer {
                id: 1,
                url: "http://127.0.0.1:1".into(),
            },
            Peer {
                id: 2,
                url: "http://127.0.0.1:2".into(),
            },
            Peer {
                id: 3,
                url: "http://127.0.0.1:3".into(),
            },
        ];
        let mut observations = HedgeObservations::default();

        observations.record_success(1, Duration::from_millis(40));
        observations.record_success(2, Duration::from_millis(4));

        let ordered = observations
            .order_peers(&peers, Some(1), 3)
            .into_iter()
            .map(|peer| peer.id)
            .collect::<Vec<_>>();

        assert_eq!(ordered, vec![2, 1, 3]);
    }

    #[test]
    fn hedge_observations_demote_failed_peer_without_successes() {
        let peers = vec![
            Peer {
                id: 1,
                url: "http://127.0.0.1:1".into(),
            },
            Peer {
                id: 2,
                url: "http://127.0.0.1:2".into(),
            },
            Peer {
                id: 3,
                url: "http://127.0.0.1:3".into(),
            },
        ];
        let mut observations = HedgeObservations::default();

        observations.record_failure(1);

        let ordered = observations
            .order_peers(&peers, Some(1), 2)
            .into_iter()
            .map(|peer| peer.id)
            .collect::<Vec<_>>();

        assert_eq!(ordered, vec![2, 3, 1]);
    }

    #[test]
    fn hedge_observations_penalize_failures_after_successes() {
        let peers = vec![
            Peer {
                id: 1,
                url: "http://127.0.0.1:1".into(),
            },
            Peer {
                id: 2,
                url: "http://127.0.0.1:2".into(),
            },
        ];
        let mut observations = HedgeObservations::default();

        observations.record_success(1, Duration::from_millis(4));
        observations.record_success(2, Duration::from_millis(20));
        for _ in 0..5 {
            observations.record_failure(1);
        }

        let ordered = observations
            .order_peers(&peers, Some(1), 2)
            .into_iter()
            .map(|peer| peer.id)
            .collect::<Vec<_>>();

        assert_eq!(ordered, vec![2, 1]);
    }

    #[test]
    fn hedge_epochs_explore_every_leader_twice_before_exploiting() {
        let peers = vec![
            Peer {
                id: 1,
                url: "http://127.0.0.1:1".into(),
            },
            Peer {
                id: 2,
                url: "http://127.0.0.1:2".into(),
            },
            Peer {
                id: 3,
                url: "http://127.0.0.1:3".into(),
            },
        ];
        let mut observations = HedgeObservations::default();
        let mut epoch_leaders = Vec::new();

        for epoch in 0..(peers.len() * 2) {
            for command in 0..HEDGE_EPOCH_COMMANDS {
                let order = observations.next_order(&peers, Some(1), 2);
                assert_eq!(order[0].id, (epoch % peers.len()) as u64 + 1);
                if command == 0 {
                    epoch_leaders.push(order[0].id);
                }
            }
        }

        assert_eq!(epoch_leaders, vec![1, 2, 3, 1, 2, 3]);
    }

    #[test]
    fn hedge_epochs_exploit_the_best_observed_leader_after_exploration() {
        let peers = vec![
            Peer {
                id: 1,
                url: "http://127.0.0.1:1".into(),
            },
            Peer {
                id: 2,
                url: "http://127.0.0.1:2".into(),
            },
            Peer {
                id: 3,
                url: "http://127.0.0.1:3".into(),
            },
        ];
        let mut observations = HedgeObservations::default();
        observations.record_success(1, Duration::from_millis(40));
        observations.record_success(2, Duration::from_millis(4));
        observations.record_success(3, Duration::from_millis(20));
        for _ in 0..(peers.len() as u64 * 2 * HEDGE_EPOCH_COMMANDS) {
            observations.next_order(&peers, Some(1), 2);
        }

        let exploited = observations.next_order(&peers, Some(1), 2);

        assert_eq!(exploited[0].id, 2);
    }

    #[tokio::test]
    async fn nominated_epoch_leader_controls_fast_path_priority() {
        let state = single_peer_state();
        let non_leader = state
            .propose_slot(
                0,
                Command::Get {
                    key: "non-leader".into(),
                },
                false,
            )
            .await
            .unwrap();
        let leader = state
            .propose_slot(
                1,
                Command::Get {
                    key: "leader".into(),
                },
                true,
            )
            .await
            .unwrap();

        assert!(!non_leader.fast_path);
        assert!(leader.fast_path);
    }

    #[test]
    fn apply_decision_returns_requested_slot_result_when_draining_buffered_slots() {
        let mut state = empty_node_state();

        let future = state
            .apply_decision(
                1,
                Command::Put {
                    key: "a".into(),
                    value: "future".into(),
                },
            )
            .unwrap();
        assert_eq!(future, CommandResult::Pending { slot: 1 });

        let requested = state
            .apply_decision(0, Command::Get { key: "a".into() })
            .unwrap();

        assert_eq!(requested, CommandResult::Value(None));
        assert_eq!(state.kv.stale_value("a"), Some("future"));
    }

    #[test]
    fn every_small_delivery_permutation_applies_in_slot_order() {
        const ORDERS: [[usize; 3]; 6] = [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];
        let decisions = [
            (
                0,
                Command::Put {
                    key: "ordered".into(),
                    value: "first".into(),
                },
            ),
            (
                1,
                Command::Put {
                    key: "ordered".into(),
                    value: "second".into(),
                },
            ),
            (
                2,
                Command::Get {
                    key: "ordered".into(),
                },
            ),
        ];

        for order in ORDERS {
            let mut state = empty_node_state();
            for index in order {
                let (slot, command) = &decisions[index];
                state.apply_decision(*slot, command.clone()).unwrap();
            }

            assert_eq!(state.next_apply, 3, "delivery order {order:?}");
            assert!(state.decided.is_empty(), "delivery order {order:?}");
            assert_eq!(
                state.applied_results.get(&2),
                Some(&CommandResult::Value(Some("second".into()))),
                "delivery order {order:?}"
            );
        }
    }

    #[test]
    fn repeated_request_id_across_slots_does_not_repeat_a_write() {
        let mut state = empty_node_state();
        let request = Command::Request {
            id: RequestId("retry".into()),
            command: Box::new(Command::CompareAndSwap {
                key: "idempotent".into(),
                expected: None,
                value: "once".into(),
            }),
        };

        let first = state.apply_decision(0, request.clone()).unwrap();
        state
            .apply_decision(
                1,
                Command::Put {
                    key: "idempotent".into(),
                    value: "later".into(),
                },
            )
            .unwrap();
        let retried = state.apply_decision(2, request).unwrap();

        assert_eq!(retried, first);
        assert_eq!(state.kv.stale_value("idempotent"), Some("later"));
    }

    #[tokio::test]
    async fn linearizable_read_waits_for_a_prior_gap_before_returning() {
        let state = single_peer_state();
        assert_eq!(
            state
                .apply_local(ApplyRequest {
                    slot: 1,
                    command: Command::Get {
                        key: "linearizable".into(),
                    },
                })
                .await
                .unwrap(),
            CommandResult::Pending { slot: 1 }
        );

        let waiter = {
            let state = state.clone();
            tokio::spawn(async move { state.wait_for_applied_result(1).await })
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiter.is_finished(), "read returned before the gap closed");

        state
            .apply_local(ApplyRequest {
                slot: 0,
                command: Command::Put {
                    key: "linearizable".into(),
                    value: "visible".into(),
                },
            })
            .await
            .unwrap();

        assert_eq!(
            waiter.await.unwrap().unwrap(),
            CommandResult::Value(Some("visible".into()))
        );
    }

    #[tokio::test]
    async fn client_get_is_a_replicated_read_after_prior_write() {
        let state = single_peer_state();
        let written = state
            .propose_client_command_with_role(
                RequestId("write".into()),
                Command::Put {
                    key: "linearizable".into(),
                    value: "visible".into(),
                },
                true,
            )
            .await
            .unwrap();
        let read = state
            .propose_client_command_with_role(
                RequestId("read".into()),
                Command::Get {
                    key: "linearizable".into(),
                },
                true,
            )
            .await
            .unwrap();

        assert!(read.slot > written.slot);
        assert_eq!(read.result, CommandResult::Value(Some("visible".into())));
    }

    #[tokio::test]
    async fn proposer_continues_beyond_the_legacy_round_limit() {
        const LEGACY_STEP_LIMIT: Step = 4 * 256;
        let state = single_peer_state();
        state
            .record_local(RecordRequest {
                slot: 0,
                step: LEGACY_STEP_LIMIT + 4,
                proposal: command_proposal(
                    HIGHEST_PRIORITY,
                    2,
                    Command::Put {
                        key: "ahead".into(),
                        value: "value".into(),
                    },
                ),
            })
            .await
            .unwrap();

        let decision = tokio::time::timeout(
            Duration::from_secs(1),
            state.propose_slot(
                0,
                Command::Put {
                    key: "local".into(),
                    value: "value".into(),
                },
                true,
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert!(decision.step > LEGACY_STEP_LIMIT);
    }

    #[tokio::test]
    async fn client_command_retries_past_the_legacy_slot_attempt_limit() {
        const LEGACY_SLOT_ATTEMPTS: Slot = 64;
        let state = single_peer_state();
        for slot in 0..=LEGACY_SLOT_ATTEMPTS {
            state
                .record_local(RecordRequest {
                    slot,
                    step: FIRST_ROUND_STEP,
                    proposal: command_proposal(
                        HIGHEST_PRIORITY,
                        2,
                        Command::Get {
                            key: format!("occupied-{slot}"),
                        },
                    ),
                })
                .await
                .unwrap();
        }

        let response = tokio::time::timeout(
            Duration::from_secs(2),
            state.propose_client_command_with_role(
                RequestId("after-contention".into()),
                Command::Put {
                    key: "eventual".into(),
                    value: "success".into(),
                },
                true,
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(response.slot, LEGACY_SLOT_ATTEMPTS + 1);
        assert_eq!(response.result, CommandResult::Written);
    }

    #[test]
    fn decisions_since_exports_applied_and_pending_decisions() {
        let mut state = empty_node_state();
        let applied = Command::Put {
            key: "applied".into(),
            value: "yes".into(),
        };
        let pending = Command::Put {
            key: "pending".into(),
            value: "yes".into(),
        };

        state.apply_decision(0, applied.clone()).unwrap();
        state.apply_decision(2, pending.clone()).unwrap();

        let batch = state.decisions_since(0, 10, 42);

        assert_eq!(batch.cluster_generation, 42);
        assert_eq!(batch.from, 0);
        assert_eq!(batch.next_apply, 1);
        assert_eq!(
            batch.decisions,
            vec![
                ApplyRequest {
                    slot: 0,
                    command: applied
                },
                ApplyRequest {
                    slot: 2,
                    command: pending
                },
            ]
        );
    }

    #[tokio::test]
    async fn concurrent_client_commands_are_batched_into_one_slot() {
        let state = single_peer_state();
        let barrier = Arc::new(tokio::sync::Barrier::new(3));

        let submit = |request_id: &str, key: &str, value: &str| {
            let state = state.clone();
            let barrier = Arc::clone(&barrier);
            let request_id = RequestId(request_id.to_string());
            let key = key.to_string();
            let value = value.to_string();
            tokio::spawn(async move {
                barrier.wait().await;
                state
                    .propose_client_command_with_role(request_id, Command::Put { key, value }, true)
                    .await
                    .unwrap()
            })
        };

        let first = submit("batch-a", "batch/a", "one");
        let second = submit("batch-b", "batch/b", "two");
        barrier.wait().await;

        let first = first.await.unwrap();
        let second = second.await.unwrap();

        assert_eq!(first.slot, second.slot);
        assert_eq!(first.result, CommandResult::Written);
        assert_eq!(second.result, CommandResult::Written);
        assert!(first.fast_path);
        assert!(second.fast_path);

        let inner = state.inner.lock().await;
        assert_eq!(inner.next_apply, 1);
        let applied = inner.applied_commands.get(&0).unwrap();
        match applied {
            Command::Batch { commands } => {
                assert_eq!(commands.len(), 2);
                assert!(commands.contains(&first.decided));
                assert!(commands.contains(&second.decided));
            }
            other => panic!("expected batched command, got {other:?}"),
        }
        assert_eq!(inner.kv.stale_value("batch/a"), Some("one"));
        assert_eq!(inner.kv.stale_value("batch/b"), Some("two"));
    }

    #[tokio::test]
    async fn batcher_drains_later_batches_while_earlier_slots_are_in_flight() {
        let state = single_peer_state();
        let held_permits = state
            .proposal_pipeline
            .clone()
            .acquire_many_owned(CLIENT_PIPELINE_LIMIT as u32)
            .await
            .unwrap();
        let barrier = Arc::new(tokio::sync::Barrier::new(CLIENT_BATCH_LIMIT + 2));
        let mut submissions = Vec::new();
        for index in 0..=CLIENT_BATCH_LIMIT {
            let state = state.clone();
            let barrier = Arc::clone(&barrier);
            submissions.push(tokio::spawn(async move {
                barrier.wait().await;
                state
                    .propose_client_command_with_role(
                        RequestId(format!("pipeline-{index}")),
                        Command::Put {
                            key: format!("pipeline/{index}"),
                            value: index.to_string(),
                        },
                        true,
                    )
                    .await
                    .unwrap()
            }));
        }
        barrier.wait().await;

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let batcher = state.client_batcher.lock().await;
                if batcher.draining {
                    break;
                }
                drop(batcher);
                tokio::task::yield_now().await;
            }
            loop {
                let batcher = state.client_batcher.lock().await;
                if batcher.queue.is_empty() {
                    break;
                }
                drop(batcher);
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("later batch remained queued behind an in-flight slot");
        drop(held_permits);

        let mut slots = HashSet::new();
        for submission in submissions {
            let response = tokio::time::timeout(Duration::from_secs(2), submission)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(response.result, CommandResult::Written);
            slots.insert(response.slot);
        }
        assert_eq!(
            slots.len(),
            2,
            "17 commands should form two pipelined slots"
        );
    }

    #[test]
    fn batch_consensus_messages_contain_only_the_hash_identifier() {
        let marker = "large-batch-payload".repeat(256);
        let command = Command::Batch {
            commands: vec![Command::Put {
                key: "batch/key".into(),
                value: marker.clone(),
            }],
        };
        let value = consensus_value_for_command(&command).unwrap();
        let request = RecordRequest {
            slot: 7,
            step: FIRST_ROUND_STEP,
            proposal: Proposal::new(HIGHEST_PRIORITY, 1, value.clone()),
        };
        let encoded_request = serde_json::to_vec(&request).unwrap();
        let encoded_command = serde_json::to_vec(&command).unwrap();

        assert!(matches!(value, ConsensusValue::Batch(_)));
        assert!(encoded_request.len() * 8 < encoded_command.len());
        assert!(!String::from_utf8(encoded_request)
            .unwrap()
            .contains(&marker));
    }

    #[test]
    fn request_wrapped_batch_consensus_messages_contain_only_the_hash_identifier() {
        let marker = "explicit-client-batch-payload".repeat(256);
        let command = Command::Request {
            id: RequestId("explicit-batch-request".into()),
            command: Box::new(Command::Batch {
                commands: vec![Command::Put {
                    key: "batch/key".into(),
                    value: marker.clone(),
                }],
            }),
        };
        let value = consensus_value_for_command(&command).unwrap();
        let request = RecordRequest {
            slot: 8,
            step: FIRST_ROUND_STEP,
            proposal: Proposal::new(HIGHEST_PRIORITY, 1, value.clone()),
        };
        let encoded_request = serde_json::to_vec(&request).unwrap();
        let encoded_command = serde_json::to_vec(&command).unwrap();

        assert!(matches!(value, ConsensusValue::Batch(_)));
        assert!(encoded_request.len() * 8 < encoded_command.len());
        assert!(!String::from_utf8(encoded_request)
            .unwrap()
            .contains(&marker));
    }

    #[test]
    fn batch_content_rejects_a_mismatched_hash() {
        let command = Command::Batch {
            commands: vec![Command::Get { key: "key".into() }],
        };
        let mut id = batch_id(&command).unwrap();
        id.0.replace_range(..1, if id.0.starts_with('0') { "1" } else { "0" });

        assert!(validate_batch_content(&BatchContent { id, command }).is_err());
    }

    #[tokio::test]
    async fn recorder_fetches_missing_batch_content_before_replying() {
        let source_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let source_url = format!("http://{}", source_listener.local_addr().unwrap());
        let recorder_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let recorder_url = format!("http://{}", recorder_listener.local_addr().unwrap());
        let peers = vec![
            Peer {
                id: 1,
                url: source_url.clone(),
            },
            Peer {
                id: 2,
                url: recorder_url.clone(),
            },
        ];
        let source = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 21,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-1-key".into(),
            peer_signing_keys: signing_keys(&[(2, "node-2-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: peers.clone(),
        })
        .unwrap();
        let recorder = AppState::new(NodeConfig {
            id: 2,
            leader: Some(1),
            cluster_generation: 21,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-2-key".into(),
            peer_signing_keys: signing_keys(&[(1, "node-1-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers,
        })
        .unwrap();
        let command = Command::Batch {
            commands: vec![Command::Put {
                key: "fetched".into(),
                value: "content".into(),
            }],
        };
        let id = batch_id(&command).unwrap();
        source
            .store_batch_content(BatchContent {
                id: id.clone(),
                command: command.clone(),
            })
            .await
            .unwrap();
        let source_server = {
            let source = source.clone();
            tokio::spawn(async move {
                axum::serve(source_listener, source.router()).await.unwrap();
            })
        };
        let recorder_server = {
            let recorder = recorder.clone();
            tokio::spawn(async move {
                axum::serve(recorder_listener, recorder.router())
                    .await
                    .unwrap();
            })
        };
        let request = PeerRecordRequest {
            cluster_generation: 21,
            request: RecordRequest {
                slot: 0,
                step: FIRST_ROUND_STEP,
                proposal: Proposal::new(HIGHEST_PRIORITY, 1, ConsensusValue::Batch(id.clone())),
            },
        };

        let response = signed_json_request(
            &source.client,
            reqwest::Method::POST,
            &recorder_url,
            "/record",
            PeerRequestAuth {
                token: "cluster",
                sender: 1,
                signing_key: "node-1-key",
            },
            &request,
        )
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json::<RecordReply<ConsensusValue>>()
        .await
        .unwrap();

        assert_eq!(
            response.first_current.unwrap().value,
            ConsensusValue::Batch(id.clone())
        );
        assert_eq!(
            recorder.inner.lock().await.batch_contents.get(&id),
            Some(&command)
        );
        source_server.abort();
        recorder_server.abort();
    }

    #[tokio::test]
    async fn proposer_fetches_an_adopted_batch_before_reproposing_it() {
        let source_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let source_url = format!("http://{}", source_listener.local_addr().unwrap());
        let proposer_url = "http://127.0.0.1:1".to_string();
        let peers = vec![
            Peer {
                id: 1,
                url: source_url.clone(),
            },
            Peer {
                id: 2,
                url: proposer_url.clone(),
            },
        ];
        let source = AppState::new(NodeConfig {
            id: 1,
            leader: Some(2),
            cluster_generation: 22,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-1-key".into(),
            peer_signing_keys: signing_keys(&[(2, "node-2-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: peers.clone(),
        })
        .unwrap();
        let proposer = AppState::new(NodeConfig {
            id: 2,
            leader: Some(2),
            cluster_generation: 22,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-2-key".into(),
            peer_signing_keys: signing_keys(&[(1, "node-1-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers,
        })
        .unwrap();
        let adopted = Command::Batch {
            commands: vec![Command::Put {
                key: "adopted".into(),
                value: "batch".into(),
            }],
        };
        let id = batch_id(&adopted).unwrap();
        source
            .store_batch_content(BatchContent {
                id: id.clone(),
                command: adopted.clone(),
            })
            .await
            .unwrap();
        source
            .record_local(RecordRequest {
                slot: 0,
                step: FIRST_ROUND_STEP + 4,
                proposal: Proposal::new(HIGHEST_PRIORITY, 1, ConsensusValue::Batch(id.clone())),
            })
            .await
            .unwrap();
        let source_server = {
            let source = source.clone();
            tokio::spawn(async move {
                axum::serve(source_listener, source.router()).await.unwrap();
            })
        };

        let decision = tokio::time::timeout(
            Duration::from_secs(2),
            proposer.propose_slot(
                0,
                Command::Get {
                    key: "losing".into(),
                },
                true,
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert_eq!(decision.value, adopted);
        assert_eq!(
            proposer.inner.lock().await.batch_contents.get(&id),
            Some(&decision.value)
        );
        source_server.abort();
    }

    #[test]
    fn client_batch_take_splits_before_peer_request_budget_is_exceeded() {
        let mut config = single_peer_state().config();
        config.max_client_request_bytes = 50_000;
        config.max_peer_request_bytes =
            config.max_client_request_bytes + PEER_REQUEST_HEADROOM_BYTES;

        let mut value_len = 1024;
        let command = loop {
            let command = Command::Request {
                id: RequestId(format!("large-{value_len}")),
                command: Box::new(Command::Put {
                    key: "large".into(),
                    value: "x".repeat(value_len),
                }),
            };
            let two = Command::Batch {
                commands: vec![command.clone(), command.clone()],
            };
            let three = Command::Batch {
                commands: vec![command.clone(), command.clone(), command.clone()],
            };
            if command_fits_peer_request_budget(&command, &config)
                && command_fits_peer_request_budget(&two, &config)
                && !command_fits_peer_request_budget(&three, &config)
            {
                break command;
            }
            value_len += 1024;
            assert!(value_len < config.max_client_request_bytes);
        };

        let queue = VecDeque::from(vec![
            queued_client_command(command.clone()),
            queued_client_command(command.clone()),
            queued_client_command(command),
        ]);

        assert_eq!(client_batch_take(&queue, &config), 2);
    }

    #[tokio::test]
    async fn catch_up_from_peers_drains_multiple_batches() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let source_url = format!("http://{}", listener.local_addr().unwrap());
        let peer_url = "http://127.0.0.1:1".to_string();
        let source = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 11,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-1-key".into(),
            peer_signing_keys: signing_keys(&[(2, "node-2-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![
                Peer {
                    id: 1,
                    url: source_url.clone(),
                },
                Peer {
                    id: 2,
                    url: peer_url.clone(),
                },
            ],
        })
        .unwrap();
        {
            let mut state = source.inner.lock().await;
            for slot in 0..(DECISION_BATCH_LIMIT + 64) {
                state
                    .apply_decision(
                        slot as Slot,
                        Command::Put {
                            key: format!("k{slot}"),
                            value: format!("v{slot}"),
                        },
                    )
                    .unwrap();
            }
        }

        let server = {
            let source = source.clone();
            tokio::spawn(async move {
                axum::serve(listener, source.router()).await.unwrap();
            })
        };

        let lagging = AppState::new(NodeConfig {
            id: 2,
            leader: Some(1),
            cluster_generation: 11,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-2-key".into(),
            peer_signing_keys: signing_keys(&[(1, "node-1-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![
                Peer {
                    id: 1,
                    url: source_url,
                },
                Peer {
                    id: 2,
                    url: peer_url,
                },
            ],
        })
        .unwrap();

        lagging.catch_up_from_peers().await.unwrap();

        let state = lagging.inner.lock().await;
        assert_eq!(state.next_apply, (DECISION_BATCH_LIMIT + 64) as Slot);
        assert_eq!(state.kv.stale_value("k319"), Some("v319"));
        server.abort();
    }

    #[tokio::test]
    async fn background_anti_entropy_catches_up_without_proposal() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let source_url = format!("http://{}", listener.local_addr().unwrap());
        let peer_url = "http://127.0.0.1:1".to_string();
        let source = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 13,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-1-key".into(),
            peer_signing_keys: signing_keys(&[(2, "node-2-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![
                Peer {
                    id: 1,
                    url: source_url.clone(),
                },
                Peer {
                    id: 2,
                    url: peer_url.clone(),
                },
            ],
        })
        .unwrap();
        {
            let mut state = source.inner.lock().await;
            state
                .apply_decision(
                    0,
                    Command::Put {
                        key: "background".into(),
                        value: "caught-up".into(),
                    },
                )
                .unwrap();
        }

        let server = {
            let source = source.clone();
            tokio::spawn(async move {
                axum::serve(listener, source.router()).await.unwrap();
            })
        };

        let lagging = AppState::new(NodeConfig {
            id: 2,
            leader: Some(1),
            cluster_generation: 13,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-2-key".into(),
            peer_signing_keys: signing_keys(&[(1, "node-1-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![
                Peer {
                    id: 1,
                    url: source_url,
                },
                Peer {
                    id: 2,
                    url: peer_url,
                },
            ],
        })
        .unwrap();

        let anti_entropy = spawn_anti_entropy_loop(lagging.clone(), Duration::from_millis(10))
            .expect("non-zero catch-up interval spawns a task");
        for _ in 0..100 {
            if lagging.next_apply().await >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        anti_entropy.abort();

        let state = lagging.inner.lock().await;
        assert_eq!(state.next_apply, 1);
        assert_eq!(state.kv.stale_value("background"), Some("caught-up"));
        drop(state);
        server.abort();
    }

    #[tokio::test]
    async fn catch_up_from_peers_does_not_wait_for_non_quorum_slow_peer() {
        let source_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let source_url = format!("http://{}", source_listener.local_addr().unwrap());
        let slow_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow_url = format!("http://{}", slow_listener.local_addr().unwrap());
        let peer_url = "http://127.0.0.1:1".to_string();
        let source = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 12,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-1-key".into(),
            peer_signing_keys: signing_keys(&[(2, "node-2-key"), (3, "node-3-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![
                Peer {
                    id: 1,
                    url: source_url.clone(),
                },
                Peer {
                    id: 2,
                    url: peer_url.clone(),
                },
                Peer {
                    id: 3,
                    url: slow_url.clone(),
                },
            ],
        })
        .unwrap();
        {
            let mut state = source.inner.lock().await;
            state
                .apply_decision(
                    0,
                    Command::Put {
                        key: "caught".into(),
                        value: "up".into(),
                    },
                )
                .unwrap();
        }

        let source_server = {
            let source = source.clone();
            tokio::spawn(async move {
                axum::serve(source_listener, source.router()).await.unwrap();
            })
        };
        let slow_server = tokio::spawn(async move {
            let _ = slow_listener.accept().await;
            tokio::time::sleep(Duration::from_secs(10)).await;
        });
        let lagging = AppState::new(NodeConfig {
            id: 2,
            leader: Some(1),
            cluster_generation: 12,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-2-key".into(),
            peer_signing_keys: signing_keys(&[(1, "node-1-key"), (3, "node-3-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![
                Peer {
                    id: 1,
                    url: source_url,
                },
                Peer {
                    id: 2,
                    url: peer_url,
                },
                Peer {
                    id: 3,
                    url: slow_url,
                },
            ],
        })
        .unwrap();

        tokio::time::timeout(Duration::from_secs(1), lagging.catch_up_from_peers())
            .await
            .unwrap()
            .unwrap();

        let state = lagging.inner.lock().await;
        assert_eq!(state.next_apply, 1);
        assert_eq!(state.kv.stale_value("caught"), Some("up"));
        source_server.abort();
        slow_server.abort();
    }

    #[tokio::test]
    async fn proposal_does_not_wait_for_a_non_quorum_slow_peer() {
        let source_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let source_url = format!("http://{}", source_listener.local_addr().unwrap());
        let slow_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let slow_url = format!("http://{}", slow_listener.local_addr().unwrap());
        let local_url = "http://127.0.0.1:1".to_string();
        let source = AppState::new(NodeConfig {
            id: 1,
            leader: Some(2),
            cluster_generation: 14,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-1-key".into(),
            peer_signing_keys: signing_keys(&[(2, "node-2-key"), (3, "node-3-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![
                Peer {
                    id: 1,
                    url: source_url.clone(),
                },
                Peer {
                    id: 2,
                    url: local_url.clone(),
                },
                Peer {
                    id: 3,
                    url: slow_url.clone(),
                },
            ],
        })
        .unwrap();
        let source_server = {
            let source = source.clone();
            tokio::spawn(async move {
                axum::serve(source_listener, source.router()).await.unwrap();
            })
        };
        let slow_server = tokio::spawn(async move {
            let _ = slow_listener.accept().await;
            tokio::time::sleep(Duration::from_secs(10)).await;
        });
        let proposer = AppState::new(NodeConfig {
            id: 2,
            leader: Some(2),
            cluster_generation: 14,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-2-key".into(),
            peer_signing_keys: signing_keys(&[(1, "node-1-key"), (3, "node-3-key")]),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![
                Peer {
                    id: 1,
                    url: source_url,
                },
                Peer {
                    id: 2,
                    url: local_url,
                },
                Peer {
                    id: 3,
                    url: slow_url,
                },
            ],
        })
        .unwrap();

        let decision = tokio::time::timeout(
            Duration::from_secs(1),
            proposer.propose_slot(
                0,
                Command::Put {
                    key: "majority".into(),
                    value: "available".into(),
                },
                true,
            ),
        )
        .await
        .unwrap()
        .unwrap();

        assert!(decision.fast_path);
        source_server.abort();
        slow_server.abort();
    }

    #[test]
    fn apply_decision_rejects_conflicting_decisions() {
        let mut state = empty_node_state();

        state
            .apply_decision(
                1,
                Command::Put {
                    key: "a".into(),
                    value: "one".into(),
                },
            )
            .unwrap();
        let result = state.apply_decision(
            1,
            Command::Put {
                key: "a".into(),
                value: "two".into(),
            },
        );

        assert!(result.is_err());
    }

    #[test]
    fn apply_decision_rejects_conflict_for_already_applied_slot() {
        let mut state = empty_node_state();

        state
            .apply_decision(
                0,
                Command::Put {
                    key: "a".into(),
                    value: "one".into(),
                },
            )
            .unwrap();
        let result = state.apply_decision(
            0,
            Command::Put {
                key: "a".into(),
                value: "two".into(),
            },
        );

        assert!(result.is_err());
        assert_eq!(state.kv.stale_value("a"), Some("one"));
    }

    #[tokio::test]
    async fn serve_rejects_plain_http_on_non_loopback_bind() {
        let config = NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_generation: 0,
            hedge_delay: Duration::ZERO,
            catch_up_interval: Duration::ZERO,
            cluster_token: "cluster".into(),
            client_token: "client".into(),
            node_signing_key: "node-1-key".into(),
            peer_signing_keys: HashMap::new(),
            max_client_request_bytes: DEFAULT_MAX_CLIENT_REQUEST_BYTES,
            max_peer_request_bytes: DEFAULT_MAX_PEER_REQUEST_BYTES,
            data_dir: None,
            cluster_config_path: None,
            outbound_tls: OutboundTlsConfig::default(),
            peers: vec![Peer {
                id: 1,
                url: "http://127.0.0.1:1".into(),
            }],
        };

        let error = serve(config, "0.0.0.0:0".parse().unwrap(), None)
            .await
            .unwrap_err();

        assert!(error.to_string().contains("plain HTTP listener"));
    }

    #[test]
    fn fast_path_requires_unanimous_max_priority_proposal() {
        let left = command_proposal(
            HIGHEST_PRIORITY,
            1,
            Command::Put {
                key: "a".into(),
                value: "left".into(),
            },
        );
        let right = command_proposal(
            HIGHEST_PRIORITY,
            2,
            Command::Put {
                key: "a".into(),
                value: "right".into(),
            },
        );
        let replies = vec![
            RecordReply {
                recorder: 1,
                step: FIRST_ROUND_STEP,
                first_current: Some(left),
                aggregate_prior: None,
            },
            RecordReply {
                recorder: 2,
                step: FIRST_ROUND_STEP,
                first_current: Some(right),
                aggregate_prior: None,
            },
        ];

        assert_eq!(
            unanimous_first_with_priority(&replies, HIGHEST_PRIORITY),
            None
        );
    }

    #[test]
    fn runtime_random_priorities_never_use_reserved_values() {
        for _ in 0..1_024 {
            let priority = random_non_leader_priority();
            assert!(priority > 0);
            assert!(priority < HIGHEST_PRIORITY);
        }
    }

    #[test]
    fn persisted_command_log_replays_applied_state() {
        let tempdir = tempfile::tempdir().unwrap();
        let path = tempdir.path();
        let mut state = load_node_state(1, Some(path)).unwrap();

        assert_eq!(
            state
                .apply_decision(
                    0,
                    Command::Put {
                        key: "persisted".into(),
                        value: "yes".into(),
                    },
                )
                .unwrap(),
            CommandResult::Written
        );

        let restored = load_node_state(1, Some(path)).unwrap();

        assert_eq!(restored.kv.stale_value("persisted"), Some("yes"));
        assert_eq!(restored.next_apply, 1);

        let command_log = fs::read_to_string(path.join("node-1-commands.jsonl")).unwrap();
        let first_line = command_log.lines().next().unwrap();
        let envelope: DurableEnvelope = serde_json::from_str(first_line).unwrap();
        assert_eq!(envelope.version, DURABLE_FORMAT_VERSION);
        assert!(envelope.payload.contains("persisted"));
    }

    #[test]
    fn snapshot_restores_applied_state_and_compacts_command_log() {
        let tempdir = tempfile::tempdir().unwrap();
        let path = tempdir.path();
        let mut state = load_node_state(1, Some(path)).unwrap();
        let applied_record = RecordRequest {
            slot: 0,
            step: FIRST_ROUND_STEP,
            proposal: command_proposal(
                HIGHEST_PRIORITY,
                1,
                Command::Put {
                    key: "applied-record".into(),
                    value: "drop".into(),
                },
            ),
        };
        let pending_record = RecordRequest {
            slot: SNAPSHOT_INTERVAL,
            step: FIRST_ROUND_STEP,
            proposal: command_proposal(
                HIGHEST_PRIORITY,
                1,
                Command::Put {
                    key: "pending-record".into(),
                    value: "keep".into(),
                },
            ),
        };
        state.persist_record(&applied_record).unwrap();
        state.recorder.record(
            applied_record.slot,
            applied_record.step,
            applied_record.proposal.clone(),
        );
        state.persist_record(&pending_record).unwrap();
        state.recorder.record(
            pending_record.slot,
            pending_record.step,
            pending_record.proposal.clone(),
        );

        for slot in 0..SNAPSHOT_INTERVAL {
            state
                .apply_decision(
                    slot,
                    Command::Put {
                        key: format!("k{slot}"),
                        value: format!("v{slot}"),
                    },
                )
                .unwrap();
        }

        let snapshot_path = path.join("node-1-snapshot.json");
        let command_log_path = path.join("node-1-commands.jsonl");
        let record_log_path = path.join("node-1-records.jsonl");

        assert!(snapshot_path.exists());
        let snapshot_envelope: DurableEnvelope =
            serde_json::from_str(&fs::read_to_string(&snapshot_path).unwrap()).unwrap();
        assert_eq!(snapshot_envelope.version, DURABLE_FORMAT_VERSION);
        assert_eq!(fs::read_to_string(&command_log_path).unwrap(), "");
        let record_log = fs::read_to_string(&record_log_path).unwrap();
        assert_eq!(record_log.lines().count(), 1);
        assert!(record_log.contains("pending-record"));
        assert!(!record_log.contains("applied-record"));

        let mut restored = load_node_state(1, Some(path)).unwrap();

        assert_eq!(restored.next_apply, SNAPSHOT_INTERVAL);
        assert_eq!(restored.kv.stale_value("k7"), Some("v7"));
        assert_eq!(
            restored
                .applied_commands
                .get(&(SNAPSHOT_INTERVAL - 1))
                .cloned(),
            Some(Command::Put {
                key: "k7".into(),
                value: "v7".into()
            })
        );
        let reply = restored.recorder.record(
            pending_record.slot,
            FIRST_ROUND_STEP + 1,
            command_proposal(
                1,
                2,
                Command::Put {
                    key: "other".into(),
                    value: "no".into(),
                },
            ),
        );
        assert_eq!(reply.aggregate_prior, Some(pending_record.proposal));
    }

    #[test]
    fn snapshot_recovery_retains_batch_content_for_id_resolution() {
        let tempdir = tempfile::tempdir().unwrap();
        let command = Command::Batch {
            commands: vec![Command::Put {
                key: "snapshot-batch".into(),
                value: "retained".into(),
            }],
        };
        let id = batch_id(&command).unwrap();
        let mut state = load_node_state(1, Some(tempdir.path())).unwrap();
        state.apply_decision(0, command.clone()).unwrap();
        state.persist_snapshot().unwrap();

        let restored = load_node_state(1, Some(tempdir.path())).unwrap();

        assert_eq!(restored.batch_contents.get(&id), Some(&command));
        assert_eq!(restored.kv.stale_value("snapshot-batch"), Some("retained"));
    }

    #[test]
    fn legacy_snapshot_rebuilds_batch_content_from_retained_history() {
        let tempdir = tempfile::tempdir().unwrap();
        let command = Command::Batch {
            commands: vec![Command::Put {
                key: "legacy-snapshot-batch".into(),
                value: "retained".into(),
            }],
        };
        let id = batch_id(&command).unwrap();
        let mut state = empty_node_state();
        state.apply_decision(0, command.clone()).unwrap();
        let mut legacy_snapshot = serde_json::to_value(state.snapshot_record()).unwrap();
        legacy_snapshot
            .as_object_mut()
            .unwrap()
            .remove("batch_contents");
        fs::write(
            tempdir.path().join("node-1-snapshot.json"),
            format!("{}\n", encode_durable_record(&legacy_snapshot).unwrap()),
        )
        .unwrap();

        let restored = load_node_state(1, Some(tempdir.path())).unwrap();

        assert_eq!(restored.batch_contents.get(&id), Some(&command));
    }

    #[test]
    fn recovery_after_snapshot_install_before_log_compaction_skips_obsolete_entries() {
        let tempdir = tempfile::tempdir().unwrap();
        let path = tempdir.path();
        let mut snapshotted = empty_node_state();
        let end = RETAIN_APPLIED_SLOTS + 2;
        for slot in 0..end {
            snapshotted
                .apply_decision(
                    slot,
                    Command::Put {
                        key: "latest".into(),
                        value: slot.to_string(),
                    },
                )
                .unwrap();
        }
        let snapshot = snapshotted.snapshot_record();
        fs::write(
            path.join("node-1-snapshot.json"),
            format!("{}\n", encode_durable_record(&snapshot).unwrap()),
        )
        .unwrap();

        let command_log = (0..end)
            .map(|slot| {
                encode_durable_record(&ApplyRequest {
                    slot,
                    command: Command::Put {
                        key: "latest".into(),
                        value: slot.to_string(),
                    },
                })
                .unwrap()
            })
            .collect::<Vec<_>>()
            .join("\n");
        fs::write(
            path.join("node-1-commands.jsonl"),
            format!("{command_log}\n"),
        )
        .unwrap();

        let old_record = RecordRequest {
            slot: 0,
            step: FIRST_ROUND_STEP,
            proposal: command_proposal(HIGHEST_PRIORITY, 1, Command::Get { key: "old".into() }),
        };
        let future_record = RecordRequest {
            slot: end,
            step: FIRST_ROUND_STEP,
            proposal: command_proposal(
                HIGHEST_PRIORITY,
                1,
                Command::Get {
                    key: "future".into(),
                },
            ),
        };
        fs::write(
            path.join("node-1-records.jsonl"),
            format!(
                "{}\n{}\n",
                encode_durable_record(&old_record).unwrap(),
                encode_durable_record(&future_record).unwrap()
            ),
        )
        .unwrap();

        let mut restored = load_node_state(1, Some(path)).unwrap();

        assert_eq!(restored.next_apply, end);
        let expected_latest = (end - 1).to_string();
        assert_eq!(
            restored.kv.stale_value("latest"),
            Some(expected_latest.as_str())
        );
        let new_old_proposal = command_proposal(
            HIGHEST_PRIORITY,
            2,
            Command::Get {
                key: "new-old".into(),
            },
        );
        let old_reply =
            restored
                .recorder
                .record(old_record.slot, old_record.step, new_old_proposal.clone());
        assert_eq!(old_reply.first_current, Some(new_old_proposal));
        let future_reply = restored.recorder.record(
            future_record.slot,
            future_record.step,
            command_proposal(
                HIGHEST_PRIORITY,
                2,
                Command::Get {
                    key: "other-future".into(),
                },
            ),
        );
        assert_eq!(future_reply.first_current, Some(future_record.proposal));
    }

    #[test]
    fn backup_and_restore_node_data_preserves_replayable_state() {
        let source_dir = tempfile::tempdir().unwrap();
        let backup_dir = tempfile::tempdir().unwrap();
        let restore_dir = tempfile::tempdir().unwrap();
        let restore_path = restore_dir.path().join("node1");
        let mut state = load_node_state(1, Some(source_dir.path())).unwrap();
        state
            .apply_decision(
                0,
                Command::Put {
                    key: "backup/key".into(),
                    value: "value".into(),
                },
            )
            .unwrap();
        state
            .apply_decision(
                1,
                Command::Put {
                    key: "backup/second".into(),
                    value: "two".into(),
                },
            )
            .unwrap();
        state.persist_snapshot().unwrap();

        let backup = backup_node_data(1, source_dir.path(), backup_dir.path()).unwrap();
        let restored = restore_node_data(1, &restore_path, backup_dir.path(), false).unwrap();
        let restored_state = load_node_state(1, Some(&restore_path)).unwrap();

        assert_eq!(backup, restored);
        assert_eq!(backup.node_id, 1);
        assert!(backup.files.contains(&"node-1-snapshot.json".to_string()));
        assert!(backup.files.contains(&"node-1-commands.jsonl".to_string()));
        assert_eq!(restored_state.next_apply, 2);
        assert_eq!(restored_state.kv.stale_value("backup/key"), Some("value"));
        assert_eq!(restored_state.kv.stale_value("backup/second"), Some("two"));
    }

    #[test]
    fn restore_node_data_refuses_to_overwrite_without_force() {
        let source_dir = tempfile::tempdir().unwrap();
        let backup_dir = tempfile::tempdir().unwrap();
        let restore_dir = tempfile::tempdir().unwrap();
        let mut state = load_node_state(1, Some(source_dir.path())).unwrap();
        state
            .apply_decision(
                0,
                Command::Put {
                    key: "backup/key".into(),
                    value: "value".into(),
                },
            )
            .unwrap();
        backup_node_data(1, source_dir.path(), backup_dir.path()).unwrap();

        fs::write(restore_dir.path().join("node-1-commands.jsonl"), "").unwrap();

        assert!(restore_node_data(1, restore_dir.path(), backup_dir.path(), false).is_err());
        assert!(restore_node_data(1, restore_dir.path(), backup_dir.path(), true).is_ok());
    }

    #[test]
    fn force_restore_preserves_existing_data_when_backup_is_incomplete() {
        let source_dir = tempfile::tempdir().unwrap();
        let backup_dir = tempfile::tempdir().unwrap();
        let restore_dir = tempfile::tempdir().unwrap();
        let mut source = load_node_state(1, Some(source_dir.path())).unwrap();
        source
            .apply_decision(
                0,
                Command::Put {
                    key: "value".into(),
                    value: "from-backup".into(),
                },
            )
            .unwrap();
        backup_node_data(1, source_dir.path(), backup_dir.path()).unwrap();
        fs::remove_file(backup_dir.path().join("node-1-commands.jsonl")).unwrap();

        let mut existing = load_node_state(1, Some(restore_dir.path())).unwrap();
        existing
            .apply_decision(
                0,
                Command::Put {
                    key: "value".into(),
                    value: "existing".into(),
                },
            )
            .unwrap();

        assert!(restore_node_data(1, restore_dir.path(), backup_dir.path(), true).is_err());
        let restored_existing = load_node_state(1, Some(restore_dir.path())).unwrap();
        assert_eq!(restored_existing.kv.stale_value("value"), Some("existing"));
    }

    #[test]
    fn failed_backup_preserves_previous_backup_bundle() {
        let source_dir = tempfile::tempdir().unwrap();
        let backup_dir = tempfile::tempdir().unwrap();
        let restore_dir = tempfile::tempdir().unwrap();
        let mut source = load_node_state(1, Some(source_dir.path())).unwrap();
        source
            .apply_decision(
                0,
                Command::Put {
                    key: "value".into(),
                    value: "previous-backup".into(),
                },
            )
            .unwrap();
        backup_node_data(1, source_dir.path(), backup_dir.path()).unwrap();
        fs::write(
            source_dir.path().join("node-1-commands.jsonl"),
            "{not-json}\n{not-json}\n",
        )
        .unwrap();

        assert!(backup_node_data(1, source_dir.path(), backup_dir.path()).is_err());
        restore_node_data(1, restore_dir.path(), backup_dir.path(), false).unwrap();
        let restored = load_node_state(1, Some(restore_dir.path())).unwrap();

        assert_eq!(restored.kv.stale_value("value"), Some("previous-backup"));
    }

    #[test]
    fn persisted_command_log_replays_pending_future_decisions() {
        let tempdir = tempfile::tempdir().unwrap();
        let path = tempdir.path();
        let mut state = load_node_state(1, Some(path)).unwrap();

        assert_eq!(
            state
                .apply_decision(
                    1,
                    Command::Put {
                        key: "future".into(),
                        value: "yes".into(),
                    },
                )
                .unwrap(),
            CommandResult::Pending { slot: 1 }
        );

        let mut restored = load_node_state(1, Some(path)).unwrap();
        assert_eq!(restored.next_apply, 0);
        assert_eq!(
            restored
                .apply_decision(
                    0,
                    Command::Get {
                        key: "future".into()
                    }
                )
                .unwrap(),
            CommandResult::Value(None)
        );
        assert_eq!(restored.kv.stale_value("future"), Some("yes"));
        assert_eq!(restored.next_apply, 2);
    }

    #[test]
    fn legacy_command_log_records_still_replay() {
        let tempdir = tempfile::tempdir().unwrap();
        let command_log = tempdir.path().join("node-1-commands.jsonl");
        fs::write(
            &command_log,
            "{\"slot\":0,\"command\":{\"Put\":{\"key\":\"legacy\",\"value\":\"yes\"}}}\n",
        )
        .unwrap();

        let restored = load_node_state(1, Some(tempdir.path())).unwrap();

        assert_eq!(restored.kv.stale_value("legacy"), Some("yes"));
        assert_eq!(restored.next_apply, 1);
    }

    #[test]
    fn legacy_recorder_log_command_values_still_replay() {
        #[derive(Serialize)]
        struct LegacyRecordRequest {
            slot: Slot,
            step: Step,
            proposal: Proposal<Command>,
        }

        let tempdir = tempfile::tempdir().unwrap();
        let record_log = tempdir.path().join("node-1-records.jsonl");
        let legacy = LegacyRecordRequest {
            slot: 4,
            step: FIRST_ROUND_STEP,
            proposal: Proposal::new(
                HIGHEST_PRIORITY,
                1,
                Command::Put {
                    key: "legacy-record".into(),
                    value: "yes".into(),
                },
            ),
        };
        fs::write(
            &record_log,
            format!("{}\n", encode_durable_record(&legacy).unwrap()),
        )
        .unwrap();

        let mut restored = load_node_state(1, Some(tempdir.path())).unwrap();
        let reply = restored.recorder.record(
            legacy.slot,
            legacy.step + 1,
            command_proposal(
                1,
                2,
                Command::Get {
                    key: "other".into(),
                },
            ),
        );

        assert_eq!(
            reply.aggregate_prior.unwrap().value,
            ConsensusValue::Command(legacy.proposal.value)
        );
    }

    #[test]
    fn corrupted_non_final_command_log_record_fails_recovery() {
        let tempdir = tempfile::tempdir().unwrap();
        let command_log = tempdir.path().join("node-1-commands.jsonl");
        let first = encode_durable_record(&ApplyRequest {
            slot: 0,
            command: Command::Put {
                key: "bad".into(),
                value: "yes".into(),
            },
        })
        .unwrap()
        .replace("yes", "no");
        let second = encode_durable_record(&ApplyRequest {
            slot: 1,
            command: Command::Put {
                key: "after".into(),
                value: "yes".into(),
            },
        })
        .unwrap();
        fs::write(&command_log, format!("{first}\n{second}\n")).unwrap();

        let error = load_node_state(1, Some(tempdir.path())).unwrap_err();

        assert!(error.to_string().contains("decode command log entry"));
    }

    #[test]
    fn corrupted_final_command_log_record_fails_recovery() {
        let tempdir = tempfile::tempdir().unwrap();
        let command_log = tempdir.path().join("node-1-commands.jsonl");
        let record = encode_durable_record(&ApplyRequest {
            slot: 0,
            command: Command::Put {
                key: "bad-final".into(),
                value: "yes".into(),
            },
        })
        .unwrap()
        .replace("yes", "no");
        fs::write(&command_log, format!("{record}\n")).unwrap();

        let error = load_node_state(1, Some(tempdir.path())).unwrap_err();

        assert!(error.to_string().contains("decode command log entry"));
    }

    #[test]
    fn corrupted_snapshot_fails_recovery() {
        let tempdir = tempfile::tempdir().unwrap();
        let snapshot = NodeSnapshot {
            next_apply: 1,
            next_propose: 1,
            kv: KvState::default(),
            batch_contents: HashMap::new(),
            decided: BTreeMap::new(),
            applied_commands: BTreeMap::new(),
            applied_results: BTreeMap::new(),
        };
        let mut envelope: DurableEnvelope =
            serde_json::from_str(&encode_durable_record(&snapshot).unwrap()).unwrap();
        envelope.payload = envelope
            .payload
            .replace("\"next_apply\":1", "\"next_apply\":2");
        let raw = serde_json::to_string(&DurableEnvelopeRef {
            version: envelope.version,
            checksum: envelope.checksum,
            payload: &envelope.payload,
        })
        .unwrap();
        fs::write(tempdir.path().join("node-1-snapshot.json"), raw).unwrap();

        let error = load_node_state(1, Some(tempdir.path())).unwrap_err();

        assert!(error.to_string().contains("decode snapshot"));
    }

    #[test]
    fn persisted_record_log_replays_recorder_state() {
        let tempdir = tempfile::tempdir().unwrap();
        let path = tempdir.path();
        let mut state = load_node_state(1, Some(path)).unwrap();
        let request = RecordRequest {
            slot: 3,
            step: FIRST_ROUND_STEP,
            proposal: command_proposal(
                HIGHEST_PRIORITY,
                1,
                Command::Put {
                    key: "recorded".into(),
                    value: "yes".into(),
                },
            ),
        };

        state.persist_record(&request).unwrap();
        state
            .recorder
            .record(request.slot, request.step, request.proposal.clone());

        let mut restored = load_node_state(1, Some(path)).unwrap();
        let reply = restored.recorder.record(
            request.slot,
            FIRST_ROUND_STEP + 1,
            command_proposal(
                1,
                2,
                Command::Put {
                    key: "other".into(),
                    value: "no".into(),
                },
            ),
        );

        assert_eq!(reply.aggregate_prior, Some(request.proposal));
    }

    #[test]
    fn recorder_log_durably_couples_batch_id_with_content_before_apply() {
        let tempdir = tempfile::tempdir().unwrap();
        let path = tempdir.path();
        let command = Command::Batch {
            commands: vec![Command::Put {
                key: "durable-batch".into(),
                value: "content".into(),
            }],
        };
        let id = batch_id(&command).unwrap();
        let request = RecordRequest {
            slot: 9,
            step: FIRST_ROUND_STEP,
            proposal: Proposal::new(HIGHEST_PRIORITY, 1, ConsensusValue::Batch(id.clone())),
        };
        let mut state = load_node_state(1, Some(path)).unwrap();
        state.batch_contents.insert(id.clone(), command.clone());
        state.persist_record(&request).unwrap();
        state
            .recorder
            .record(request.slot, request.step, request.proposal.clone());
        drop(state);

        let mut restored = load_node_state(1, Some(path)).unwrap();

        assert_eq!(restored.batch_contents.get(&id), Some(&command));
        let reply = restored.recorder.record(
            request.slot,
            request.step + 1,
            command_proposal(
                1,
                2,
                Command::Get {
                    key: "other".into(),
                },
            ),
        );
        assert_eq!(reply.aggregate_prior, Some(request.proposal));
    }

    #[test]
    fn corrupted_final_record_log_record_fails_recovery() {
        let tempdir = tempfile::tempdir().unwrap();
        let record_log = tempdir.path().join("node-1-records.jsonl");
        let request = RecordRequest {
            slot: 3,
            step: FIRST_ROUND_STEP,
            proposal: command_proposal(
                HIGHEST_PRIORITY,
                1,
                Command::Put {
                    key: "bad-record".into(),
                    value: "yes".into(),
                },
            ),
        };
        let record = encode_durable_record(&request)
            .unwrap()
            .replace("yes", "no");
        fs::write(&record_log, format!("{record}\n")).unwrap();

        let error = load_node_state(1, Some(tempdir.path())).unwrap_err();

        assert!(error.to_string().contains("decode record log entry"));
    }

    #[test]
    fn recovery_ignores_truncated_final_log_lines() {
        let tempdir = tempfile::tempdir().unwrap();
        let command_log = tempdir.path().join("node-1-commands.jsonl");
        let first = encode_durable_record(&ApplyRequest {
            slot: 0,
            command: Command::Put {
                key: "ok".into(),
                value: "yes".into(),
            },
        })
        .unwrap();
        fs::write(
            &command_log,
            format!("{first}\n{{\"version\":1,\"checksum\":1,\"payload\":\""),
        )
        .unwrap();

        let restored = load_node_state(1, Some(tempdir.path())).unwrap();

        assert_eq!(restored.kv.stale_value("ok"), Some("yes"));
        assert_eq!(restored.next_apply, 1);
    }

    #[test]
    fn pruning_history_bounds_request_deduplication_state() {
        let mut state = load_node_state(1, None).unwrap();
        let old = RequestId("old".into());
        let recent = RequestId("recent".into());
        let old_command = Command::Request {
            id: old.clone(),
            command: Box::new(Command::Put {
                key: "old-key".into(),
                value: "first".into(),
            }),
        };
        let recent_command = Command::Request {
            id: recent.clone(),
            command: Box::new(Command::Put {
                key: "recent-key".into(),
                value: "first".into(),
            }),
        };
        state.kv.apply(old_command.clone());
        state.kv.apply(recent_command.clone());
        state.applied_commands.insert(0, old_command);
        state.applied_commands.insert(2, recent_command);
        state.next_apply = RETAIN_APPLIED_SLOTS + 2;

        state.prune_retained_history();

        assert_eq!(
            state.kv.apply(Command::Request {
                id: old,
                command: Box::new(Command::Put {
                    key: "old-key".into(),
                    value: "second".into(),
                }),
            }),
            CommandResult::Written
        );
        assert_eq!(state.kv.stale_value("old-key"), Some("second"));
        assert_eq!(
            state.kv.apply(Command::Request {
                id: recent.clone(),
                command: Box::new(Command::Put {
                    key: "recent-key".into(),
                    value: "second".into(),
                }),
            }),
            CommandResult::RequestMismatch { id: recent }
        );
    }

    #[test]
    fn pruning_history_bounds_batch_content_cache() {
        let mut state = empty_node_state();
        for slot in 0..(RETAIN_APPLIED_SLOTS + 64) {
            let command = Command::Batch {
                commands: vec![Command::Put {
                    key: format!("batch-cache/{slot}"),
                    value: slot.to_string(),
                }],
            };
            state
                .batch_contents
                .insert(batch_id(&command).unwrap(), command.clone());
            state.applied_commands.insert(slot, command);
        }
        state.next_apply = RETAIN_APPLIED_SLOTS + 64;
        state.prune_retained_history();

        assert!(state.batch_contents.len() <= RETAIN_APPLIED_SLOTS as usize);
        let oldest_retained = state.next_apply - RETAIN_APPLIED_SLOTS;
        let retained = Command::Batch {
            commands: vec![Command::Put {
                key: format!("batch-cache/{oldest_retained}"),
                value: oldest_retained.to_string(),
            }],
        };
        assert!(state
            .batch_contents
            .contains_key(&batch_id(&retained).unwrap()));
    }

    #[test]
    fn rejected_snapshot_does_not_mutate_live_state() {
        let mut state = load_node_state(1, None).unwrap();
        state
            .apply_decision(
                3,
                Command::Put {
                    key: "future".into(),
                    value: "local".into(),
                },
            )
            .unwrap();
        let mut snapshot_kv = KvState::default();
        snapshot_kv.apply(Command::Put {
            key: "snapshot".into(),
            value: "should-not-install".into(),
        });
        let snapshot = NodeSnapshot {
            next_apply: 3,
            next_propose: 3,
            kv: snapshot_kv,
            batch_contents: HashMap::new(),
            decided: BTreeMap::from([(
                3,
                Command::Put {
                    key: "future".into(),
                    value: "conflicting".into(),
                },
            )]),
            applied_commands: BTreeMap::new(),
            applied_results: BTreeMap::new(),
        };

        assert!(state.install_snapshot(snapshot).is_err());
        assert_eq!(state.next_apply, 0);
        assert_eq!(state.next_propose, 0);
        assert_eq!(state.kv.stale_value("snapshot"), None);
        assert_eq!(
            state.decided.get(&3),
            Some(&Command::Put {
                key: "future".into(),
                value: "local".into(),
            })
        );
    }

    #[test]
    fn manifest_lock_ignores_stale_file_and_excludes_concurrent_writer() {
        let tempdir = tempfile::tempdir().unwrap();
        let manifest = tempdir.path().join("cluster.json");
        let lock_path = manifest.with_extension("json.lock");
        fs::write(&lock_path, "left by a terminated writer").unwrap();

        let first = ClusterManifestLock::acquire(&manifest).unwrap();
        assert!(ClusterManifestLock::acquire(&manifest).is_err());
        drop(first);
        ClusterManifestLock::acquire(&manifest).unwrap();
    }

    #[test]
    fn signed_peer_checks_use_one_captured_configuration() {
        let state = two_peer_state();
        let config = state.config();
        let request = PeerApplyRequest {
            cluster_generation: config.cluster_generation,
            request: ApplyRequest {
                slot: 0,
                command: Command::Get { key: "k".into() },
            },
        };
        let body = serde_json::to_vec(&request).unwrap();
        let headers = signed_cluster_headers(2, "node-2-key", "POST", "/apply", &body);
        state
            .config
            .lock()
            .unwrap()
            .peers
            .retain(|peer| peer.id == 1);

        assert_eq!(
            ensure_signed_cluster_peer(&config, &headers, "POST", "/apply", &request).unwrap(),
            2
        );
        assert!(ensure_cluster_generation(&config, request.cluster_generation).is_ok());
    }
}
