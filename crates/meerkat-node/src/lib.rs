use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use meerkat_kv::{Command, CommandResult, KvState};
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use quepaxa_core::{
    NodeId, Priority, Proposal, RecordReply, Recorder, Slot, Step, FIRST_ROUND_STEP,
};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use tower_http::trace::TraceLayer;

const HIGHEST_PRIORITY: Priority = u64::MAX;
const STEP_LIMIT: Step = 4 * 256;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Peer {
    pub id: NodeId,
    pub url: String,
}

#[derive(Clone, Debug)]
pub struct NodeConfig {
    pub id: NodeId,
    pub leader: Option<NodeId>,
    pub cluster_token: String,
    pub client_token: String,
    pub peers: Vec<Peer>,
}

#[derive(Clone)]
pub struct AppState {
    config: Arc<NodeConfig>,
    client: Client,
    inner: Arc<Mutex<NodeState>>,
    client_command_lock: Arc<Mutex<()>>,
}

#[derive(Debug)]
struct NodeState {
    recorder: Recorder<Command>,
    kv: KvState,
    decided: BTreeMap<Slot, Command>,
    applied_results: BTreeMap<Slot, CommandResult>,
    next_apply: Slot,
    next_propose: Slot,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RecordRequest {
    pub slot: Slot,
    pub step: Step,
    pub proposal: Proposal<Command>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ClientCommand {
    pub command: Command,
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
pub struct Health {
    pub id: NodeId,
    pub next_apply: Slot,
    pub next_propose: Slot,
}

impl AppState {
    pub fn new(config: NodeConfig) -> Result<Self> {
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
        }

        if config.cluster_token == config.client_token {
            bail!("cluster token and client token must be distinct");
        }
        if config.cluster_token.trim().is_empty() || config.client_token.trim().is_empty() {
            bail!("cluster token and client token must be non-empty");
        }

        Ok(Self {
            inner: Arc::new(Mutex::new(NodeState {
                recorder: Recorder::new(config.id),
                kv: KvState::default(),
                decided: BTreeMap::new(),
                applied_results: BTreeMap::new(),
                next_apply: 0,
                next_propose: 0,
            })),
            config: Arc::new(config),
            client_command_lock: Arc::new(Mutex::new(())),
            client: Client::builder()
                .timeout(Duration::from_secs(3))
                .build()
                .context("build HTTP client")?,
        })
    }

    pub fn router(self) -> Router {
        Router::new()
            .route("/health", get(health))
            .route("/record", post(record))
            .route("/command", post(command))
            .route("/apply", post(apply))
            .route("/stale/{key}", get(stale_get))
            .layer(TraceLayer::new_for_http())
            .with_state(self)
    }

    fn quorum(&self) -> usize {
        (self.config.peers.len() / 2) + 1
    }

    async fn record_local(&self, request: RecordRequest) -> RecordReply<Command> {
        let mut state = self.inner.lock().await;
        state
            .recorder
            .record(request.slot, request.step, request.proposal)
    }

    async fn apply_local(&self, request: ApplyRequest) -> CommandResult {
        let mut state = self.inner.lock().await;
        state.apply_decision(request.slot, request.command)
    }

    async fn propose_client_command(&self, command: Command) -> Result<ClientResponse> {
        let _command_guard = self.client_command_lock.lock().await;
        let mut attempts = 0;

        loop {
            attempts += 1;
            if attempts > 64 {
                bail!("could not place command after {attempts} slot attempts");
            }

            let slot = self.reserve_slot().await;
            let decision = self.propose_slot(slot, command.clone()).await?;
            let result = self
                .apply_and_broadcast(decision.slot, decision.value.clone())
                .await?;

            if decision.value == command {
                return Ok(ClientResponse {
                    slot: decision.slot,
                    decided: decision.value,
                    result,
                    fast_path: decision.fast_path,
                });
            }
        }
    }

    async fn reserve_slot(&self) -> Slot {
        let mut state = self.inner.lock().await;
        let slot = state.next_propose.max(state.next_apply);
        state.next_propose = slot + 1;
        slot
    }

    async fn propose_slot(&self, slot: Slot, value: Command) -> Result<NetworkDecision> {
        let mut step = FIRST_ROUND_STEP;
        let mut proposal = Proposal::new(HIGHEST_PRIORITY, self.config.id, value);

        while step <= STEP_LIMIT {
            let phase = step % 4;
            let replies = self.record_quorum(slot, step, &proposal).await?;

            if replies.iter().all(|reply| reply.step == step) {
                match phase {
                    0 => {
                        if let Some(fast_path) =
                            unanimous_first_with_priority(&replies, HIGHEST_PRIORITY)
                        {
                            return Ok(NetworkDecision {
                                slot,
                                value: fast_path.value,
                                step,
                                fast_path: true,
                            });
                        }
                        proposal = best_first(&replies)
                            .ok_or_else(|| anyhow!("missing phase-0 proposal at step {step}"))?;
                    }
                    1 => {}
                    2 => {
                        let best = best_prior(&replies).ok_or_else(|| {
                            anyhow!("missing phase-2 prior aggregate at step {step}")
                        })?;
                        if proposal == best {
                            return Ok(NetworkDecision {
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
                    }
                    _ => unreachable!("phase is step modulo 4"),
                }
                step += 1;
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
            } else {
                step += 1;
            }
        }

        bail!("step limit exceeded for slot {slot}");
    }

    async fn record_quorum(
        &self,
        slot: Slot,
        step: Step,
        proposal: &Proposal<Command>,
    ) -> Result<Vec<RecordReply<Command>>> {
        let mut replies = Vec::with_capacity(self.quorum());
        let mut seen_recorders = HashSet::with_capacity(self.quorum());
        let round = step / 4;
        let phase = step % 4;

        for peer in &self.config.peers {
            let mut peer_proposal = proposal.clone();
            if phase == 0 && (step > FIRST_ROUND_STEP || self.config.leader != Some(self.config.id))
            {
                peer_proposal.priority = deterministic_priority(round, self.config.id, peer.id);
            }

            let request = RecordRequest {
                slot,
                step,
                proposal: peer_proposal,
            };

            let reply = if peer.id == self.config.id {
                self.record_local(request).await
            } else {
                match self
                    .client
                    .post(format!("{}/record", peer.url))
                    .header("x-meerkat-cluster-token", &self.config.cluster_token)
                    .json(&request)
                    .send()
                    .await
                {
                    Ok(response) => match response.error_for_status() {
                        Ok(response) => match response.json::<RecordReply<Command>>().await {
                            Ok(reply) => reply,
                            Err(_) => continue,
                        },
                        Err(_) => continue,
                    },
                    Err(_) => continue,
                }
            };

            if reply.recorder != peer.id || !seen_recorders.insert(reply.recorder) {
                continue;
            }

            replies.push(reply);
            if replies.len() == self.quorum() {
                return Ok(replies);
            }
        }

        bail!(
            "not enough live recorders: got {}, need {}",
            replies.len(),
            self.quorum()
        );
    }

    async fn apply_and_broadcast(&self, slot: Slot, command: Command) -> Result<CommandResult> {
        let request = ApplyRequest { slot, command };
        let mut result = self.apply_local(request.clone()).await;

        for peer in self
            .config
            .peers
            .iter()
            .filter(|peer| peer.id != self.config.id)
        {
            let _ = self
                .client
                .post(format!("{}/apply", peer.url))
                .header("x-meerkat-cluster-token", &self.config.cluster_token)
                .json(&request)
                .send()
                .await
                .and_then(|response| response.error_for_status());
        }

        if matches!(result, CommandResult::Pending { .. }) {
            result = self.wait_for_applied_result(slot).await?;
        }

        Ok(result)
    }

    async fn wait_for_applied_result(&self, slot: Slot) -> Result<CommandResult> {
        for _ in 0..300 {
            {
                let state = self.inner.lock().await;
                if let Some(result) = state.applied_results.get(&slot) {
                    return Ok(result.clone());
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        bail!("timed out waiting for slot {slot} to apply");
    }
}

impl NodeState {
    fn apply_decision(&mut self, slot: Slot, command: Command) -> CommandResult {
        if let Some(result) = self.applied_results.get(&slot) {
            return result.clone();
        }

        if let Some(existing) = self.decided.get(&slot) {
            if existing != &command {
                return CommandResult::CompareAndSwap {
                    previous: None,
                    applied: false,
                };
            }
        }

        self.decided.insert(slot, command);
        let mut requested_result = None;

        while let Some(command) = self.decided.remove(&self.next_apply) {
            let applied_slot = self.next_apply;
            let result = self.kv.apply(command);
            self.applied_results.insert(applied_slot, result.clone());
            if applied_slot == slot {
                requested_result = Some(result);
            }
            self.next_apply += 1;
        }

        self.next_propose = self.next_propose.max(self.next_apply);
        requested_result.unwrap_or(CommandResult::Pending { slot })
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct NetworkDecision {
    slot: Slot,
    value: Command,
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

pub async fn serve(config: NodeConfig, bind: SocketAddr) -> Result<()> {
    let state = AppState::new(config)?;
    let listener = tokio::net::TcpListener::bind(bind)
        .await
        .with_context(|| format!("bind {bind}"))?;
    axum::serve(listener, state.router())
        .with_graceful_shutdown(shutdown_signal())
        .await
        .context("serve node")
}

pub async fn submit(node: &str, token: &str, command: Command) -> Result<ClientResponse> {
    let client = Client::new();
    Ok(client
        .post(format!("{}/command", node.trim_end_matches('/')))
        .header("x-meerkat-client-token", token)
        .json(&ClientCommand { command })
        .send()
        .await
        .context("submit command")?
        .error_for_status()
        .context("command status")?
        .json::<ClientResponse>()
        .await
        .context("decode command response")?)
}

pub async fn read_stale(node: &str, token: &str, key: &str) -> Result<Option<String>> {
    let client = Client::new();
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

async fn health(State(state): State<AppState>) -> Json<Health> {
    let inner = state.inner.lock().await;
    Json(Health {
        id: state.config.id,
        next_apply: inner.next_apply,
        next_propose: inner.next_propose,
    })
}

async fn record(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<RecordRequest>,
) -> Result<Json<RecordReply<Command>>, AppError> {
    ensure_cluster_token(&state, &headers)?;
    Ok(Json(state.record_local(request).await))
}

async fn command(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ClientCommand>,
) -> Result<Json<ClientResponse>, AppError> {
    ensure_client_token(&state, &headers)?;
    Ok(Json(state.propose_client_command(request.command).await?))
}

async fn apply(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ApplyRequest>,
) -> Result<Json<CommandResult>, AppError> {
    ensure_cluster_token(&state, &headers)?;
    Ok(Json(state.apply_local(request).await))
}

async fn stale_get(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(key): Path<String>,
) -> Result<Json<HashMap<&'static str, Option<String>>>, AppError> {
    ensure_client_token(&state, &headers)?;
    let inner = state.inner.lock().await;
    Ok(Json(HashMap::from([(
        "value",
        inner.kv.stale_value(&key).map(ToOwned::to_owned),
    )])))
}

#[derive(Debug)]
struct AppError(anyhow::Error);

impl IntoResponse for AppError {
    fn into_response(self) -> axum::response::Response {
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            self.0.to_string(),
        )
            .into_response()
    }
}

impl From<anyhow::Error> for AppError {
    fn from(error: anyhow::Error) -> Self {
        Self(error)
    }
}

fn best_first(replies: &[RecordReply<Command>]) -> Option<Proposal<Command>> {
    replies
        .iter()
        .filter_map(|reply| reply.first_current.clone())
        .max()
}

fn best_prior(replies: &[RecordReply<Command>]) -> Option<Proposal<Command>> {
    replies
        .iter()
        .filter_map(|reply| reply.aggregate_prior.clone())
        .max()
}

fn unanimous_first_with_priority(
    replies: &[RecordReply<Command>],
    priority: Priority,
) -> Option<Proposal<Command>> {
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

fn deterministic_priority(round: u64, proposer: NodeId, recorder: NodeId) -> Priority {
    let mut x = round
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        .wrapping_add(proposer.rotate_left(17))
        .wrapping_add(recorder.rotate_left(31));
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    1 + (x % (HIGHEST_PRIORITY - 1))
}

fn ensure_cluster_token(state: &AppState, headers: &HeaderMap) -> Result<()> {
    ensure_token(
        headers,
        "x-meerkat-cluster-token",
        state.config.cluster_token.as_str(),
    )
}

fn ensure_client_token(state: &AppState, headers: &HeaderMap) -> Result<()> {
    ensure_token(
        headers,
        "x-meerkat-client-token",
        state.config.client_token.as_str(),
    )
}

fn ensure_token(headers: &HeaderMap, name: &'static str, expected: &str) -> Result<()> {
    let token = headers.get(name).and_then(|value| value.to_str().ok());

    if token == Some(expected) {
        Ok(())
    } else {
        bail!("missing or invalid token")
    }
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_duplicate_peer_ids() {
        let result = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_token: "test".into(),
            client_token: "client".into(),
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
    fn rejects_empty_tokens() {
        let result = AppState::new(NodeConfig {
            id: 1,
            leader: Some(1),
            cluster_token: " ".into(),
            client_token: "client".into(),
            peers: vec![Peer {
                id: 1,
                url: "http://127.0.0.1:1".into(),
            }],
        });

        assert!(result.is_err());
    }

    #[test]
    fn apply_decision_returns_requested_slot_result_when_draining_buffered_slots() {
        let mut state = NodeState {
            recorder: Recorder::new(1),
            kv: KvState::default(),
            decided: BTreeMap::new(),
            applied_results: BTreeMap::new(),
            next_apply: 0,
            next_propose: 0,
        };

        let future = state.apply_decision(
            1,
            Command::Put {
                key: "a".into(),
                value: "future".into(),
            },
        );
        assert_eq!(future, CommandResult::Pending { slot: 1 });

        let requested = state.apply_decision(0, Command::Get { key: "a".into() });

        assert_eq!(requested, CommandResult::Value(None));
        assert_eq!(state.kv.stale_value("a"), Some("future"));
    }

    #[test]
    fn fast_path_requires_unanimous_max_priority_proposal() {
        let left = Proposal::new(
            HIGHEST_PRIORITY,
            1,
            Command::Put {
                key: "a".into(),
                value: "left".into(),
            },
        );
        let right = Proposal::new(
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
}
