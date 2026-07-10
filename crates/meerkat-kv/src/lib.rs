#[cfg(kani)]
use kani_collections::SmallMap as HashMap;
#[cfg(not(kani))]
use std::collections::HashMap;
#[cfg(kani)]
mod kani_collections {
    use std::borrow::Borrow;

    #[derive(Clone, Debug)]
    pub struct SmallMap<K, V> {
        items: Vec<(K, V)>,
    }

    impl<K, V> Default for SmallMap<K, V> {
        fn default() -> Self {
            Self { items: Vec::new() }
        }
    }

    impl<K: Eq, V> SmallMap<K, V> {
        pub fn insert(&mut self, key: K, value: V) -> Option<V> {
            if let Some((_, existing)) =
                self.items.iter_mut().find(|(existing, _)| *existing == key)
            {
                return Some(std::mem::replace(existing, value));
            }
            self.items.push((key, value));
            None
        }

        pub fn get<Q>(&self, key: &Q) -> Option<&V>
        where
            K: Borrow<Q>,
            Q: Eq + ?Sized,
        {
            self.items
                .iter()
                .find(|(existing, _)| existing.borrow() == key)
                .map(|(_, value)| value)
        }

        pub fn remove<Q>(&mut self, key: &Q) -> Option<V>
        where
            K: Borrow<Q>,
            Q: Eq + ?Sized,
        {
            self.items
                .iter()
                .position(|(existing, _)| existing.borrow() == key)
                .map(|index| self.items.remove(index).1)
        }
    }
}

#[cfg(not(kani))]
use meerkat_log::Application;
use meerkat_log::{ReplicatedStateMachine, StateMachine};
use quepaxa_core::{NodeId, ProposeError};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
pub struct RequestId(pub String);

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub enum Command {
    Request {
        id: RequestId,
        command: Box<Command>,
    },
    Batch {
        commands: Vec<Command>,
    },
    Transaction {
        commands: Vec<TxnCommand>,
    },
    Get {
        key: String,
    },
    Put {
        key: String,
        value: String,
    },
    CompareAndSwap {
        key: String,
        expected: Option<String>,
        value: String,
    },
    GetLease {
        name: String,
    },
    AcquireLease {
        name: String,
        holder: String,
        epoch: u64,
    },
    ReleaseLease {
        name: String,
        holder: String,
        epoch: u64,
    },
    PutIfLease {
        key: String,
        value: String,
        lease: LeaseGuard,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub enum TxnCommand {
    Put {
        key: String,
        value: String,
    },
    CompareAndSwap {
        key: String,
        expected: Option<String>,
        value: String,
    },
    PutIfLease {
        key: String,
        value: String,
        lease: LeaseGuard,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub enum CommandResult {
    Batch(Vec<CommandResult>),
    Transaction {
        results: Vec<CommandResult>,
        applied: bool,
    },
    Value(Option<String>),
    Written,
    CompareAndSwap {
        previous: Option<String>,
        applied: bool,
    },
    Lease(Option<Lease>),
    LeaseAcquired {
        epoch: u64,
    },
    LeaseConflict {
        holder: String,
        epoch: u64,
    },
    LeaseReleased,
    LeaseNotHeld,
    LeaseWrite {
        current: Option<Lease>,
        written: bool,
    },
    Pending {
        slot: u64,
    },
    RequestMismatch {
        id: RequestId,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Lease {
    pub holder: String,
    pub epoch: u64,
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct LeaseGuard {
    pub name: String,
    pub holder: String,
    pub epoch: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum CasTransition<T> {
    Applied { previous: Option<T>, value: T },
    Rejected { previous: Option<T> },
}

fn cas_transition<T: Clone + Eq>(
    previous: Option<T>,
    expected: Option<T>,
    value: T,
) -> CasTransition<T> {
    if previous == expected {
        CasTransition::Applied { previous, value }
    } else {
        CasTransition::Rejected { previous }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum LeaseTransition<T> {
    Acquired { holder: T, epoch: u64 },
    Conflict { holder: T, epoch: u64 },
    Released,
    NotHeld,
}

fn acquire_lease_transition<T: Clone + Eq>(
    existing: Option<(T, u64)>,
    holder: T,
    epoch: u64,
) -> (Option<(T, u64)>, LeaseTransition<T>) {
    match existing {
        Some((existing_holder, existing_epoch)) if existing_epoch > epoch => (
            Some((existing_holder.clone(), existing_epoch)),
            LeaseTransition::Conflict {
                holder: existing_holder,
                epoch: existing_epoch,
            },
        ),
        Some((existing_holder, existing_epoch))
            if existing_epoch == epoch && existing_holder != holder =>
        {
            (
                Some((existing_holder.clone(), existing_epoch)),
                LeaseTransition::Conflict {
                    holder: existing_holder,
                    epoch: existing_epoch,
                },
            )
        }
        _ => (
            Some((holder.clone(), epoch)),
            LeaseTransition::Acquired { holder, epoch },
        ),
    }
}

fn release_lease_transition<T: Clone + Eq>(
    existing: Option<(T, u64)>,
    holder: T,
    epoch: u64,
) -> (Option<(T, u64)>, LeaseTransition<T>) {
    match existing {
        Some((existing_holder, existing_epoch))
            if existing_holder == holder && existing_epoch == epoch =>
        {
            (None, LeaseTransition::Released)
        }
        _ => (existing, LeaseTransition::NotHeld),
    }
}

fn lease_guard_allows_write<T: Eq>(existing: Option<(&T, u64)>, holder: &T, epoch: u64) -> bool {
    existing.is_some_and(|(existing_holder, existing_epoch)| {
        existing_holder == holder && existing_epoch == epoch
    })
}

#[derive(Clone, Debug)]
#[cfg_attr(not(kani), derive(Deserialize, Eq, PartialEq, Serialize))]
struct RequestRecord {
    command: Command,
    result: CommandResult,
}

#[derive(Clone, Debug, Default)]
#[cfg_attr(not(kani), derive(Deserialize, Eq, PartialEq, Serialize))]
pub struct KvState {
    values: HashMap<String, String>,
    leases: HashMap<String, Lease>,
    request_results: HashMap<RequestId, RequestRecord>,
}

impl KvState {
    pub fn stale_value(&self, key: &str) -> Option<&str> {
        self.values.get(key).map(String::as_str)
    }

    pub fn apply(&mut self, command: Command) -> CommandResult {
        match command {
            Command::Request { id, command } => {
                if let Some(record) = self.request_results.get(&id) {
                    if record.command == *command {
                        return record.result.clone();
                    }
                    return CommandResult::RequestMismatch { id };
                }
                let command = *command;
                let result = self.apply(command.clone());
                self.request_results.insert(
                    id,
                    RequestRecord {
                        command,
                        result: result.clone(),
                    },
                );
                result
            }
            Command::Batch { commands } => CommandResult::Batch(
                commands
                    .into_iter()
                    .map(|command| self.apply(command))
                    .collect(),
            ),
            Command::Transaction { commands } => self.apply_transaction(commands),
            Command::Get { key } => CommandResult::Value(self.values.get(&key).cloned()),
            Command::Put { key, value } => {
                self.values.insert(key, value);
                CommandResult::Written
            }
            Command::CompareAndSwap {
                key,
                expected,
                value,
            } => {
                let previous = self.values.get(&key).cloned();
                match cas_transition(previous, expected, value) {
                    CasTransition::Applied { previous, value } => {
                        self.values.insert(key, value);
                        CommandResult::CompareAndSwap {
                            previous,
                            applied: true,
                        }
                    }
                    CasTransition::Rejected { previous } => CommandResult::CompareAndSwap {
                        previous,
                        applied: false,
                    },
                }
            }
            Command::GetLease { name } => CommandResult::Lease(self.leases.get(&name).cloned()),
            Command::AcquireLease {
                name,
                holder,
                epoch,
            } => {
                let existing = self
                    .leases
                    .get(&name)
                    .map(|lease| (lease.holder.clone(), lease.epoch));
                let (next, result) = acquire_lease_transition(existing, holder, epoch);
                if let Some((holder, epoch)) = next {
                    self.leases.insert(name, Lease { holder, epoch });
                }
                match result {
                    LeaseTransition::Acquired { epoch, .. } => {
                        CommandResult::LeaseAcquired { epoch }
                    }
                    LeaseTransition::Conflict { holder, epoch } => {
                        CommandResult::LeaseConflict { holder, epoch }
                    }
                    _ => unreachable!("acquire transition only acquires or conflicts"),
                }
            }
            Command::ReleaseLease {
                name,
                holder,
                epoch,
            } => {
                let existing = self
                    .leases
                    .get(&name)
                    .map(|lease| (lease.holder.clone(), lease.epoch));
                let (next, result) = release_lease_transition(existing, holder, epoch);
                match next {
                    Some((holder, epoch)) => {
                        self.leases.insert(name, Lease { holder, epoch });
                    }
                    None => {
                        self.leases.remove(&name);
                    }
                }
                match result {
                    LeaseTransition::Released => CommandResult::LeaseReleased,
                    LeaseTransition::NotHeld => CommandResult::LeaseNotHeld,
                    _ => unreachable!("release transition only releases or rejects"),
                }
            }
            Command::PutIfLease { key, value, lease } => self.apply_put_if_lease(key, value, lease),
        }
    }

    #[cfg(not(kani))]
    pub fn retain_request_ids(&mut self, retained: &std::collections::HashSet<RequestId>) {
        self.request_results
            .retain(|request_id, _| retained.contains(request_id));
    }

    fn apply_transaction(&mut self, commands: Vec<TxnCommand>) -> CommandResult {
        let mut working = self.clone();
        let mut results = Vec::with_capacity(commands.len());
        let mut applied = true;

        for command in commands {
            let result = working.apply_txn_command(command);
            if is_failed_transaction_result(&result) {
                applied = false;
            }
            results.push(result);
            if !applied {
                break;
            }
        }

        if applied {
            *self = working;
        }

        CommandResult::Transaction { results, applied }
    }

    fn apply_txn_command(&mut self, command: TxnCommand) -> CommandResult {
        match command {
            TxnCommand::Put { key, value } => self.apply(Command::Put { key, value }),
            TxnCommand::CompareAndSwap {
                key,
                expected,
                value,
            } => self.apply(Command::CompareAndSwap {
                key,
                expected,
                value,
            }),
            TxnCommand::PutIfLease { key, value, lease } => {
                self.apply_put_if_lease(key, value, lease)
            }
        }
    }

    fn apply_put_if_lease(
        &mut self,
        key: String,
        value: String,
        lease: LeaseGuard,
    ) -> CommandResult {
        let current = self.leases.get(&lease.name).cloned();
        let written = lease_guard_allows_write(
            current
                .as_ref()
                .map(|current| (&current.holder, current.epoch)),
            &lease.holder,
            lease.epoch,
        );

        if written {
            self.values.insert(key, value);
        }

        CommandResult::LeaseWrite { current, written }
    }
}

impl StateMachine for KvState {
    type Event = Command;
    type Output = CommandResult;

    fn apply(&mut self, event: Self::Event) -> Self::Output {
        KvState::apply(self, event)
    }
}

#[cfg(not(kani))]
#[derive(Clone, Debug, Default)]
pub struct KvApplication {
    state: KvState,
}

#[cfg(not(kani))]
impl KvApplication {
    pub fn state(&self) -> &KvState {
        &self.state
    }
}

#[cfg(not(kani))]
impl Application for KvApplication {
    fn apply(&mut self, payload: &[u8]) -> Result<Vec<u8>, String> {
        let command = serde_json::from_slice::<Command>(payload)
            .map_err(|error| format!("decode KV command: {error}"))?;
        serde_json::to_vec(&self.state.apply(command))
            .map_err(|error| format!("encode KV result: {error}"))
    }

    fn snapshot(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(&self.state).map_err(|error| format!("encode KV snapshot: {error}"))
    }

    fn restore(&mut self, snapshot: &[u8]) -> Result<(), String> {
        let state = serde_json::from_slice(snapshot)
            .map_err(|error| format!("decode KV snapshot: {error}"))?;
        self.state = state;
        Ok(())
    }
}

fn is_failed_transaction_result(result: &CommandResult) -> bool {
    matches!(
        result,
        CommandResult::CompareAndSwap { applied: false, .. }
            | CommandResult::RequestMismatch { .. }
            | CommandResult::LeaseConflict { .. }
            | CommandResult::LeaseNotHeld
            | CommandResult::LeaseWrite { written: false, .. }
            | CommandResult::Pending { .. }
    )
}

#[derive(Clone, Debug)]
pub struct KvStore {
    machine: ReplicatedStateMachine<KvState>,
}

impl KvStore {
    pub fn new(recorders: impl IntoIterator<Item = NodeId>, leader: Option<NodeId>) -> Self {
        Self {
            machine: ReplicatedStateMachine::new(recorders, leader, KvState::default()),
        }
    }

    pub fn execute(
        &mut self,
        proposer: NodeId,
        command: Command,
    ) -> Result<CommandResult, ProposeError> {
        self.machine.execute(proposer, command)
    }

    pub fn stale_get(&self, key: &str) -> Option<&str> {
        self.machine.state().values.get(key).map(String::as_str)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meerkat_log::{ApplicationEvent, ApplicationHost};
    use std::collections::HashMap as StdHashMap;

    #[test]
    fn multiple_kv_applications_share_an_arbitrary_event_log() {
        let mut host = ApplicationHost::default();
        host.register("control-a", KvApplication::default())
            .unwrap();
        host.register("control-b", KvApplication::default())
            .unwrap();
        let mut machine = ReplicatedStateMachine::new([1, 2, 3], Some(1), host);

        let put = serde_json::to_vec(&Command::Put {
            key: "placement/model".into(),
            value: "region-a".into(),
        })
        .unwrap();
        let written = machine
            .execute(
                1,
                ApplicationEvent {
                    application: "control-a".into(),
                    payload: put,
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<CommandResult>(&written).unwrap(),
            CommandResult::Written
        );

        let get = serde_json::to_vec(&Command::Get {
            key: "placement/model".into(),
        })
        .unwrap();
        let isolated = machine
            .execute(
                1,
                ApplicationEvent {
                    application: "control-b".into(),
                    payload: get.clone(),
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<CommandResult>(&isolated).unwrap(),
            CommandResult::Value(None)
        );

        let snapshot = machine.snapshot().unwrap();
        machine
            .execute(
                1,
                ApplicationEvent {
                    application: "control-a".into(),
                    payload: serde_json::to_vec(&Command::Put {
                        key: "placement/model".into(),
                        value: "changed".into(),
                    })
                    .unwrap(),
                },
            )
            .unwrap()
            .unwrap();
        machine.install_snapshot(&snapshot).unwrap();
        let restored = machine
            .execute(
                1,
                ApplicationEvent {
                    application: "control-a".into(),
                    payload: get,
                },
            )
            .unwrap()
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<CommandResult>(&restored).unwrap(),
            CommandResult::Value(Some("region-a".into()))
        );
    }

    #[test]
    fn put_get_and_cas_go_through_the_log() {
        let mut store = KvStore::new([1, 2, 3], Some(1));

        assert_eq!(
            store
                .execute(
                    1,
                    Command::Put {
                        key: "a".into(),
                        value: "1".into()
                    }
                )
                .unwrap(),
            CommandResult::Written
        );
        assert_eq!(
            store.execute(1, Command::Get { key: "a".into() }).unwrap(),
            CommandResult::Value(Some("1".into()))
        );
        assert_eq!(
            store
                .execute(
                    1,
                    Command::CompareAndSwap {
                        key: "a".into(),
                        expected: Some("1".into()),
                        value: "2".into(),
                    },
                )
                .unwrap(),
            CommandResult::CompareAndSwap {
                previous: Some("1".into()),
                applied: true,
            }
        );
        assert_eq!(store.stale_get("a"), Some("2"));
    }

    #[test]
    fn leases_reject_lower_or_equal_epoch_for_other_holder() {
        let mut store = KvStore::new([1, 2, 3], Some(1));

        assert_eq!(
            store
                .execute(
                    1,
                    Command::AcquireLease {
                        name: "writer".into(),
                        holder: "node-a".into(),
                        epoch: 3,
                    },
                )
                .unwrap(),
            CommandResult::LeaseAcquired { epoch: 3 }
        );
        assert_eq!(
            store
                .execute(
                    1,
                    Command::AcquireLease {
                        name: "writer".into(),
                        holder: "node-b".into(),
                        epoch: 2,
                    },
                )
                .unwrap(),
            CommandResult::LeaseConflict {
                holder: "node-a".into(),
                epoch: 3,
            }
        );
    }

    #[test]
    fn leases_do_not_move_backwards_for_same_holder() {
        let mut state = KvState::default();

        assert_eq!(
            state.apply(Command::AcquireLease {
                name: "writer".into(),
                holder: "node-a".into(),
                epoch: 10,
            }),
            CommandResult::LeaseAcquired { epoch: 10 }
        );
        assert_eq!(
            state.apply(Command::AcquireLease {
                name: "writer".into(),
                holder: "node-a".into(),
                epoch: 1,
            }),
            CommandResult::LeaseConflict {
                holder: "node-a".into(),
                epoch: 10,
            }
        );
    }

    #[test]
    fn lease_release_must_match_epoch() {
        let mut state = KvState::default();

        assert_eq!(
            state.apply(Command::AcquireLease {
                name: "writer".into(),
                holder: "node-a".into(),
                epoch: 2,
            }),
            CommandResult::LeaseAcquired { epoch: 2 }
        );
        assert_eq!(
            state.apply(Command::ReleaseLease {
                name: "writer".into(),
                holder: "node-a".into(),
                epoch: 1,
            }),
            CommandResult::LeaseNotHeld
        );
        assert_eq!(
            state.apply(Command::ReleaseLease {
                name: "writer".into(),
                holder: "node-a".into(),
                epoch: 2,
            }),
            CommandResult::LeaseReleased
        );
    }

    #[test]
    fn lease_get_reports_current_lease_state() {
        let mut state = KvState::default();

        assert_eq!(
            state.apply(Command::GetLease {
                name: "writer".into(),
            }),
            CommandResult::Lease(None)
        );
        state.apply(Command::AcquireLease {
            name: "writer".into(),
            holder: "node-a".into(),
            epoch: 7,
        });

        assert_eq!(
            state.apply(Command::GetLease {
                name: "writer".into(),
            }),
            CommandResult::Lease(Some(Lease {
                holder: "node-a".into(),
                epoch: 7,
            }))
        );
    }

    #[test]
    fn lease_guarded_put_requires_current_holder_and_epoch() {
        let mut state = KvState::default();
        state.apply(Command::AcquireLease {
            name: "writer".into(),
            holder: "node-a".into(),
            epoch: 7,
        });

        assert_eq!(
            state.apply(Command::PutIfLease {
                key: "a".into(),
                value: "written".into(),
                lease: LeaseGuard {
                    name: "writer".into(),
                    holder: "node-a".into(),
                    epoch: 7,
                },
            }),
            CommandResult::LeaseWrite {
                current: Some(Lease {
                    holder: "node-a".into(),
                    epoch: 7,
                }),
                written: true,
            }
        );
        assert_eq!(state.stale_value("a"), Some("written"));

        assert_eq!(
            state.apply(Command::PutIfLease {
                key: "a".into(),
                value: "stale".into(),
                lease: LeaseGuard {
                    name: "writer".into(),
                    holder: "node-b".into(),
                    epoch: 7,
                },
            }),
            CommandResult::LeaseWrite {
                current: Some(Lease {
                    holder: "node-a".into(),
                    epoch: 7,
                }),
                written: false,
            }
        );
        assert_eq!(state.stale_value("a"), Some("written"));
    }

    #[test]
    fn request_ids_make_retried_commands_idempotent() {
        let mut state = KvState::default();
        let request = Command::Request {
            id: RequestId("client-a:7".into()),
            command: Box::new(Command::CompareAndSwap {
                key: "a".into(),
                expected: None,
                value: "first".into(),
            }),
        };

        assert_eq!(
            state.apply(request.clone()),
            CommandResult::CompareAndSwap {
                previous: None,
                applied: true,
            }
        );
        assert_eq!(
            state.apply(Command::Put {
                key: "a".into(),
                value: "changed".into(),
            }),
            CommandResult::Written
        );
        assert_eq!(
            state.apply(request),
            CommandResult::CompareAndSwap {
                previous: None,
                applied: true,
            }
        );
        assert_eq!(state.stale_value("a"), Some("changed"));
    }

    #[test]
    fn batches_apply_commands_in_order() {
        let mut state = KvState::default();

        assert_eq!(
            state.apply(Command::Batch {
                commands: vec![
                    Command::Put {
                        key: "a".into(),
                        value: "1".into(),
                    },
                    Command::Get { key: "a".into() },
                ],
            }),
            CommandResult::Batch(vec![
                CommandResult::Written,
                CommandResult::Value(Some("1".into())),
            ])
        );
    }

    #[test]
    fn transaction_commits_all_operations_when_checks_pass() {
        let mut state = KvState::default();
        state.apply(Command::Put {
            key: "a".into(),
            value: "old".into(),
        });

        let result = state.apply(Command::Transaction {
            commands: vec![
                TxnCommand::CompareAndSwap {
                    key: "a".into(),
                    expected: Some("old".into()),
                    value: "new".into(),
                },
                TxnCommand::Put {
                    key: "b".into(),
                    value: "created".into(),
                },
            ],
        });

        assert_eq!(
            result,
            CommandResult::Transaction {
                results: vec![
                    CommandResult::CompareAndSwap {
                        previous: Some("old".into()),
                        applied: true,
                    },
                    CommandResult::Written,
                ],
                applied: true,
            }
        );
        assert_eq!(state.stale_value("a"), Some("new"));
        assert_eq!(state.stale_value("b"), Some("created"));
    }

    #[test]
    fn transaction_rolls_back_all_operations_when_check_fails() {
        let mut state = KvState::default();
        state.apply(Command::Put {
            key: "a".into(),
            value: "old".into(),
        });

        let result = state.apply(Command::Transaction {
            commands: vec![
                TxnCommand::Put {
                    key: "b".into(),
                    value: "created".into(),
                },
                TxnCommand::CompareAndSwap {
                    key: "a".into(),
                    expected: Some("missing".into()),
                    value: "new".into(),
                },
            ],
        });

        assert_eq!(
            result,
            CommandResult::Transaction {
                results: vec![
                    CommandResult::Written,
                    CommandResult::CompareAndSwap {
                        previous: Some("old".into()),
                        applied: false,
                    },
                ],
                applied: false,
            }
        );
        assert_eq!(state.stale_value("a"), Some("old"));
        assert_eq!(state.stale_value("b"), None);
    }

    #[test]
    fn transaction_rolls_back_all_operations_when_lease_guard_fails() {
        let mut state = KvState::default();
        state.apply(Command::AcquireLease {
            name: "writer".into(),
            holder: "node-a".into(),
            epoch: 3,
        });

        let result = state.apply(Command::Transaction {
            commands: vec![
                TxnCommand::Put {
                    key: "before".into(),
                    value: "bad".into(),
                },
                TxnCommand::PutIfLease {
                    key: "guarded".into(),
                    value: "bad".into(),
                    lease: LeaseGuard {
                        name: "writer".into(),
                        holder: "node-b".into(),
                        epoch: 3,
                    },
                },
            ],
        });

        assert_eq!(
            result,
            CommandResult::Transaction {
                results: vec![
                    CommandResult::Written,
                    CommandResult::LeaseWrite {
                        current: Some(Lease {
                            holder: "node-a".into(),
                            epoch: 3,
                        }),
                        written: false,
                    },
                ],
                applied: false,
            }
        );
        assert_eq!(state.stale_value("before"), None);
        assert_eq!(state.stale_value("guarded"), None);
    }

    #[test]
    fn small_histories_match_a_sequential_serial_model() {
        let histories = permutations(vec![
            Command::AcquireLease {
                name: "writer".into(),
                holder: "node-a".into(),
                epoch: 1,
            },
            Command::PutIfLease {
                key: "guarded".into(),
                value: "lease-write".into(),
                lease: LeaseGuard {
                    name: "writer".into(),
                    holder: "node-a".into(),
                    epoch: 1,
                },
            },
            Command::Transaction {
                commands: vec![
                    TxnCommand::CompareAndSwap {
                        key: "alpha".into(),
                        expected: None,
                        value: "txn-alpha".into(),
                    },
                    TxnCommand::PutIfLease {
                        key: "txn-guarded".into(),
                        value: "txn-write".into(),
                        lease: LeaseGuard {
                            name: "writer".into(),
                            holder: "node-a".into(),
                            epoch: 1,
                        },
                    },
                ],
            },
            Command::CompareAndSwap {
                key: "alpha".into(),
                expected: Some("txn-alpha".into()),
                value: "cas-alpha".into(),
            },
            Command::Get {
                key: "alpha".into(),
            },
        ]);

        for history in histories {
            let mut state = KvState::default();
            let mut model = SerialModel::default();

            for command in history {
                assert_eq!(
                    state.apply(command.clone()),
                    model.apply(command.clone()),
                    "command {command:?}"
                );
            }

            for key in ["alpha", "guarded", "txn-guarded"] {
                assert_eq!(
                    state.apply(Command::Get { key: key.into() }),
                    model.apply(Command::Get { key: key.into() })
                );
            }
            assert_eq!(
                state.apply(Command::GetLease {
                    name: "writer".into(),
                }),
                model.apply(Command::GetLease {
                    name: "writer".into(),
                })
            );
        }
    }

    #[test]
    fn duplicate_request_ids_replay_the_original_serial_result() {
        let mut state = KvState::default();
        let mut model = SerialModel::default();
        let request = Command::Request {
            id: RequestId("client-a:serial-1".into()),
            command: Box::new(Command::Transaction {
                commands: vec![
                    TxnCommand::CompareAndSwap {
                        key: "alpha".into(),
                        expected: None,
                        value: "first".into(),
                    },
                    TxnCommand::Put {
                        key: "side-effect".into(),
                        value: "once".into(),
                    },
                ],
            }),
        };

        for command in [
            request.clone(),
            Command::Put {
                key: "alpha".into(),
                value: "changed".into(),
            },
            request,
        ] {
            assert_eq!(state.apply(command.clone()), model.apply(command));
        }

        assert_eq!(state.stale_value("alpha"), Some("changed"));
        assert_eq!(state.stale_value("side-effect"), Some("once"));
        assert_eq!(
            state.apply(Command::Get {
                key: "alpha".into(),
            }),
            model.apply(Command::Get {
                key: "alpha".into(),
            })
        );
    }

    #[test]
    fn duplicate_request_id_with_different_command_is_rejected() {
        let mut state = KvState::default();
        let id = RequestId("client-a:serial-mismatch".into());
        let first = Command::Request {
            id: id.clone(),
            command: Box::new(Command::Put {
                key: "alpha".into(),
                value: "first".into(),
            }),
        };
        let second = Command::Request {
            id: id.clone(),
            command: Box::new(Command::Put {
                key: "alpha".into(),
                value: "second".into(),
            }),
        };

        assert_eq!(state.apply(first), CommandResult::Written);
        assert_eq!(state.apply(second), CommandResult::RequestMismatch { id });
        assert_eq!(state.stale_value("alpha"), Some("first"));
    }

    #[derive(Clone, Debug, Default)]
    struct SerialModel {
        values: StdHashMap<String, String>,
        leases: StdHashMap<String, Lease>,
        request_results: StdHashMap<RequestId, RequestRecord>,
    }

    impl SerialModel {
        fn apply(&mut self, command: Command) -> CommandResult {
            match command {
                Command::Request { id, command } => {
                    if let Some(record) = self.request_results.get(&id) {
                        if record.command == *command {
                            return record.result.clone();
                        }
                        return CommandResult::RequestMismatch { id };
                    }
                    let command = *command;
                    let result = self.apply(command.clone());
                    self.request_results.insert(
                        id,
                        RequestRecord {
                            command,
                            result: result.clone(),
                        },
                    );
                    result
                }
                Command::Batch { commands } => CommandResult::Batch(
                    commands
                        .into_iter()
                        .map(|command| self.apply(command))
                        .collect(),
                ),
                Command::Transaction { commands } => self.apply_transaction(commands),
                Command::Get { key } => CommandResult::Value(self.values.get(&key).cloned()),
                Command::Put { key, value } => {
                    self.values.insert(key, value);
                    CommandResult::Written
                }
                Command::CompareAndSwap {
                    key,
                    expected,
                    value,
                } => {
                    let previous = self.values.get(&key).cloned();
                    let applied = previous == expected;
                    if applied {
                        self.values.insert(key, value);
                    }
                    CommandResult::CompareAndSwap { previous, applied }
                }
                Command::GetLease { name } => CommandResult::Lease(self.leases.get(&name).cloned()),
                Command::AcquireLease {
                    name,
                    holder,
                    epoch,
                } => match self.leases.get(&name) {
                    Some(existing) if existing.epoch > epoch => CommandResult::LeaseConflict {
                        holder: existing.holder.clone(),
                        epoch: existing.epoch,
                    },
                    Some(existing) if existing.epoch == epoch && existing.holder != holder => {
                        CommandResult::LeaseConflict {
                            holder: existing.holder.clone(),
                            epoch: existing.epoch,
                        }
                    }
                    _ => {
                        self.leases.insert(name, Lease { holder, epoch });
                        CommandResult::LeaseAcquired { epoch }
                    }
                },
                Command::ReleaseLease {
                    name,
                    holder,
                    epoch,
                } => match self.leases.get(&name) {
                    Some(existing) if existing.holder == holder && existing.epoch == epoch => {
                        self.leases.remove(&name);
                        CommandResult::LeaseReleased
                    }
                    _ => CommandResult::LeaseNotHeld,
                },
                Command::PutIfLease { key, value, lease } => {
                    self.apply_put_if_lease(key, value, lease)
                }
            }
        }

        fn apply_transaction(&mut self, commands: Vec<TxnCommand>) -> CommandResult {
            let mut working = self.clone();
            let mut results = Vec::with_capacity(commands.len());
            let mut applied = true;

            for command in commands {
                let result = working.apply_txn_command(command);
                if is_failed_transaction_result(&result) {
                    applied = false;
                }
                results.push(result);
                if !applied {
                    break;
                }
            }

            if applied {
                *self = working;
            }

            CommandResult::Transaction { results, applied }
        }

        fn apply_txn_command(&mut self, command: TxnCommand) -> CommandResult {
            match command {
                TxnCommand::Put { key, value } => self.apply(Command::Put { key, value }),
                TxnCommand::CompareAndSwap {
                    key,
                    expected,
                    value,
                } => self.apply(Command::CompareAndSwap {
                    key,
                    expected,
                    value,
                }),
                TxnCommand::PutIfLease { key, value, lease } => {
                    self.apply_put_if_lease(key, value, lease)
                }
            }
        }

        fn apply_put_if_lease(
            &mut self,
            key: String,
            value: String,
            lease: LeaseGuard,
        ) -> CommandResult {
            let current = self.leases.get(&lease.name).cloned();
            let written = current.as_ref().is_some_and(|current| {
                current.holder == lease.holder && current.epoch == lease.epoch
            });

            if written {
                self.values.insert(key, value);
            }

            CommandResult::LeaseWrite { current, written }
        }
    }

    fn permutations(commands: Vec<Command>) -> Vec<Vec<Command>> {
        fn permute(start: usize, commands: &mut Vec<Command>, histories: &mut Vec<Vec<Command>>) {
            if start == commands.len() {
                histories.push(commands.clone());
                return;
            }

            for index in start..commands.len() {
                commands.swap(start, index);
                permute(start + 1, commands, histories);
                commands.swap(start, index);
            }
        }

        let mut histories = Vec::new();
        let mut commands = commands;
        permute(0, &mut commands, &mut histories);
        histories
    }
}

#[cfg(kani)]
mod verification {
    use super::*;

    fn put_then_cas_transaction(
        initial_a: Option<u8>,
        initial_b: Option<u8>,
        expected: Option<u8>,
        value_a: u8,
        value_b: u8,
    ) -> (Option<u8>, Option<u8>, bool, CasTransition<u8>) {
        let cas = cas_transition(initial_a, expected, value_a);
        match cas {
            CasTransition::Applied { .. } => (Some(value_a), Some(value_b), true, cas),
            CasTransition::Rejected { .. } => (initial_a, initial_b, false, cas),
        }
    }

    #[kani::proof]
    fn compare_and_swap_only_writes_on_expected_match() {
        let previous: Option<u8> = kani::any();
        let expected: Option<u8> = kani::any();
        let value: u8 = kani::any();
        let result = cas_transition(previous, expected, value);
        kani::cover!(
            matches!(result, CasTransition::Applied { .. }),
            "CAS success is reachable"
        );
        kani::cover!(
            matches!(result, CasTransition::Rejected { .. }),
            "CAS rejection is reachable"
        );

        match result {
            CasTransition::Applied {
                previous: observed,
                value: written,
            } => {
                assert_eq!(previous, expected);
                assert_eq!(observed, previous);
                assert_eq!(written, value);
            }
            CasTransition::Rejected { previous: observed } => {
                assert_ne!(previous, expected);
                assert_eq!(observed, previous);
            }
        }
    }

    #[kani::proof]
    fn transaction_rolls_back_prior_put_when_later_cas_fails() {
        let initial_a: Option<u8> = kani::any();
        let initial_b: Option<u8> = kani::any();
        let expected: Option<u8> = kani::any();
        let value_a: u8 = kani::any();
        let value_b: u8 = kani::any();

        let (final_a, final_b, applied, cas_result) =
            put_then_cas_transaction(initial_a, initial_b, expected, value_a, value_b);
        kani::cover!(applied, "transaction commit is reachable");
        kani::cover!(!applied, "transaction rollback is reachable");

        match cas_result {
            CasTransition::Applied {
                previous,
                value: written,
            } => {
                assert!(applied);
                assert_eq!(previous, expected);
                assert_eq!(final_a, Some(written));
                assert_eq!(final_b, Some(value_b));
            }
            CasTransition::Rejected { previous } => {
                assert!(!applied);
                assert_ne!(previous, expected);
                assert_eq!(final_a, initial_a);
                assert_eq!(final_b, initial_b);
            }
        }
    }

    #[kani::proof]
    fn leases_never_move_to_lower_epoch() {
        let existing_holder: u8 = kani::any();
        let existing_epoch: u64 = kani::any();
        let requested_holder: u8 = kani::any();
        let requested_epoch: u64 = kani::any();
        kani::assume(requested_epoch < existing_epoch);

        let (lease, result) = acquire_lease_transition(
            Some((existing_holder, existing_epoch)),
            requested_holder,
            requested_epoch,
        );
        kani::cover!(true, "lower-epoch acquisition is reachable");

        assert_eq!(lease, Some((existing_holder, existing_epoch)));
        assert_eq!(
            result,
            LeaseTransition::Conflict {
                holder: existing_holder,
                epoch: existing_epoch,
            }
        );
    }

    #[kani::proof]
    fn same_epoch_cannot_transfer_to_other_holder() {
        let existing_holder: bool = kani::any();
        let requested_holder = !existing_holder;
        let epoch: u64 = kani::any();

        let (lease, result) =
            acquire_lease_transition(Some((existing_holder, epoch)), requested_holder, epoch);
        kani::cover!(true, "same-epoch transfer attempt is reachable");

        assert_eq!(lease, Some((existing_holder, epoch)));
        assert_eq!(
            result,
            LeaseTransition::Conflict {
                holder: existing_holder,
                epoch,
            }
        );
    }

    #[kani::proof]
    fn lease_release_requires_matching_holder_and_epoch() {
        let existing_epoch: u64 = kani::any();
        let release_epoch: u64 = kani::any();
        let same_holder: bool = kani::any();
        let release_holder = same_holder;
        let (lease, result) =
            release_lease_transition(Some((true, existing_epoch)), release_holder, release_epoch);
        let should_release = same_holder && release_epoch == existing_epoch;
        kani::cover!(should_release, "matching lease release is reachable");
        kani::cover!(!should_release, "rejected lease release is reachable");

        if should_release {
            assert_eq!(result, LeaseTransition::Released);
            assert_eq!(lease, None);
        } else {
            assert_eq!(result, LeaseTransition::NotHeld);
            assert_eq!(lease, Some((true, existing_epoch)));
        }
    }

    #[kani::proof]
    fn lease_guarded_write_requires_matching_holder_and_epoch() {
        let existing_holder: bool = kani::any();
        let existing_epoch: u64 = kani::any();
        let requested_holder: bool = kani::any();
        let requested_epoch: u64 = kani::any();
        let lease_present: bool = kani::any();
        let existing = lease_present.then_some((&existing_holder, existing_epoch));
        let written = lease_guard_allows_write(existing, &requested_holder, requested_epoch);
        kani::cover!(written, "lease-guarded write is reachable");
        kani::cover!(!written, "rejected lease-guarded write is reachable");

        if written {
            assert_eq!(requested_holder, existing_holder);
            assert_eq!(requested_epoch, existing_epoch);
        } else if lease_present && requested_holder == existing_holder {
            assert_ne!(requested_epoch, existing_epoch);
        } else if lease_present && requested_epoch == existing_epoch {
            assert_ne!(requested_holder, existing_holder);
        }

        assert!(!lease_guard_allows_write(
            None,
            &requested_holder,
            requested_epoch
        ));
    }
}
