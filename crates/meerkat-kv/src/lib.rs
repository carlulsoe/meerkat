use std::collections::HashMap;

use meerkat_log::ReplicatedLog;
use quepaxa_core::{NodeId, ProposeError};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Command {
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
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum CommandResult {
    Value(Option<String>),
    Written,
    CompareAndSwap {
        previous: Option<String>,
        applied: bool,
    },
    LeaseAcquired {
        epoch: u64,
    },
    LeaseConflict {
        holder: String,
        epoch: u64,
    },
    LeaseReleased,
    LeaseNotHeld,
    Pending {
        slot: u64,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Lease {
    pub holder: String,
    pub epoch: u64,
}

#[derive(Clone, Debug, Default)]
pub struct KvState {
    values: HashMap<String, String>,
    leases: HashMap<String, Lease>,
}

impl KvState {
    pub fn stale_value(&self, key: &str) -> Option<&str> {
        self.values.get(key).map(String::as_str)
    }

    pub fn apply(&mut self, command: Command) -> CommandResult {
        match command {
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
        }
    }
}

#[derive(Clone, Debug)]
pub struct KvStore {
    log: ReplicatedLog<Command>,
    state: KvState,
}

impl KvStore {
    pub fn new(recorders: impl IntoIterator<Item = NodeId>, leader: Option<NodeId>) -> Self {
        Self {
            log: ReplicatedLog::new(recorders, leader),
            state: KvState::default(),
        }
    }

    pub fn execute(
        &mut self,
        proposer: NodeId,
        command: Command,
    ) -> Result<CommandResult, ProposeError> {
        let decision = self.log.append(proposer, command)?;
        Ok(self.state.apply(decision.value.command))
    }

    pub fn stale_get(&self, key: &str) -> Option<&str> {
        self.state.values.get(key).map(String::as_str)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
