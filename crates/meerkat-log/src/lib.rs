use std::collections::BTreeMap;
use std::fmt;

use quepaxa_core::{
    Cluster, Decision, NodeId, ProposeError, ProposerConfig, RandomPriorities, Slot,
};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub struct LogEntry<C> {
    pub command: C,
}

#[derive(Clone, Debug)]
pub struct ReplicatedLog<C> {
    cluster: Cluster<LogEntry<C>>,
    next_slot: Slot,
    leader: Option<NodeId>,
}

impl<C: Clone + std::fmt::Debug + Ord> ReplicatedLog<C> {
    pub fn new(recorders: impl IntoIterator<Item = NodeId>, leader: Option<NodeId>) -> Self {
        Self {
            cluster: Cluster::new(recorders),
            next_slot: 0,
            leader,
        }
    }

    pub fn append(
        &mut self,
        proposer: NodeId,
        command: C,
    ) -> Result<Decision<LogEntry<C>>, ProposeError> {
        let slot = self.next_slot;
        let entry = LogEntry { command };
        let mut priorities = RandomPriorities::new();
        let decision = self.cluster.propose(
            slot,
            entry,
            ProposerConfig::new(proposer, self.leader),
            &mut priorities,
        )?;
        self.next_slot = slot + 1;
        Ok(decision)
    }

    pub fn crash_recorder(&mut self, id: NodeId) {
        self.cluster.crash(id);
    }

    pub fn recover_recorder(&mut self, id: NodeId) {
        self.cluster.recover(id);
    }
}

pub trait StateMachine {
    type Event: Clone + fmt::Debug + Ord;
    type Output;

    fn apply(&mut self, event: Self::Event) -> Self::Output;
}

pub trait SnapshotStateMachine: StateMachine {
    type Snapshot;
    type SnapshotError;

    fn snapshot(&self) -> Result<Self::Snapshot, Self::SnapshotError>;
    fn install_snapshot(&mut self, snapshot: &Self::Snapshot) -> Result<(), Self::SnapshotError>;
}

#[derive(Clone, Debug)]
pub struct ReplicatedStateMachine<S: StateMachine> {
    log: ReplicatedLog<S::Event>,
    state: S,
}

impl<S: StateMachine> ReplicatedStateMachine<S> {
    pub fn new(
        recorders: impl IntoIterator<Item = NodeId>,
        leader: Option<NodeId>,
        state: S,
    ) -> Self {
        Self {
            log: ReplicatedLog::new(recorders, leader),
            state,
        }
    }

    pub fn execute(
        &mut self,
        proposer: NodeId,
        event: S::Event,
    ) -> Result<S::Output, ProposeError> {
        let decision = self.log.append(proposer, event)?;
        Ok(self.state.apply(decision.value.command))
    }

    pub fn state(&self) -> &S {
        &self.state
    }
}

impl<S: SnapshotStateMachine> ReplicatedStateMachine<S> {
    pub fn snapshot(&self) -> Result<S::Snapshot, S::SnapshotError> {
        self.state.snapshot()
    }

    pub fn install_snapshot(&mut self, snapshot: &S::Snapshot) -> Result<(), S::SnapshotError> {
        self.state.install_snapshot(snapshot)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct ApplicationEvent {
    pub application: String,
    pub payload: Vec<u8>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ApplicationSnapshot {
    pub applications: BTreeMap<String, Vec<u8>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ApplicationHostError {
    InvalidApplicationName,
    DuplicateApplication(String),
    UnknownApplication(String),
    Application {
        application: String,
        message: String,
    },
    SnapshotApplicationsMismatch,
}

impl fmt::Display for ApplicationHostError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidApplicationName => write!(formatter, "application name must be non-empty"),
            Self::DuplicateApplication(application) => {
                write!(formatter, "application {application} is already registered")
            }
            Self::UnknownApplication(application) => {
                write!(formatter, "application {application} is not registered")
            }
            Self::Application {
                application,
                message,
            } => write!(formatter, "application {application}: {message}"),
            Self::SnapshotApplicationsMismatch => {
                write!(
                    formatter,
                    "snapshot application set does not match the host"
                )
            }
        }
    }
}

impl std::error::Error for ApplicationHostError {}

pub trait Application: ApplicationClone + fmt::Debug + Send + Sync {
    fn apply(&mut self, payload: &[u8]) -> Result<Vec<u8>, String>;
    fn snapshot(&self) -> Result<Vec<u8>, String>;
    fn restore(&mut self, snapshot: &[u8]) -> Result<(), String>;
}

pub trait ApplicationClone {
    fn clone_box(&self) -> Box<dyn Application>;
}

impl<T> ApplicationClone for T
where
    T: Application + Clone + 'static,
{
    fn clone_box(&self) -> Box<dyn Application> {
        Box::new(self.clone())
    }
}

impl Clone for Box<dyn Application> {
    fn clone(&self) -> Self {
        self.clone_box()
    }
}

#[derive(Clone, Debug, Default)]
pub struct ApplicationHost {
    applications: BTreeMap<String, Box<dyn Application>>,
}

impl ApplicationHost {
    pub fn register(
        &mut self,
        name: impl Into<String>,
        application: impl Application + Clone + 'static,
    ) -> Result<(), ApplicationHostError> {
        let name = name.into();
        if name.trim().is_empty() {
            return Err(ApplicationHostError::InvalidApplicationName);
        }
        if self.applications.contains_key(&name) {
            return Err(ApplicationHostError::DuplicateApplication(name));
        }
        self.applications.insert(name, Box::new(application));
        Ok(())
    }

    pub fn snapshot(&self) -> Result<ApplicationSnapshot, ApplicationHostError> {
        let applications = self
            .applications
            .iter()
            .map(|(name, application)| {
                application
                    .snapshot()
                    .map(|snapshot| (name.clone(), snapshot))
                    .map_err(|message| ApplicationHostError::Application {
                        application: name.clone(),
                        message,
                    })
            })
            .collect::<Result<_, _>>()?;
        Ok(ApplicationSnapshot { applications })
    }

    pub fn restore(&mut self, snapshot: &ApplicationSnapshot) -> Result<(), ApplicationHostError> {
        if self.applications.keys().ne(snapshot.applications.keys()) {
            return Err(ApplicationHostError::SnapshotApplicationsMismatch);
        }
        let mut candidate = self.clone();
        for (name, payload) in &snapshot.applications {
            candidate
                .applications
                .get_mut(name)
                .expect("validated application set")
                .restore(payload)
                .map_err(|message| ApplicationHostError::Application {
                    application: name.clone(),
                    message,
                })?;
        }
        *self = candidate;
        Ok(())
    }
}

impl StateMachine for ApplicationHost {
    type Event = ApplicationEvent;
    type Output = Result<Vec<u8>, ApplicationHostError>;

    fn apply(&mut self, event: Self::Event) -> Self::Output {
        let mut application = self
            .applications
            .get(&event.application)
            .ok_or_else(|| ApplicationHostError::UnknownApplication(event.application.clone()))?
            .clone();
        let output = application.apply(&event.payload).map_err(|message| {
            ApplicationHostError::Application {
                application: event.application.clone(),
                message,
            }
        })?;
        self.applications.insert(event.application, application);
        Ok(output)
    }
}

impl SnapshotStateMachine for ApplicationHost {
    type Snapshot = ApplicationSnapshot;
    type SnapshotError = ApplicationHostError;

    fn snapshot(&self) -> Result<Self::Snapshot, Self::SnapshotError> {
        ApplicationHost::snapshot(self)
    }

    fn install_snapshot(&mut self, snapshot: &Self::Snapshot) -> Result<(), Self::SnapshotError> {
        self.restore(snapshot)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Debug, Default)]
    struct Counter(u64);

    impl StateMachine for Counter {
        type Event = u64;
        type Output = u64;

        fn apply(&mut self, event: Self::Event) -> Self::Output {
            self.0 += event;
            self.0
        }
    }

    #[derive(Clone, Debug, Default)]
    struct CounterApplication(u64);

    impl Application for CounterApplication {
        fn apply(&mut self, payload: &[u8]) -> Result<Vec<u8>, String> {
            match payload {
                b"increment" => self.0 += 1,
                b"read" => {}
                _ => return Err("unknown counter event".into()),
            }
            Ok(self.0.to_le_bytes().to_vec())
        }

        fn snapshot(&self) -> Result<Vec<u8>, String> {
            Ok(self.0.to_le_bytes().to_vec())
        }

        fn restore(&mut self, snapshot: &[u8]) -> Result<(), String> {
            let encoded: [u8; 8] = snapshot
                .try_into()
                .map_err(|_| "counter snapshot must contain eight bytes")?;
            self.0 = u64::from_le_bytes(encoded);
            Ok(())
        }
    }

    #[test]
    fn appends_commands_in_slot_order() {
        let mut log = ReplicatedLog::new([1, 2, 3], Some(1));

        let first = log.append(1, "put a").unwrap();
        let second = log.append(1, "put b").unwrap();

        assert_eq!(first.slot, 0);
        assert_eq!(second.slot, 1);
        assert_eq!(first.value.command, "put a");
        assert_eq!(second.value.command, "put b");
    }

    #[test]
    fn replicated_state_machine_applies_the_decided_event() {
        let mut machine = ReplicatedStateMachine::new([1, 2, 3], Some(1), Counter::default());

        assert_eq!(machine.execute(1, 2).unwrap(), 2);
        assert_eq!(machine.execute(1, 3).unwrap(), 5);
        assert_eq!(machine.state().0, 5);
    }

    #[test]
    fn application_host_routes_arbitrary_events_and_restores_atomically() {
        let mut host = ApplicationHost::default();
        assert_eq!(
            host.register(" ", CounterApplication::default()),
            Err(ApplicationHostError::InvalidApplicationName)
        );
        host.register("first", CounterApplication::default())
            .unwrap();
        host.register("second", CounterApplication::default())
            .unwrap();

        let incremented = host
            .apply(ApplicationEvent {
                application: "second".into(),
                payload: b"increment".to_vec(),
            })
            .unwrap();
        assert_eq!(u64::from_le_bytes(incremented.try_into().unwrap()), 1);
        let snapshot = host.snapshot().unwrap();
        host.apply(ApplicationEvent {
            application: "second".into(),
            payload: b"increment".to_vec(),
        })
        .unwrap();
        host.restore(&snapshot).unwrap();
        let restored = host
            .apply(ApplicationEvent {
                application: "second".into(),
                payload: b"read".to_vec(),
            })
            .unwrap();
        assert_eq!(u64::from_le_bytes(restored.try_into().unwrap()), 1);

        let mut invalid = snapshot.clone();
        invalid.applications.insert("first".into(), vec![0]);
        assert!(host.restore(&invalid).is_err());
        let unchanged = host
            .apply(ApplicationEvent {
                application: "second".into(),
                payload: b"read".to_vec(),
            })
            .unwrap();
        assert_eq!(u64::from_le_bytes(unchanged.try_into().unwrap()), 1);

        assert!(host
            .apply(ApplicationEvent {
                application: "second".into(),
                payload: b"invalid".to_vec(),
            })
            .is_err());
        let unchanged_after_error = host
            .apply(ApplicationEvent {
                application: "second".into(),
                payload: b"read".to_vec(),
            })
            .unwrap();
        assert_eq!(
            u64::from_le_bytes(unchanged_after_error.try_into().unwrap()),
            1
        );
    }
}
