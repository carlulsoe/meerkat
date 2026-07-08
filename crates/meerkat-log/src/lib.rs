use quepaxa_core::{
    Cluster, Decision, DeterministicPriorities, NodeId, ProposeError, ProposerConfig, Slot,
};

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LogEntry<C> {
    pub command: C,
}

#[derive(Clone, Debug)]
pub struct ReplicatedLog<C> {
    cluster: Cluster<LogEntry<C>>,
    next_slot: Slot,
    leader: Option<NodeId>,
}

impl<C: Clone + std::fmt::Debug + Eq> ReplicatedLog<C> {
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
        let mut priorities = DeterministicPriorities::new(u64::MAX);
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
