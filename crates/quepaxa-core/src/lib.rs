#[cfg(kani)]
use kani_collections::{SmallMap as HashMap, SmallSet as HashSet};
#[cfg(not(kani))]
use rand::{rngs::OsRng, RngCore};
#[cfg(not(kani))]
use std::collections::{HashMap, HashSet};
#[cfg(kani)]
mod kani_collections {
    use std::borrow::Borrow;

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct SmallMap<K, V> {
        items: Vec<(K, V)>,
    }

    impl<K, V> Default for SmallMap<K, V> {
        fn default() -> Self {
            Self { items: Vec::new() }
        }
    }

    impl<K: Eq, V> SmallMap<K, V> {
        pub fn new() -> Self {
            Self::default()
        }

        pub fn get_mut_or_insert_default(&mut self, key: K) -> &mut V
        where
            V: Default,
        {
            if let Some(index) = self.items.iter().position(|(existing, _)| *existing == key) {
                return &mut self.items[index].1;
            }
            self.items.push((key, V::default()));
            &mut self.items.last_mut().unwrap().1
        }
    }

    #[derive(Clone, Debug, Eq, PartialEq)]
    pub struct SmallSet<K> {
        items: Vec<K>,
    }

    impl<K> Default for SmallSet<K> {
        fn default() -> Self {
            Self { items: Vec::new() }
        }
    }

    impl<K: Eq> SmallSet<K> {
        pub fn new() -> Self {
            Self::default()
        }

        pub fn insert(&mut self, key: K) -> bool {
            if self.contains(&key) {
                return false;
            }
            self.items.push(key);
            true
        }

        pub fn remove<Q>(&mut self, key: &Q) -> bool
        where
            K: Borrow<Q>,
            Q: Eq + ?Sized,
        {
            if let Some(index) = self
                .items
                .iter()
                .position(|existing| existing.borrow() == key)
            {
                self.items.remove(index);
                return true;
            }
            false
        }

        pub fn contains<Q>(&self, key: &Q) -> bool
        where
            K: Borrow<Q>,
            Q: Eq + ?Sized,
        {
            self.items.iter().any(|existing| existing.borrow() == key)
        }
    }
}
use std::fmt::Debug;

use serde::{Deserialize, Serialize};

pub type NodeId = u64;
pub type Slot = u64;
pub type Step = u64;
pub type Priority = u64;

pub const FIRST_ROUND_STEP: Step = 4;

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Proposal<V> {
    pub priority: Priority,
    pub proposer: NodeId,
    pub value: V,
}

impl<V> Proposal<V> {
    pub fn new(priority: Priority, proposer: NodeId, value: V) -> Self {
        Self {
            priority,
            proposer,
            value,
        }
    }
}

impl<V: Ord> Ord for Proposal<V> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.priority, self.proposer, &self.value).cmp(&(
            other.priority,
            other.proposer,
            &other.value,
        ))
    }
}

impl<V: Ord> PartialOrd for Proposal<V> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RecordReply<V> {
    pub recorder: NodeId,
    pub step: Step,
    pub first_current: Option<Proposal<V>>,
    pub aggregate_prior: Option<Proposal<V>>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IntervalSummaryRegister<V> {
    current_step: Step,
    first_current: Option<Proposal<V>>,
    aggregate_current: Option<Proposal<V>>,
    aggregate_prior: Option<Proposal<V>>,
}

impl<V: Clone + Eq> Default for IntervalSummaryRegister<V> {
    fn default() -> Self {
        Self {
            current_step: 0,
            first_current: None,
            aggregate_current: None,
            aggregate_prior: None,
        }
    }
}

impl<V: Clone + Ord> IntervalSummaryRegister<V> {
    pub fn record(
        &mut self,
        step: Step,
        proposal: Proposal<V>,
    ) -> (Step, Option<Proposal<V>>, Option<Proposal<V>>) {
        if step == self.current_step {
            if self.first_current.is_none() {
                self.first_current = Some(proposal.clone());
            }
            self.aggregate_current = max_proposal(self.aggregate_current.take(), Some(proposal));
        } else if step > self.current_step {
            self.aggregate_prior = if step == self.current_step + 1 {
                self.aggregate_current.take()
            } else {
                None
            };
            self.current_step = step;
            self.first_current = Some(proposal.clone());
            self.aggregate_current = Some(proposal);
        }

        (
            self.current_step,
            self.first_current.clone(),
            self.aggregate_prior.clone(),
        )
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Recorder<V> {
    id: NodeId,
    slots: HashMap<Slot, IntervalSummaryRegister<V>>,
}

impl<V: Clone + Ord> Recorder<V> {
    pub fn new(id: NodeId) -> Self {
        Self {
            id,
            slots: HashMap::new(),
        }
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn record(&mut self, slot: Slot, step: Step, proposal: Proposal<V>) -> RecordReply<V> {
        #[cfg(not(kani))]
        let isr = self.slots.entry(slot).or_default();
        #[cfg(kani)]
        let isr = self.slots.get_mut_or_insert_default(slot);
        let (step, first_current, aggregate_prior) = isr.record(step, proposal);
        RecordReply {
            recorder: self.id,
            step,
            first_current,
            aggregate_prior,
        }
    }
}

pub trait PrioritySource {
    fn priority(&mut self, round: u64, proposer: NodeId, recorder: NodeId) -> Priority;
}

#[derive(Clone, Debug, Default)]
pub struct RandomPriorities;

impl RandomPriorities {
    pub fn new() -> Self {
        Self
    }
}

#[cfg(kani)]
impl PrioritySource for RandomPriorities {
    fn priority(&mut self, round: u64, proposer: NodeId, recorder: NodeId) -> Priority {
        let priority = round
            .wrapping_add(proposer.rotate_left(17))
            .wrapping_add(recorder.rotate_left(31))
            % (u64::MAX - 1);
        priority + 1
    }
}

#[cfg(not(kani))]
impl PrioritySource for RandomPriorities {
    fn priority(&mut self, _round: u64, _proposer: NodeId, _recorder: NodeId) -> Priority {
        loop {
            let priority = OsRng.next_u64();
            if priority > 0 && priority < u64::MAX {
                return priority;
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct DeterministicPriorities {
    next: Priority,
    max_exclusive: Priority,
}

impl DeterministicPriorities {
    pub fn new(max_exclusive: Priority) -> Self {
        assert!(
            max_exclusive > 1,
            "need at least one non-zero random priority"
        );
        Self {
            next: 1,
            max_exclusive,
        }
    }
}

impl PrioritySource for DeterministicPriorities {
    fn priority(&mut self, _round: u64, proposer: NodeId, recorder: NodeId) -> Priority {
        let span = self.max_exclusive - 1;
        let priority = ((self.next.wrapping_add(proposer).wrapping_add(recorder)) % span) + 1;
        self.next = self.next.wrapping_add(1);
        priority
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum ProposeError {
    NotEnoughLiveRecorders { live: usize, quorum: usize },
    MissingProposal { step: Step },
    StepLimitExceeded { slot: Slot, step_limit: Step },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Decision<V> {
    pub slot: Slot,
    pub value: V,
    pub decided_by: NodeId,
    pub step: Step,
    pub fast_path: bool,
}

#[derive(Clone, Debug)]
pub struct ProposerConfig {
    pub proposer: NodeId,
    pub leader: Option<NodeId>,
    pub highest_priority: Priority,
    pub step_limit: Step,
}

impl ProposerConfig {
    pub fn new(proposer: NodeId, leader: Option<NodeId>) -> Self {
        Self {
            proposer,
            leader,
            highest_priority: u64::MAX,
            step_limit: Step::MAX,
        }
    }

    fn is_leader(&self) -> bool {
        self.leader == Some(self.proposer)
    }
}

#[derive(Clone, Debug)]
pub struct Cluster<V> {
    recorders: Vec<Recorder<V>>,
    crashed: HashSet<NodeId>,
}

impl<V: Clone + Debug + Ord> Cluster<V> {
    pub fn new(ids: impl IntoIterator<Item = NodeId>) -> Self {
        let mut seen = HashSet::new();
        let recorders = ids
            .into_iter()
            .filter(|id| seen.insert(*id))
            .map(Recorder::new)
            .collect();
        Self {
            recorders,
            crashed: HashSet::new(),
        }
    }

    pub fn len(&self) -> usize {
        self.recorders.len()
    }

    pub fn is_empty(&self) -> bool {
        self.recorders.is_empty()
    }

    pub fn quorum(&self) -> usize {
        (self.recorders.len() / 2) + 1
    }

    pub fn crash(&mut self, id: NodeId) {
        self.crashed.insert(id);
    }

    pub fn recover(&mut self, id: NodeId) {
        self.crashed.remove(&id);
    }

    pub fn propose<P: PrioritySource>(
        &mut self,
        slot: Slot,
        preferred_value: V,
        config: ProposerConfig,
        priorities: &mut P,
    ) -> Result<Decision<V>, ProposeError> {
        let quorum = self.quorum();
        let live = self
            .recorders
            .iter()
            .filter(|recorder| !self.crashed.contains(&recorder.id()))
            .count();
        if live < quorum {
            return Err(ProposeError::NotEnoughLiveRecorders { live, quorum });
        }

        let mut step = FIRST_ROUND_STEP;
        let mut proposal = Proposal::new(config.highest_priority, config.proposer, preferred_value);

        while step <= config.step_limit {
            let phase = step % 4;
            let replies = self.record_quorum(slot, step, &proposal, &config, priorities, quorum)?;

            if replies.iter().all(|reply| reply.step == step) {
                match phase {
                    0 => {
                        if let Some(fast_path) =
                            unanimous_first_with_priority(&replies, config.highest_priority)
                        {
                            return Ok(Decision {
                                slot,
                                value: fast_path.value,
                                decided_by: config.proposer,
                                step,
                                fast_path: true,
                            });
                        }
                        proposal =
                            best_first(&replies).ok_or(ProposeError::MissingProposal { step })?;
                    }
                    1 => {}
                    2 => {
                        if let Some(decision) =
                            phase_two_decision(slot, step, &proposal, &config, &replies)?
                        {
                            return Ok(decision);
                        }
                    }
                    3 => {
                        proposal =
                            best_prior(&replies).ok_or(ProposeError::MissingProposal { step })?;
                    }
                    _ => unreachable!("phase is step modulo 4"),
                }
                if step == config.step_limit {
                    break;
                }
                step += 1;
            } else if replies.iter().any(|reply| reply.step > step) {
                let catch_up = catch_up_to_higher_step(step, &replies)?
                    .expect("higher-step reply was already found");
                step = catch_up.0;
                proposal = catch_up.1;
            } else {
                if step == config.step_limit {
                    break;
                }
                step += 1;
            }
        }

        Err(ProposeError::StepLimitExceeded {
            slot,
            step_limit: config.step_limit,
        })
    }

    fn record_quorum<P: PrioritySource>(
        &mut self,
        slot: Slot,
        step: Step,
        proposal: &Proposal<V>,
        config: &ProposerConfig,
        priorities: &mut P,
        quorum: usize,
    ) -> Result<Vec<RecordReply<V>>, ProposeError> {
        let mut replies = Vec::with_capacity(quorum);
        let round = step / 4;
        let phase = step % 4;

        for recorder in &mut self.recorders {
            if self.crashed.contains(&recorder.id()) {
                continue;
            }

            let mut proposal = proposal.clone();
            if phase == 0 && (step > FIRST_ROUND_STEP || !config.is_leader()) {
                proposal.priority = priorities.priority(round, config.proposer, recorder.id());
            }

            replies.push(recorder.record(slot, step, proposal));
            if replies.len() == quorum {
                return Ok(replies);
            }
        }

        Err(ProposeError::NotEnoughLiveRecorders {
            live: replies.len(),
            quorum,
        })
    }
}

fn best_first<V: Clone + Ord>(replies: &[RecordReply<V>]) -> Option<Proposal<V>> {
    replies
        .iter()
        .filter_map(|reply| reply.first_current.clone())
        .max()
}

fn best_prior<V: Clone + Ord>(replies: &[RecordReply<V>]) -> Option<Proposal<V>> {
    replies
        .iter()
        .filter_map(|reply| reply.aggregate_prior.clone())
        .max()
}

fn phase_two_decision<V: Clone + Ord>(
    slot: Slot,
    step: Step,
    proposal: &Proposal<V>,
    config: &ProposerConfig,
    replies: &[RecordReply<V>],
) -> Result<Option<Decision<V>>, ProposeError> {
    let best = best_prior(replies).ok_or(ProposeError::MissingProposal { step })?;
    if proposal == &best {
        return Ok(Some(Decision {
            slot,
            value: proposal.value.clone(),
            decided_by: config.proposer,
            step,
            fast_path: false,
        }));
    }
    Ok(None)
}

fn catch_up_to_higher_step<V: Clone>(
    current_step: Step,
    replies: &[RecordReply<V>],
) -> Result<Option<(Step, Proposal<V>)>, ProposeError> {
    let Some(reply) = replies
        .iter()
        .filter(|reply| reply.step > current_step)
        .max_by_key(|reply| reply.step)
    else {
        return Ok(None);
    };

    let step = reply.step;
    let proposal = reply
        .first_current
        .clone()
        .ok_or(ProposeError::MissingProposal { step })?;
    Ok(Some((step, proposal)))
}

fn unanimous_first_with_priority<V: Clone + Ord>(
    replies: &[RecordReply<V>],
    priority: Priority,
) -> Option<Proposal<V>> {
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

fn max_proposal<V: Ord>(
    left: Option<Proposal<V>>,
    right: Option<Proposal<V>>,
) -> Option<Proposal<V>> {
    match (left, right) {
        (Some(left), Some(right)) => Some(std::cmp::max(left, right)),
        (Some(left), None) => Some(left),
        (None, Some(right)) => Some(right),
        (None, None) => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn isr_returns_current_first_and_prior_aggregate() {
        let mut isr = IntervalSummaryRegister::default();
        let low = Proposal::new(1, 1, "low");
        let high = Proposal::new(9, 2, "high");

        let reply = isr.record(4, low.clone());
        assert_eq!(reply, (4, Some(low.clone()), None));

        let reply = isr.record(4, high.clone());
        assert_eq!(reply, (4, Some(low), None));

        let next = Proposal::new(2, 3, "next");
        let reply = isr.record(5, next.clone());
        assert_eq!(reply, (5, Some(next), Some(high)));
    }

    #[test]
    fn leader_can_decide_on_phase_zero_fast_path() {
        let mut cluster = Cluster::new([1, 2, 3]);
        let mut priorities = DeterministicPriorities::new(10);

        let decision = cluster
            .propose(
                0,
                "value-a",
                ProposerConfig::new(1, Some(1)),
                &mut priorities,
            )
            .unwrap();

        assert_eq!(decision.value, "value-a");
        assert_eq!(decision.step, FIRST_ROUND_STEP);
        assert!(decision.fast_path);
    }

    #[test]
    fn non_leader_decides_after_spread_and_gather() {
        let mut cluster = Cluster::new([1, 2, 3]);
        let mut priorities = DeterministicPriorities::new(10);

        let decision = cluster
            .propose(
                7,
                "value-b",
                ProposerConfig::new(2, Some(1)),
                &mut priorities,
            )
            .unwrap();

        assert_eq!(decision.value, "value-b");
        assert_eq!(decision.step, FIRST_ROUND_STEP + 2);
        assert!(!decision.fast_path);
    }

    #[test]
    fn majority_can_decide_with_one_crashed_recorder() {
        let mut cluster = Cluster::new([1, 2, 3]);
        cluster.crash(3);
        let mut priorities = DeterministicPriorities::new(10);

        let decision = cluster
            .propose(
                11,
                "value-c",
                ProposerConfig::new(1, Some(1)),
                &mut priorities,
            )
            .unwrap();

        assert_eq!(decision.value, "value-c");
    }

    #[test]
    fn unknown_crashed_recorders_do_not_reduce_liveness() {
        let mut cluster = Cluster::new([1, 2, 3]);
        cluster.crash(999);
        cluster.crash(1000);
        let mut priorities = DeterministicPriorities::new(10);

        let decision = cluster
            .propose(
                12,
                "value-d",
                ProposerConfig::new(1, Some(1)),
                &mut priorities,
            )
            .unwrap();

        assert_eq!(decision.value, "value-d");
    }

    #[test]
    fn duplicate_recorder_ids_are_not_counted_as_independent_quorum_members() {
        let cluster = Cluster::<&str>::new([1, 1, 2, 3]);

        assert_eq!(cluster.len(), 3);
        assert_eq!(cluster.quorum(), 2);
    }

    #[test]
    fn proposal_ordering_distinguishes_same_proposer_priority_different_values() {
        let left = Proposal::new(7, 1, "left");
        let right = Proposal::new(7, 1, "right");

        assert_ne!(left.cmp(&right), std::cmp::Ordering::Equal);
    }

    #[test]
    fn fast_path_requires_unanimous_max_priority_proposal() {
        let left = Proposal::new(u64::MAX, 1, "left");
        let right = Proposal::new(u64::MAX, 2, "right");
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

        assert_eq!(unanimous_first_with_priority(&replies, u64::MAX), None);
    }

    #[test]
    fn phase_two_only_decides_on_best_prior() {
        let candidate = Proposal::new(5, 1, "candidate");
        let better = Proposal::new(9, 2, "better");
        let replies = vec![
            RecordReply {
                recorder: 1,
                step: FIRST_ROUND_STEP + 2,
                first_current: None,
                aggregate_prior: Some(candidate.clone()),
            },
            RecordReply {
                recorder: 2,
                step: FIRST_ROUND_STEP + 2,
                first_current: None,
                aggregate_prior: Some(better),
            },
        ];
        let config = ProposerConfig::new(1, Some(1));

        let decision =
            phase_two_decision(7, FIRST_ROUND_STEP + 2, &candidate, &config, &replies).unwrap();

        assert_eq!(decision, None);
    }

    #[test]
    fn catch_up_adopts_higher_step_first_current() {
        let lower = Proposal::new(1, 1, "lower");
        let higher = Proposal::new(2, 2, "higher");
        let replies = vec![
            RecordReply {
                recorder: 1,
                step: FIRST_ROUND_STEP,
                first_current: Some(lower),
                aggregate_prior: None,
            },
            RecordReply {
                recorder: 2,
                step: FIRST_ROUND_STEP + 2,
                first_current: Some(higher.clone()),
                aggregate_prior: None,
            },
        ];

        let catch_up = catch_up_to_higher_step(FIRST_ROUND_STEP, &replies).unwrap();

        assert_eq!(catch_up, Some((FIRST_ROUND_STEP + 2, higher)));
    }

    #[test]
    fn skipped_step_prior_does_not_feed_phase_two_decision() {
        let stale = Proposal::new(9, 1, "stale");
        let working = Proposal::new(5, 2, "working");
        let mut isr = IntervalSummaryRegister::default();

        isr.record(FIRST_ROUND_STEP, stale);
        let reply = isr.record(FIRST_ROUND_STEP + 2, working.clone());
        let replies = vec![RecordReply {
            recorder: 1,
            step: reply.0,
            first_current: reply.1,
            aggregate_prior: reply.2,
        }];
        let config = ProposerConfig::new(2, Some(1));

        let decision = phase_two_decision(8, FIRST_ROUND_STEP + 2, &working, &config, &replies);

        assert_eq!(
            decision,
            Err(ProposeError::MissingProposal {
                step: FIRST_ROUND_STEP + 2
            })
        );
    }
}

#[cfg(kani)]
mod verification {
    use super::*;

    fn bounded_step(max: Step) -> Step {
        let step: Step = kani::any();
        kani::assume(step <= max);
        step
    }

    fn proposal(value: u8) -> Proposal<u8> {
        Proposal::new(kani::any(), kani::any(), value)
    }

    #[kani::proof]
    fn isr_keeps_first_and_max_for_current_step() {
        let step = bounded_step(8);
        let first = proposal(1);
        let second = proposal(2);
        let expected_max = std::cmp::max(first.clone(), second.clone());
        let mut isr = IntervalSummaryRegister::default();

        assert_eq!(
            isr.record(step, first.clone()),
            (step, Some(first.clone()), None)
        );
        assert_eq!(isr.record(step, second), (step, Some(first), None));
        assert_eq!(isr.current_step, step);
        assert_eq!(isr.aggregate_current, Some(expected_max));
        assert_eq!(isr.aggregate_prior, None);
    }

    #[kani::proof]
    fn isr_advancing_one_step_exposes_previous_aggregate() {
        let step = bounded_step(7);
        let first = proposal(1);
        let second = proposal(2);
        let next = proposal(3);
        let expected_prior = std::cmp::max(first.clone(), second.clone());
        let mut isr = IntervalSummaryRegister::default();

        isr.record(step, first);
        isr.record(step, second);
        assert_eq!(
            isr.record(step + 1, next.clone()),
            (step + 1, Some(next.clone()), Some(expected_prior))
        );
        assert_eq!(isr.current_step, step + 1);
        assert_eq!(isr.first_current, Some(next.clone()));
        assert_eq!(isr.aggregate_current, Some(next));
    }

    #[kani::proof]
    fn isr_skipping_steps_drops_prior_aggregate() {
        let step = bounded_step(6);
        let current = proposal(1);
        let skipped = proposal(2);
        let mut isr = IntervalSummaryRegister::default();

        isr.record(step, current);
        assert_eq!(
            isr.record(step + 2, skipped.clone()),
            (step + 2, Some(skipped.clone()), None)
        );
        assert_eq!(isr.aggregate_prior, None);
    }

    #[kani::proof]
    fn isr_ignores_stale_records_without_rewinding_step() {
        let newer_step = bounded_step(7) + 1;
        let stale_step = bounded_step(7);
        kani::assume(stale_step < newer_step);
        let newer = proposal(1);
        let stale = proposal(2);
        let mut isr = IntervalSummaryRegister::default();

        isr.record(newer_step, newer.clone());
        assert_eq!(
            isr.record(stale_step, stale),
            (newer_step, Some(newer.clone()), None)
        );
        assert_eq!(isr.current_step, newer_step);
        assert_eq!(isr.first_current, Some(newer.clone()));
        assert_eq!(isr.aggregate_current, Some(newer));
    }

    #[kani::proof]
    fn fast_path_requires_unanimous_highest_priority_first_proposal() {
        let left = proposal(1);
        let right = if kani::any() {
            left.clone()
        } else {
            proposal(2)
        };
        let required_priority: Priority = kani::any();
        let replies = [
            RecordReply {
                recorder: 1,
                step: FIRST_ROUND_STEP,
                first_current: Some(left.clone()),
                aggregate_prior: None,
            },
            RecordReply {
                recorder: 2,
                step: FIRST_ROUND_STEP,
                first_current: Some(right.clone()),
                aggregate_prior: None,
            },
        ];

        let decision = unanimous_first_with_priority(&replies, required_priority);
        kani::cover!(decision.is_some(), "fast-path decision is reachable");
        kani::cover!(decision.is_none(), "fast-path rejection is reachable");

        if let Some(decided) = decision {
            assert_eq!(left, right);
            assert_eq!(decided, left);
            assert_eq!(decided.priority, required_priority);
        } else {
            assert!(left != right || left.priority != required_priority);
        }
    }

    fn maybe_prior(value: u8) -> Option<Proposal<u8>> {
        if kani::any() {
            Some(proposal(value))
        } else {
            None
        }
    }

    #[kani::proof]
    fn phase_two_decision_requires_working_proposal_to_equal_best_prior() {
        let step = FIRST_ROUND_STEP + 2;
        let slot = bounded_step(8);
        let working = proposal(1);
        let config = ProposerConfig::new(kani::any(), None);
        let replies = [
            RecordReply {
                recorder: 1,
                step,
                first_current: None,
                aggregate_prior: if kani::any() {
                    Some(working.clone())
                } else {
                    maybe_prior(2)
                },
            },
            RecordReply {
                recorder: 2,
                step,
                first_current: None,
                aggregate_prior: maybe_prior(3),
            },
            RecordReply {
                recorder: 3,
                step,
                first_current: None,
                aggregate_prior: maybe_prior(4),
            },
        ];
        let best = best_prior(&replies);

        let result = phase_two_decision(slot, step, &working, &config, &replies);
        kani::cover!(
            matches!(result, Ok(Some(_))),
            "phase-two decision is reachable"
        );
        kani::cover!(
            matches!(result, Ok(None)),
            "phase-two continuation is reachable"
        );
        kani::cover!(
            matches!(result, Err(ProposeError::MissingProposal { .. })),
            "phase-two missing-prior error is reachable"
        );

        match result {
            Ok(Some(decision)) => {
                assert_eq!(Some(working.clone()), best);
                assert_eq!(decision.slot, slot);
                assert_eq!(decision.step, step);
                assert_eq!(decision.value, working.value);
                assert_eq!(decision.decided_by, config.proposer);
                assert!(!decision.fast_path);
            }
            Ok(None) => {
                assert!(best.is_some());
                assert_ne!(Some(working), best);
            }
            Err(ProposeError::MissingProposal { step: missing_step }) => {
                assert_eq!(missing_step, step);
                assert!(best.is_none());
            }
            Err(_) => unreachable!("phase-two selection only reports missing prior proposals"),
        }
    }

    #[kani::proof]
    fn catch_up_to_higher_step_only_adopts_observed_first_current() {
        let current_step = bounded_step(8);
        let replies = [
            RecordReply {
                recorder: 1,
                step: bounded_step(10),
                first_current: maybe_prior(2),
                aggregate_prior: None,
            },
            RecordReply {
                recorder: 2,
                step: bounded_step(10),
                first_current: maybe_prior(3),
                aggregate_prior: None,
            },
            RecordReply {
                recorder: 3,
                step: bounded_step(10),
                first_current: maybe_prior(4),
                aggregate_prior: None,
            },
        ];

        let result = catch_up_to_higher_step(current_step, &replies);
        kani::cover!(
            matches!(result, Ok(Some(_))),
            "higher-step catch-up is reachable"
        );
        kani::cover!(matches!(result, Ok(None)), "no-catch-up path is reachable");
        kani::cover!(
            matches!(result, Err(ProposeError::MissingProposal { .. })),
            "malformed catch-up reply is reachable"
        );

        match result {
            Ok(Some((adopted_step, adopted))) => {
                assert!(adopted_step > current_step);
                assert!(replies.iter().any(|reply| {
                    reply.step == adopted_step && reply.first_current.as_ref() == Some(&adopted)
                }));
                assert!(replies.iter().all(|reply| reply.step <= adopted_step));
            }
            Ok(None) => {
                assert!(replies.iter().all(|reply| reply.step <= current_step));
            }
            Err(ProposeError::MissingProposal { step }) => {
                assert!(step > current_step);
                assert!(replies.iter().any(|reply| {
                    reply.step == step && reply.step > current_step && reply.first_current.is_none()
                }));
                assert!(replies.iter().all(|reply| reply.step <= step));
            }
            Err(_) => unreachable!("catch-up only reports missing first-current proposals"),
        }
    }

    fn skipped_step_reply(
        start_step: Step,
        skipped_step: Step,
        stale: Proposal<u8>,
        working: Proposal<u8>,
        recorder: NodeId,
    ) -> RecordReply<u8> {
        let mut isr = IntervalSummaryRegister::default();
        isr.record(start_step, stale);
        let (step, first_current, aggregate_prior) = isr.record(skipped_step, working);
        RecordReply {
            recorder,
            step,
            first_current,
            aggregate_prior,
        }
    }

    #[kani::proof]
    fn skipped_steps_cannot_leak_stale_prior_into_phase_two_decision() {
        let start_step = bounded_step(6);
        let skipped_step = start_step + 2;
        let working = proposal(1);
        let config = ProposerConfig::new(kani::any(), None);
        let replies = [
            skipped_step_reply(start_step, skipped_step, proposal(2), working.clone(), 1),
            skipped_step_reply(start_step, skipped_step, proposal(3), working.clone(), 2),
            skipped_step_reply(start_step, skipped_step, proposal(4), working.clone(), 3),
        ];

        assert!(replies.iter().all(|reply| {
            reply.step == skipped_step
                && reply.first_current.as_ref() == Some(&working)
                && reply.aggregate_prior.is_none()
        }));

        assert_eq!(
            phase_two_decision(0, skipped_step, &working, &config, &replies),
            Err(ProposeError::MissingProposal { step: skipped_step })
        );
    }

    #[kani::proof]
    fn three_recorder_quorum_tolerates_one_crash_but_not_two() {
        let crashed_a: bool = kani::any();
        let crashed_b: bool = kani::any();
        let crashed_c: bool = kani::any();
        let live = (!crashed_a as usize) + (!crashed_b as usize) + (!crashed_c as usize);
        let quorum = (3 / 2) + 1;

        kani::cover!(live >= quorum, "live quorum is reachable");
        kani::cover!(live < quorum, "lost quorum is reachable");

        if live >= quorum {
            assert!(live >= 2);
        } else {
            assert!(live <= 1);
        }
    }
}
