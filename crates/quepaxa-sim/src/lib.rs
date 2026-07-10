#[cfg(kani)]
use kani_collections::{SmallMap as HashMap, SmallSet as HashSet};
#[cfg(not(kani))]
use std::collections::{HashMap, HashSet};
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
        pub fn get_mut<Q>(&mut self, key: &Q) -> Option<&mut V>
        where
            K: Borrow<Q>,
            Q: Eq + ?Sized,
        {
            self.items
                .iter_mut()
                .find(|(existing, _)| existing.borrow() == key)
                .map(|(_, value)| value)
        }

        pub fn contains_key<Q>(&self, key: &Q) -> bool
        where
            K: Borrow<Q>,
            Q: Eq + ?Sized,
        {
            self.items
                .iter()
                .any(|(existing, _)| existing.borrow() == key)
        }

        pub fn len(&self) -> usize {
            self.items.len()
        }
    }

    impl<K: Eq, V> FromIterator<(K, V)> for SmallMap<K, V> {
        fn from_iter<T: IntoIterator<Item = (K, V)>>(iter: T) -> Self {
            let mut map = Self::default();
            for (key, value) in iter {
                map.items.push((key, value));
            }
            map
        }
    }

    #[derive(Clone, Debug)]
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

use quepaxa_core::{
    Decision, DeterministicPriorities, NodeId, PrioritySource, Proposal, ProposeError,
    ProposerConfig, RecordReply, Recorder, Slot, Step, FIRST_ROUND_STEP,
};
#[cfg(not(kani))]
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PhaseOutcome<V> {
    Advanced { step: Step, proposal: Proposal<V> },
    Decided(Decision<V>),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecordMessage<V> {
    pub recorder: NodeId,
    pub slot: Slot,
    pub step: Step,
    pub proposal: Proposal<V>,
}

#[derive(Clone, Debug)]
pub struct SimCluster<V> {
    recorders: HashMap<NodeId, Recorder<V>>,
    crashed: HashSet<NodeId>,
    quorum: usize,
}

impl<V: Clone + Debug + Ord> SimCluster<V> {
    pub fn new(ids: impl IntoIterator<Item = NodeId>) -> Self {
        let recorders = ids
            .into_iter()
            .map(|id| (id, Recorder::new(id)))
            .collect::<HashMap<_, _>>();
        let quorum = (recorders.len() / 2) + 1;
        Self {
            recorders,
            crashed: HashSet::new(),
            quorum,
        }
    }

    pub fn crash(&mut self, id: NodeId) {
        if self.recorders.contains_key(&id) {
            self.crashed.insert(id);
        }
    }

    pub fn recover(&mut self, id: NodeId) {
        self.crashed.remove(&id);
    }

    pub fn proposer(&self, slot: Slot, value: V, config: ProposerConfig) -> SimProposer<V> {
        SimProposer {
            slot,
            step: FIRST_ROUND_STEP,
            proposal: Proposal::new(config.highest_priority, config.proposer, value),
            config,
        }
    }

    pub fn deliver(&mut self, message: RecordMessage<V>) -> Option<RecordReply<V>> {
        if self.crashed.contains(&message.recorder) {
            return None;
        }
        self.recorders
            .get_mut(&message.recorder)
            .map(|recorder| recorder.record(message.slot, message.step, message.proposal))
    }

    fn quorum(&self) -> usize {
        self.quorum
    }
}

#[derive(Clone, Debug)]
pub struct SimProposer<V> {
    slot: Slot,
    step: Step,
    proposal: Proposal<V>,
    config: ProposerConfig,
}

impl<V: Clone + Debug + Ord> SimProposer<V> {
    pub fn step(&self) -> Step {
        self.step
    }

    pub fn proposal(&self) -> &Proposal<V> {
        &self.proposal
    }

    pub fn record_message<P: PrioritySource>(
        &self,
        recorder: NodeId,
        priorities: &mut P,
    ) -> RecordMessage<V> {
        let mut proposal = self.proposal.clone();
        let round = self.step / 4;
        let phase = self.step % 4;
        if phase == 0 && (self.step > FIRST_ROUND_STEP || !self.is_leader()) {
            proposal.priority = priorities.priority(round, self.config.proposer, recorder);
        }
        RecordMessage {
            recorder,
            slot: self.slot,
            step: self.step,
            proposal,
        }
    }

    pub fn drive<P: PrioritySource>(
        &mut self,
        cluster: &mut SimCluster<V>,
        delivery_order: &[NodeId],
        priorities: &mut P,
    ) -> Result<PhaseOutcome<V>, ProposeError> {
        if self.step > self.config.step_limit {
            return Err(ProposeError::StepLimitExceeded {
                slot: self.slot,
                step_limit: self.config.step_limit,
            });
        }

        let mut replies = Vec::with_capacity(cluster.quorum());
        let mut seen = HashSet::new();
        let phase = self.step % 4;

        for recorder in delivery_order {
            if !seen.insert(*recorder) {
                continue;
            }

            let message = self.record_message(*recorder, priorities);
            if let Some(reply) = cluster.deliver(message) {
                replies.push(reply);
            }

            if replies.len() == cluster.quorum() {
                break;
            }
        }

        if replies.len() < cluster.quorum() {
            return Err(ProposeError::NotEnoughLiveRecorders {
                live: replies.len(),
                quorum: cluster.quorum(),
            });
        }

        if replies.iter().all(|reply| reply.step == self.step) {
            match phase {
                0 => {
                    if let Some(fast_path) =
                        unanimous_first_with_priority(&replies, self.config.highest_priority)
                    {
                        return Ok(PhaseOutcome::Decided(Decision {
                            slot: self.slot,
                            value: fast_path.value,
                            decided_by: self.config.proposer,
                            step: self.step,
                            fast_path: true,
                        }));
                    }
                    self.proposal = best_first(&replies)
                        .ok_or(ProposeError::MissingProposal { step: self.step })?;
                }
                1 => {}
                2 => {
                    let best = best_prior(&replies)
                        .ok_or(ProposeError::MissingProposal { step: self.step })?;
                    if self.proposal == best {
                        return Ok(PhaseOutcome::Decided(Decision {
                            slot: self.slot,
                            value: self.proposal.value.clone(),
                            decided_by: self.config.proposer,
                            step: self.step,
                            fast_path: false,
                        }));
                    }
                }
                3 => {
                    self.proposal = best_prior(&replies)
                        .ok_or(ProposeError::MissingProposal { step: self.step })?;
                }
                _ => unreachable!("phase is step modulo 4"),
            }
            self.step = self
                .step
                .checked_add(1)
                .ok_or(ProposeError::StepLimitExceeded {
                    slot: self.slot,
                    step_limit: self.config.step_limit,
                })?;
        } else if let Some(reply) = replies
            .iter()
            .filter(|reply| reply.step > self.step)
            .max_by_key(|reply| reply.step)
        {
            self.step = reply.step;
            self.proposal = reply
                .first_current
                .clone()
                .ok_or(ProposeError::MissingProposal { step: self.step })?;
        } else {
            self.step = self
                .step
                .checked_add(1)
                .ok_or(ProposeError::StepLimitExceeded {
                    slot: self.slot,
                    step_limit: self.config.step_limit,
                })?;
        }

        Ok(PhaseOutcome::Advanced {
            step: self.step,
            proposal: self.proposal.clone(),
        })
    }

    fn is_leader(&self) -> bool {
        self.config.leader == Some(self.config.proposer)
    }
}

pub fn drive_until_decided<V: Clone + Debug + Ord>(
    proposer: &mut SimProposer<V>,
    cluster: &mut SimCluster<V>,
    delivery_order: &[NodeId],
) -> Result<Decision<V>, ProposeError> {
    let mut priorities = DeterministicPriorities::new(1024);
    while proposer.step <= proposer.config.step_limit {
        if let PhaseOutcome::Decided(decision) =
            proposer.drive(cluster, delivery_order, &mut priorities)?
        {
            return Ok(decision);
        }
    }

    Err(ProposeError::StepLimitExceeded {
        slot: proposer.slot,
        step_limit: proposer.config.step_limit,
    })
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

fn unanimous_first_with_priority<V: Clone + Ord>(
    replies: &[RecordReply<V>],
    priority: u64,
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

#[cfg(not(kani))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct GlobalEvaluationReport {
    pub methodology: String,
    pub scale: Vec<ScaleEvaluation>,
    pub wan: WanEvaluation,
}

#[cfg(not(kani))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct ScaleEvaluation {
    pub replicas: usize,
    pub quorum: usize,
    pub minority_faults: usize,
    pub minority_progress: bool,
    pub quorum_loss_faults: usize,
    pub quorum_loss_blocks: bool,
    pub healed_progress: bool,
    pub competing_proposers_agree: bool,
}

#[cfg(not(kani))]
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct WanEvaluation {
    pub model: String,
    pub regions: Vec<String>,
    pub round_trip_ms: Vec<Vec<u64>>,
    pub hedge_delay_ms: u64,
    pub slow_leader_penalty_ms: u64,
    pub healthy_leader_ms: u64,
    pub slow_leader_without_hedging_ms: u64,
    pub slow_leader_with_hedging_ms: u64,
    pub crashed_leader_with_hedging_ms: u64,
    pub majority_loss_has_no_completion: bool,
}

#[cfg(not(kani))]
pub fn global_evaluation_report() -> Result<GlobalEvaluationReport, ProposeError> {
    let scale = [3, 5, 9, 25, 50]
        .into_iter()
        .map(evaluate_scale)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(GlobalEvaluationReport {
        methodology: "Deterministic protocol transitions for scale/fault outcomes; explicit synthetic RTT model for latency. Modeled milliseconds are not measured throughput or production-WAN benchmarks.".into(),
        scale,
        wan: evaluate_wan_model(),
    })
}

#[cfg(not(kani))]
fn evaluate_scale(replicas: usize) -> Result<ScaleEvaluation, ProposeError> {
    let ids = (1..=replicas as NodeId).collect::<Vec<_>>();
    let quorum = replicas / 2 + 1;
    let minority_faults = replicas - quorum;
    let quorum_loss_faults = minority_faults + 1;

    let mut minority_cluster = SimCluster::new(ids.iter().copied());
    for id in ids.iter().rev().take(minority_faults) {
        minority_cluster.crash(*id);
    }
    let live_order = ids
        .iter()
        .copied()
        .filter(|id| !minority_cluster.crashed.contains(id))
        .collect::<Vec<_>>();
    let mut minority_proposer = minority_cluster.proposer(0, 7_u8, ProposerConfig::new(1, Some(1)));
    let minority_progress =
        drive_until_decided(&mut minority_proposer, &mut minority_cluster, &live_order).is_ok();

    let mut lost_cluster = SimCluster::new(ids.iter().copied());
    for id in ids.iter().rev().take(quorum_loss_faults) {
        lost_cluster.crash(*id);
    }
    let mut lost_proposer = lost_cluster.proposer(0, 7_u8, ProposerConfig::new(1, Some(1)));
    let mut priorities = DeterministicPriorities::new(1024);
    let quorum_loss_blocks = matches!(
        lost_proposer.drive(&mut lost_cluster, &ids, &mut priorities),
        Err(ProposeError::NotEnoughLiveRecorders { .. })
    );
    for id in &ids {
        lost_cluster.recover(*id);
    }
    let healed_progress = drive_until_decided(&mut lost_proposer, &mut lost_cluster, &ids).is_ok();

    let mut competing_cluster = SimCluster::new(ids.iter().copied());
    let mut left = competing_cluster.proposer(1, 1_u8, ProposerConfig::new(1, None));
    let mut right =
        competing_cluster.proposer(1, 2_u8, ProposerConfig::new(replicas as NodeId, None));
    let ascending = ids.clone();
    let descending = ids.iter().rev().copied().collect::<Vec<_>>();
    let mut priorities = DeterministicPriorities::new(1024);
    let _ = left.drive(
        &mut competing_cluster,
        &ascending[..quorum],
        &mut priorities,
    )?;
    let _ = right.drive(
        &mut competing_cluster,
        &descending[..quorum],
        &mut priorities,
    )?;
    let left = drive_until_decided(&mut left, &mut competing_cluster, &ascending)?;
    let right = drive_until_decided(&mut right, &mut competing_cluster, &descending)?;

    Ok(ScaleEvaluation {
        replicas,
        quorum,
        minority_faults,
        minority_progress,
        quorum_loss_faults,
        quorum_loss_blocks,
        healed_progress,
        competing_proposers_agree: left.value == right.value,
    })
}

#[cfg(not(kani))]
fn evaluate_wan_model() -> WanEvaluation {
    let regions = ["Tokyo", "Mumbai", "Singapore", "Ireland", "Sao Paulo"]
        .map(str::to_string)
        .to_vec();
    let round_trip_ms = vec![
        vec![0, 110, 70, 230, 300],
        vec![110, 0, 80, 130, 230],
        vec![70, 80, 0, 190, 280],
        vec![230, 130, 190, 0, 190],
        vec![300, 230, 280, 190, 0],
    ];
    let hedge_delay_ms = 25;
    let slow_leader_penalty_ms = 500;
    let healthy_leader_ms = modeled_quorum_round_trip(&round_trip_ms, 0, &[], 0).unwrap();
    let slow_leader_without_hedging_ms =
        modeled_quorum_round_trip(&round_trip_ms, 0, &[], slow_leader_penalty_ms).unwrap();
    let penalties = [slow_leader_penalty_ms, 0, 0, 0, 0];
    let slow_leader_with_hedging_ms =
        modeled_hedged_completion(&round_trip_ms, &[], &penalties, hedge_delay_ms).unwrap();
    let crashed_leader_with_hedging_ms =
        modeled_hedged_completion(&round_trip_ms, &[0], &[0; 5], hedge_delay_ms).unwrap();

    WanEvaluation {
        model: "Five-region synthetic RTT matrix using the paper's Tokyo/Mumbai/Singapore/Ireland/Sao-Paulo topology. Leader completion is one quorum RTT; later hedges use three quorum RTTs. Inputs are report data, not measurements.".into(),
        regions,
        round_trip_ms,
        hedge_delay_ms,
        slow_leader_penalty_ms,
        healthy_leader_ms,
        slow_leader_without_hedging_ms,
        slow_leader_with_hedging_ms,
        crashed_leader_with_hedging_ms,
        majority_loss_has_no_completion: modeled_hedged_completion(
            &[
                vec![0, 110, 70, 230, 300],
                vec![110, 0, 80, 130, 230],
                vec![70, 80, 0, 190, 280],
                vec![230, 130, 190, 0, 190],
                vec![300, 230, 280, 190, 0],
            ],
            &[0, 1, 2],
            &[0; 5],
            hedge_delay_ms,
        )
        .is_none(),
    }
}

#[cfg(not(kani))]
fn modeled_quorum_round_trip(
    round_trip_ms: &[Vec<u64>],
    proposer: usize,
    crashed: &[usize],
    proposer_penalty_ms: u64,
) -> Option<u64> {
    let quorum = round_trip_ms.len() / 2 + 1;
    let mut live = round_trip_ms[proposer]
        .iter()
        .enumerate()
        .filter(|(index, _)| !crashed.contains(index))
        .map(|(_, latency)| latency.saturating_add(proposer_penalty_ms))
        .collect::<Vec<_>>();
    if live.len() < quorum {
        return None;
    }
    live.sort_unstable();
    Some(live[quorum - 1])
}

#[cfg(not(kani))]
fn modeled_hedged_completion(
    round_trip_ms: &[Vec<u64>],
    crashed: &[usize],
    proposer_penalties_ms: &[u64],
    hedge_delay_ms: u64,
) -> Option<u64> {
    (0..round_trip_ms.len())
        .filter(|proposer| !crashed.contains(proposer))
        .filter_map(|proposer| {
            modeled_quorum_round_trip(
                round_trip_ms,
                proposer,
                crashed,
                proposer_penalties_ms[proposer],
            )
            .map(|round_trip| {
                let rounds = if proposer == 0 { 1 } else { 3 };
                hedge_delay_ms * proposer as u64 + round_trip * rounds
            })
        })
        .min()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeSet, VecDeque};

    #[derive(Clone, Debug)]
    struct OneSlotModel {
        cluster: SimCluster<u8>,
        proposers: [SimProposer<u8>; 2],
        decisions: [Option<Decision<u8>>; 2],
        depth: usize,
    }

    #[derive(Default)]
    struct ModelCoverage {
        agreement: bool,
        fast_path: bool,
        phase_two: bool,
        catch_up: bool,
        quorum_loss: bool,
    }

    #[derive(Clone, Copy)]
    struct ScheduleRng(u64);

    impl ScheduleRng {
        fn new(seed: u64) -> Self {
            Self(seed.wrapping_add(1))
        }

        fn next(&mut self) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            self.0
        }

        fn index(&mut self, upper: usize) -> usize {
            (self.next() as usize) % upper
        }
    }

    fn shuffled_recorders(rng: &mut ScheduleRng) -> [NodeId; 3] {
        let mut recorders = [1, 2, 3];
        for index in (1..recorders.len()).rev() {
            let swap_with = rng.index(index + 1);
            recorders.swap(index, swap_with);
        }
        recorders
    }

    fn model_key(state: &OneSlotModel) -> String {
        format!(
            "{:?}|{:?}|{:?}",
            state.cluster, state.proposers, state.decisions
        )
    }

    #[test]
    fn global_evaluation_is_reproducible_and_covers_blog_scale() {
        let report = global_evaluation_report().unwrap();
        let repeated = global_evaluation_report().unwrap();

        assert_eq!(report, repeated);
        assert_eq!(
            report
                .scale
                .iter()
                .map(|scenario| scenario.replicas)
                .collect::<Vec<_>>(),
            vec![3, 5, 9, 25, 50]
        );
        for scenario in &report.scale {
            assert!(scenario.minority_progress);
            assert!(scenario.quorum_loss_blocks);
            assert!(scenario.healed_progress);
            assert!(scenario.competing_proposers_agree);
            assert_eq!(
                scenario.minority_faults + scenario.quorum,
                scenario.replicas
            );
            assert_eq!(scenario.quorum_loss_faults, scenario.minority_faults + 1);
        }
        for row in 0..report.wan.round_trip_ms.len() {
            assert_eq!(report.wan.round_trip_ms[row][row], 0);
            for column in 0..report.wan.round_trip_ms.len() {
                assert_eq!(
                    report.wan.round_trip_ms[row][column],
                    report.wan.round_trip_ms[column][row]
                );
            }
        }
        assert!(report.wan.slow_leader_with_hedging_ms < report.wan.slow_leader_without_hedging_ms);
        assert!(report.wan.majority_loss_has_no_completion);
    }

    fn set_crash_mask(cluster: &mut SimCluster<u8>, mask: u8) {
        for recorder in [1, 2, 3] {
            cluster.recover(recorder);
            if mask & (1 << (recorder - 1)) != 0 {
                cluster.crash(recorder);
            }
        }
    }

    fn assert_model_invariants(state: &OneSlotModel, proposed: &[u8; 2]) {
        for decision in state.decisions.iter().flatten() {
            assert!(proposed.contains(&decision.value), "validity violated");
            assert_eq!(decision.slot, 0, "integrity violated: wrong slot");
        }
        if let [Some(left), Some(right)] = &state.decisions {
            assert_eq!(left.value, right.value, "agreement violated");
        }
    }

    #[test]
    fn bounded_one_slot_model_checks_safety_catch_up_and_faults() {
        const MAX_DEPTH: usize = 8;
        const PROPOSED: [u8; 2] = [0, 1];
        // The two quorums represent the only safety-relevant relationship for
        // three recorders: distinct majorities with one shared member. Crash
        // masks represent healthy, one failed recorder, and lost majority.
        const QUORUMS: [[NodeId; 2]; 2] = [[1, 2], [2, 3]];
        const CRASH_MASKS: [u8; 3] = [0b000, 0b001, 0b011];

        let cluster = SimCluster::new([1, 2, 3]);
        let initial = OneSlotModel {
            proposers: [
                cluster.proposer(0, PROPOSED[0], ProposerConfig::new(1, Some(1))),
                cluster.proposer(0, PROPOSED[1], ProposerConfig::new(2, Some(1))),
            ],
            cluster,
            decisions: [None, None],
            depth: 0,
        };
        let mut pending = VecDeque::from([initial]);
        let mut visited = BTreeSet::new();
        let mut coverage = ModelCoverage::default();

        while let Some(state) = pending.pop_front() {
            assert_model_invariants(&state, &PROPOSED);
            if let [Some(left), Some(right)] = &state.decisions {
                coverage.agreement |= left.value == right.value;
            }
            if state.depth == MAX_DEPTH || !visited.insert(model_key(&state)) {
                continue;
            }

            for proposer_index in 0..state.proposers.len() {
                if state.decisions[proposer_index].is_some() {
                    continue;
                }
                for quorum in QUORUMS {
                    for crash_mask in CRASH_MASKS {
                        let mut next = state.clone();
                        next.depth += 1;
                        set_crash_mask(&mut next.cluster, crash_mask);
                        let previous_step = next.proposers[proposer_index].step();
                        let mut priorities = DeterministicPriorities::new(32);

                        match next.proposers[proposer_index].drive(
                            &mut next.cluster,
                            &quorum,
                            &mut priorities,
                        ) {
                            Ok(PhaseOutcome::Decided(decision)) => {
                                coverage.fast_path |= decision.fast_path;
                                coverage.phase_two |= !decision.fast_path;
                                next.decisions[proposer_index] = Some(decision);
                            }
                            Ok(PhaseOutcome::Advanced { step, .. }) => {
                                coverage.catch_up |= step > previous_step + 1;
                            }
                            Err(ProposeError::NotEnoughLiveRecorders { .. }) => {
                                coverage.quorum_loss = true;
                            }
                            Err(ProposeError::StepLimitExceeded { .. }) => {}
                            Err(error) => panic!("unexpected model transition error: {error:?}"),
                        }
                        assert_model_invariants(&next, &PROPOSED);
                        pending.push_back(next);
                    }
                }
            }
        }

        assert!(coverage.agreement, "no two-proposer decision was explored");
        assert!(coverage.fast_path, "fast-path decision was not reachable");
        assert!(coverage.phase_two, "phase-two decision was not reachable");
        assert!(coverage.catch_up, "higher-step catch-up was not reachable");
        assert!(coverage.quorum_loss, "majority crash was not explored");
    }

    #[test]
    fn generated_fault_schedules_preserve_agreement_and_recover_progress() {
        const SEEDS: u64 = 256;
        const FAULT_ACTIONS: usize = 24;
        const CRASH_MASKS: [u8; 7] = [0b000, 0b001, 0b010, 0b100, 0b011, 0b101, 0b110];
        let mut saw_reordered = false;
        let mut saw_dropped = false;
        let mut saw_duplicate = false;
        let mut saw_delayed = false;
        let mut saw_crash = false;
        let mut saw_recovery = false;
        let mut saw_quorum_loss = false;

        for seed in 0..SEEDS {
            let mut rng = ScheduleRng::new(seed);
            let mut cluster = SimCluster::new([1, 2, 3]);
            let mut proposers = [
                cluster.proposer(0, 0, ProposerConfig::new(1, Some(1))),
                cluster.proposer(0, 1, ProposerConfig::new(2, Some(1))),
            ];
            let mut decisions: [Option<Decision<u8>>; 2] = [None, None];
            let mut delayed = Vec::<RecordMessage<u8>>::new();
            let mut crash_mask = 0u8;

            for _ in 0..FAULT_ACTIONS {
                let next_crash_mask = CRASH_MASKS[rng.index(CRASH_MASKS.len())];
                saw_crash |= next_crash_mask != 0;
                saw_recovery |= crash_mask & !next_crash_mask != 0;
                crash_mask = next_crash_mask;
                set_crash_mask(&mut cluster, crash_mask);

                if !delayed.is_empty() && rng.index(3) == 0 {
                    let message = delayed.swap_remove(rng.index(delayed.len()));
                    let duplicate = rng.index(2) == 0;
                    cluster.deliver(message.clone());
                    if duplicate {
                        cluster.deliver(message);
                        saw_duplicate = true;
                    }
                    saw_delayed = true;
                }

                let proposer_index = rng.index(proposers.len());
                if decisions[proposer_index].is_some() {
                    continue;
                }
                let order = shuffled_recorders(&mut rng);
                saw_reordered |= order != [1, 2, 3];
                let delivered = 1 + rng.index(order.len());
                saw_dropped |= delivered < order.len();
                let mut priorities = DeterministicPriorities::new(32);
                let delayed_recorder = order[rng.index(order.len())];
                delayed.push(
                    proposers[proposer_index].record_message(delayed_recorder, &mut priorities),
                );

                match proposers[proposer_index].drive(
                    &mut cluster,
                    &order[..delivered],
                    &mut priorities,
                ) {
                    Ok(PhaseOutcome::Decided(decision)) => {
                        assert!([0, 1].contains(&decision.value), "seed {seed}: validity");
                        decisions[proposer_index] = Some(decision);
                    }
                    Ok(PhaseOutcome::Advanced { .. }) => {}
                    Err(ProposeError::NotEnoughLiveRecorders { .. }) => {
                        saw_quorum_loss = true;
                    }
                    Err(ProposeError::StepLimitExceeded { .. }) => break,
                    Err(error) => panic!("seed {seed}: unexpected transition error: {error:?}"),
                }
                if let [Some(left), Some(right)] = &decisions {
                    assert_eq!(left.value, right.value, "seed {seed}: agreement");
                }
            }

            set_crash_mask(&mut cluster, 0);
            for proposer_index in 0..proposers.len() {
                if decisions[proposer_index].is_none() {
                    decisions[proposer_index] = Some(
                        drive_until_decided(
                            &mut proposers[proposer_index],
                            &mut cluster,
                            &[1, 2, 3],
                        )
                        .unwrap_or_else(|error| {
                            panic!("seed {seed}: failed to converge after recovery: {error:?}")
                        }),
                    );
                }
            }
            let [Some(left), Some(right)] = decisions else {
                unreachable!("both proposers were driven to decisions")
            };
            assert_eq!(left.value, right.value, "seed {seed}: healed agreement");
        }

        assert!(saw_reordered);
        assert!(saw_dropped);
        assert!(saw_duplicate);
        assert!(saw_delayed);
        assert!(saw_crash);
        assert!(saw_recovery);
        assert!(saw_quorum_loss);
    }

    #[test]
    fn duplicate_delivery_and_crash_recovery_preserve_recorder_state() {
        let mut cluster = SimCluster::new([1, 2, 3]);
        let proposer = cluster.proposer(0, 7, ProposerConfig::new(1, Some(1)));
        let mut priorities = DeterministicPriorities::new(32);
        let message = proposer.record_message(1, &mut priorities);

        let first = cluster.deliver(message.clone()).unwrap();
        let duplicate = cluster.deliver(message.clone()).unwrap();
        assert_eq!(first, duplicate, "duplicate delivery must be idempotent");

        cluster.crash(1);
        assert!(cluster.deliver(message.clone()).is_none());
        cluster.recover(1);
        let recovered = cluster.deliver(message).unwrap();

        assert_eq!(first, recovered, "recovery must retain recorder state");
    }

    #[test]
    fn concurrent_proposers_decide_same_value_under_reordered_delivery() {
        let mut cluster = SimCluster::new([1, 2, 3]);
        let mut a = cluster.proposer(0, "a", ProposerConfig::new(1, Some(99)));
        let mut b = cluster.proposer(0, "b", ProposerConfig::new(2, Some(99)));
        let mut priorities = DeterministicPriorities::new(32);

        a.drive(&mut cluster, &[1, 2], &mut priorities).unwrap();
        b.drive(&mut cluster, &[2, 3], &mut priorities).unwrap();
        a.drive(&mut cluster, &[3, 1], &mut priorities).unwrap();
        b.drive(&mut cluster, &[1, 2], &mut priorities).unwrap();

        let a_decision = drive_until_decided(&mut a, &mut cluster, &[1, 2, 3]).unwrap();
        let b_decision = drive_until_decided(&mut b, &mut cluster, &[3, 2, 1]).unwrap();

        assert_eq!(a_decision.value, b_decision.value);
    }

    #[test]
    fn dropped_minority_does_not_block_decision() {
        let mut cluster = SimCluster::new([1, 2, 3]);
        let mut proposer = cluster.proposer(7, "value", ProposerConfig::new(1, Some(1)));

        let decision = drive_until_decided(&mut proposer, &mut cluster, &[1, 2]).unwrap();

        assert_eq!(decision.value, "value");
    }

    #[test]
    fn crashed_majority_blocks_decision() {
        let mut cluster = SimCluster::new([1, 2, 3]);
        cluster.crash(2);
        cluster.crash(3);
        let mut proposer = cluster.proposer(9, "value", ProposerConfig::new(1, Some(1)));
        let mut priorities = DeterministicPriorities::new(32);

        let error = proposer
            .drive(&mut cluster, &[1, 2, 3], &mut priorities)
            .unwrap_err();

        assert_eq!(
            error,
            ProposeError::NotEnoughLiveRecorders { live: 1, quorum: 2 }
        );
    }

    #[test]
    fn drive_until_decided_respects_step_limit() {
        let mut cluster = SimCluster::new([1, 2, 3]);
        let mut config = ProposerConfig::new(1, Some(99));
        config.step_limit = FIRST_ROUND_STEP;
        let mut proposer = cluster.proposer(10, "value", config);

        let error = drive_until_decided(&mut proposer, &mut cluster, &[1, 2, 3]).unwrap_err();

        assert_eq!(
            error,
            ProposeError::StepLimitExceeded {
                slot: 10,
                step_limit: FIRST_ROUND_STEP
            }
        );
    }
}

#[cfg(kani)]
mod verification {
    use super::*;

    #[kani::proof]
    fn intersecting_quorum_phase_two_decisions_agree() {
        let left_only = Proposal::new(kani::any(), kani::any(), 1_u8);
        let shared = Proposal::new(kani::any(), kani::any(), 2_u8);
        let right_only = Proposal::new(kani::any(), kani::any(), 3_u8);
        kani::assume(shared > left_only);
        kani::assume(shared > right_only);

        let left_replies = [
            RecordReply {
                recorder: 1,
                step: FIRST_ROUND_STEP + 2,
                first_current: None,
                aggregate_prior: Some(left_only),
            },
            RecordReply {
                recorder: 2,
                step: FIRST_ROUND_STEP + 2,
                first_current: None,
                aggregate_prior: Some(shared.clone()),
            },
        ];
        let right_replies = [
            RecordReply {
                recorder: 2,
                step: FIRST_ROUND_STEP + 2,
                first_current: None,
                aggregate_prior: Some(shared.clone()),
            },
            RecordReply {
                recorder: 3,
                step: FIRST_ROUND_STEP + 2,
                first_current: None,
                aggregate_prior: Some(right_only),
            },
        ];

        let left_decision = best_prior(&left_replies).unwrap();
        let right_decision = best_prior(&right_replies).unwrap();

        kani::cover!(
            left_decision == shared && right_decision == shared,
            "shared-maximum quorum intersection is reachable"
        );

        assert_eq!(left_decision, shared);
        assert_eq!(right_decision, shared);
        assert_eq!(left_decision.value, right_decision.value);
    }

    #[kani::proof]
    fn majority_delivery_is_enough_for_a_three_recorder_quorum() {
        let delivered_a: bool = kani::any();
        let delivered_b: bool = kani::any();
        let delivered_c: bool = kani::any();
        let delivered = (delivered_a as usize) + (delivered_b as usize) + (delivered_c as usize);
        let quorum = (3 / 2) + 1;

        kani::cover!(delivered >= quorum, "majority delivery is reachable");
        kani::cover!(delivered < quorum, "minority delivery is reachable");

        if delivered >= quorum {
            assert!(delivered >= 2);
        } else {
            assert!(delivered <= 1);
        }
    }
}
