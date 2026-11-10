use std::collections::BTreeMap;

use raft::{HardState, LogEntry, NodeId, PersistentState, RaftNode, Role, Term};

#[derive(Default)]
pub struct Checker {
    leaders: BTreeMap<Term, NodeId>,
    // applied[i] имеет индекс i + 1, узлы применяют только закоммиченное
    applied: Vec<LogEntry>,
    // первым о коммите узнаёт лидер, поэтому это term, в котором запись закоммичена
    commit_terms: Vec<Term>,
    terms: BTreeMap<NodeId, Term>,
    votes: BTreeMap<(NodeId, Term), NodeId>,
}

impl Checker {
    pub fn new() -> Checker {
        Checker::default()
    }

    pub fn leaders_seen(&self) -> usize {
        self.leaders.len()
    }

    pub fn applied(&self) -> &[LogEntry] {
        &self.applied
    }

    pub fn check_election_safety(&mut self, node: &RaftNode) -> Result<bool, String> {
        if node.role() != Role::Leader {
            return Ok(false);
        }
        match self.leaders.get(&node.term()) {
            Some(&leader) if leader != node.id() => Err(format!(
                "Election Safety: nodes {leader} and {} are both leaders in term {}",
                node.id(),
                node.term()
            )),
            Some(_) => Ok(false),
            None => {
                self.leaders.insert(node.term(), node.id());
                Ok(true)
            }
        }
    }

    pub fn check_apply(
        &mut self,
        node: NodeId,
        term: Term,
        entry: &LogEntry,
    ) -> Result<(), String> {
        let position = entry.index as usize - 1;
        match self.applied.get(position) {
            Some(known) if known != entry => Err(format!(
                "State Machine Safety: node {node} applied {entry:?} at index {}, \
                 but {known:?} was applied there before",
                entry.index
            )),
            Some(_) => Ok(()),
            None if position == self.applied.len() => {
                self.applied.push(entry.clone());
                self.commit_terms.push(term);
                Ok(())
            }
            None => Err(format!(
                "node {node} applied index {} but index {} was never applied",
                entry.index,
                self.applied.len() + 1
            )),
        }
    }

    pub fn check_leader_completeness(&self, node: &RaftNode) -> Result<(), String> {
        if node.role() != Role::Leader {
            return Ok(());
        }
        for (entry, &commit_term) in self.applied.iter().zip(&self.commit_terms) {
            // лидер старого term не обязан знать о более поздних коммитах
            if commit_term > node.term() {
                continue;
            }
            if node.log().get(entry.index) != Some(entry) {
                return Err(format!(
                    "Leader Completeness: leader {} of term {} has {:?} at index {}, \
                     but {entry:?} was committed in term {commit_term}",
                    node.id(),
                    node.term(),
                    node.log().get(entry.index),
                    entry.index
                ));
            }
        }
        Ok(())
    }

    pub fn check_persistent_state(&mut self, node: &RaftNode) -> Result<(), String> {
        let last_term = self.terms.insert(node.id(), node.term()).unwrap_or(0);
        if node.term() < last_term {
            return Err(format!(
                "term of node {} went back from {last_term} to {}",
                node.id(),
                node.term()
            ));
        }
        if let Some(candidate) = node.voted_for() {
            let first_vote = *self
                .votes
                .entry((node.id(), node.term()))
                .or_insert(candidate);
            if first_vote != candidate {
                return Err(format!(
                    "node {} voted for both {first_vote} and {candidate} in term {}",
                    node.id(),
                    node.term()
                ));
            }
        }
        Ok(())
    }
}

pub fn check_durability(node: &RaftNode, disk: &PersistentState) -> Result<(), String> {
    let hard_state = HardState {
        term: node.term(),
        voted_for: node.voted_for(),
    };
    if disk.hard_state != hard_state {
        return Err(format!(
            "node {} has {hard_state:?} in memory but {:?} on disk",
            node.id(),
            disk.hard_state
        ));
    }
    if disk.log != node.log().entries() {
        return Err(format!(
            "log of node {} on disk differs from memory",
            node.id()
        ));
    }
    Ok(())
}

pub fn check_log_matching(a: &RaftNode, b: &RaftNode) -> Result<(), String> {
    let mut prefix_equal = true;
    for (entry_a, entry_b) in a.log().entries().iter().zip(b.log().entries()) {
        if entry_a != entry_b {
            prefix_equal = false;
        }
        if entry_a.term == entry_b.term && !prefix_equal {
            return Err(format!(
                "Log Matching: nodes {} and {} both have term {} at index {}, \
                 but their logs differ at or before it",
                a.id(),
                b.id(),
                entry_a.term,
                entry_a.index
            ));
        }
    }
    Ok(())
}
