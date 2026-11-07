use std::collections::BTreeMap;

use raft::{LogEntry, NodeId, RaftNode, Role, Term};

#[derive(Default)]
pub struct Checker {
    leaders: BTreeMap<Term, NodeId>,
    // applied[i] имеет индекс i + 1, узлы применяют только закоммиченное
    applied: Vec<LogEntry>,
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

    pub fn check_apply(&mut self, node: NodeId, entry: &LogEntry) -> Result<(), String> {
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
                Ok(())
            }
            None => Err(format!(
                "node {node} applied index {} but index {} was never applied",
                entry.index,
                self.applied.len() + 1
            )),
        }
    }
}
