mod common;

use std::collections::VecDeque;

use common::config;
use raft::{
    persist, LogEntry, MemStorage, Message, NodeId, Output, Payload, PersistentState, RaftNode,
    Role,
};

struct Cluster {
    nodes: Vec<Option<RaftNode>>,
    disks: Vec<MemStorage>,
    applied: Vec<Vec<LogEntry>>,
    queue: VecDeque<(NodeId, NodeId, Message)>,
}

impl Cluster {
    fn new(size: u64) -> Self {
        let mut cluster = Cluster {
            nodes: Vec::new(),
            disks: Vec::new(),
            applied: Vec::new(),
            queue: VecDeque::new(),
        };
        // start считает соседей по числу мест, поэтому сначала создаём все места
        for _ in 1..=size {
            cluster.disks.push(MemStorage::new());
            cluster.applied.push(Vec::new());
            cluster.nodes.push(None);
        }
        for id in 1..=size {
            cluster.start(id, PersistentState::default());
        }
        cluster
    }

    fn size(&self) -> u64 {
        self.nodes.len() as u64
    }

    fn start(&mut self, id: NodeId, state: PersistentState) {
        let peers = (1..=self.size()).filter(|&p| p != id).collect();
        let node = RaftNode::new(id, peers, config(), id, state);
        self.nodes[id as usize - 1] = Some(node);
    }

    fn crash(&mut self, id: NodeId) {
        self.nodes[id as usize - 1] = None;
        // state machine живёт в памяти и при падении теряется
        self.applied[id as usize - 1].clear();
    }

    fn restart(&mut self, id: NodeId) {
        let state = self.disks[id as usize - 1].state().clone();
        self.start(id, state);
    }

    fn node(&self, id: NodeId) -> &RaftNode {
        self.nodes[id as usize - 1].as_ref().expect("node is down")
    }

    fn handle_output(&mut self, id: NodeId, out: Output) {
        let i = id as usize - 1;
        persist(&mut self.disks[i], &out).unwrap();
        for (to, msg) in out.messages {
            self.queue.push_back((id, to, msg));
        }
        self.applied[i].extend(out.committed);
    }

    fn deliver_all(&mut self) {
        while let Some((from, to, msg)) = self.queue.pop_front() {
            if let Some(node) = self.nodes[to as usize - 1].as_mut() {
                let out = node.step(from, msg);
                self.handle_output(to, out);
            }
        }
    }

    fn tick(&mut self) {
        for id in 1..=self.size() {
            if let Some(node) = self.nodes[id as usize - 1].as_mut() {
                let out = node.tick();
                self.handle_output(id, out);
            }
        }
        self.deliver_all();
    }

    fn leader(&self) -> Option<NodeId> {
        let leaders: Vec<NodeId> = self
            .nodes
            .iter()
            .flatten()
            .filter(|n| n.role() == Role::Leader)
            .map(|n| n.id())
            .collect();
        assert!(leaders.len() <= 1, "several leaders: {leaders:?}");
        leaders.first().copied()
    }

    fn wait_for_leader(&mut self) -> NodeId {
        for _ in 0..200 {
            self.tick();
            if let Some(leader) = self.leader() {
                return leader;
            }
        }
        panic!("no leader elected");
    }

    fn propose(&mut self, id: NodeId, data: &[u8]) {
        let node = self.nodes[id as usize - 1].as_mut().unwrap();
        let (_, out) = node.propose(data.to_vec()).unwrap();
        self.handle_output(id, out);
        self.deliver_all();
    }
}

fn data_of(entries: &[LogEntry]) -> Vec<Vec<u8>> {
    entries
        .iter()
        .filter_map(|e| match &e.payload {
            Payload::Data(data) => Some(data.clone()),
            Payload::Noop => None,
        })
        .collect()
}

#[test]
fn cluster_elects_exactly_one_leader() {
    let mut cluster = Cluster::new(3);
    let leader = cluster.wait_for_leader();
    for _ in 0..100 {
        cluster.tick();
    }
    assert_eq!(cluster.leader(), Some(leader));
    let term = cluster.node(leader).term();
    for id in 1..=3 {
        assert_eq!(cluster.node(id).term(), term);
        assert_eq!(cluster.node(id).leader_id(), Some(leader));
    }
}

#[test]
fn command_is_applied_on_every_node() {
    let mut cluster = Cluster::new(3);
    let leader = cluster.wait_for_leader();
    cluster.propose(leader, b"a");
    cluster.propose(leader, b"b");
    for _ in 0..10 {
        cluster.tick();
    }
    for id in 1..=3 {
        assert_eq!(
            data_of(&cluster.applied[id as usize - 1]),
            vec![b"a".to_vec(), b"b".to_vec()],
            "node {id}"
        );
    }
}

#[test]
fn new_leader_is_elected_after_leader_crash() {
    let mut cluster = Cluster::new(3);
    let old_leader = cluster.wait_for_leader();
    cluster.propose(old_leader, b"a");
    cluster.crash(old_leader);

    let new_leader = cluster.wait_for_leader();
    assert_ne!(new_leader, old_leader);
    assert!(cluster.node(new_leader).term() > 1);
    cluster.propose(new_leader, b"b");
    assert_eq!(
        data_of(&cluster.applied[new_leader as usize - 1]),
        vec![b"a".to_vec(), b"b".to_vec()]
    );
}

#[test]
fn restarted_node_recovers_from_disk_and_catches_up() {
    let mut cluster = Cluster::new(3);
    let leader = cluster.wait_for_leader();
    let follower = (1..=3).find(|&id| id != leader).unwrap();
    cluster.propose(leader, b"a");
    for _ in 0..10 {
        cluster.tick();
    }

    cluster.crash(follower);
    cluster.propose(leader, b"b");
    cluster.propose(leader, b"c");

    cluster.restart(follower);
    assert_eq!(cluster.node(follower).term(), cluster.node(leader).term());
    assert_eq!(
        data_of(cluster.node(follower).log().entries()),
        vec![b"a".to_vec()]
    );
    assert!(cluster.applied[follower as usize - 1].is_empty());

    for _ in 0..20 {
        cluster.tick();
    }
    assert_eq!(
        data_of(&cluster.applied[follower as usize - 1]),
        vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
    );
    assert_eq!(
        cluster.leader(),
        Some(leader),
        "restart must not break leadership"
    );
}

#[test]
fn cluster_survives_full_restart() {
    let mut cluster = Cluster::new(3);
    let leader = cluster.wait_for_leader();
    cluster.propose(leader, b"a");
    cluster.propose(leader, b"b");
    for id in 1..=3 {
        cluster.crash(id);
    }
    for id in 1..=3 {
        cluster.restart(id);
    }
    let leader = cluster.wait_for_leader();
    for _ in 0..10 {
        cluster.tick();
    }
    // новый лидер коммитит свою no-op запись, а с ней и старые записи
    for id in 1..=3 {
        assert_eq!(
            data_of(&cluster.applied[id as usize - 1]),
            vec![b"a".to_vec(), b"b".to_vec()],
            "node {id}"
        );
    }
    assert!(cluster.node(leader).term() >= 2);
}
