#![allow(dead_code)]

use raft::{
    Config, HardState, LogEntry, Message, NodeId, Output, Payload, PersistentState, RaftNode, Term,
};

pub fn config() -> Config {
    Config {
        election_timeout_min: 10,
        election_timeout_max: 20,
        heartbeat_interval: 3,
        max_entries_per_message: 64,
    }
}

// запись i получает term terms[i - 1]
pub fn log_with_terms(terms: &[Term]) -> Vec<LogEntry> {
    terms
        .iter()
        .enumerate()
        .map(|(i, &term)| LogEntry {
            term,
            index: i as u64 + 1,
            payload: Payload::Data(vec![term as u8, i as u8]),
        })
        .collect()
}

pub fn new_node(id: NodeId, cluster_size: u64) -> RaftNode {
    node_with_state(id, cluster_size, 0, None, &[])
}

pub fn node_with_state(
    id: NodeId,
    cluster_size: u64,
    term: Term,
    voted_for: Option<NodeId>,
    log_terms: &[Term],
) -> RaftNode {
    let peers = (1..=cluster_size).filter(|&p| p != id).collect();
    let state = PersistentState {
        hard_state: HardState { term, voted_for },
        log: log_with_terms(log_terms),
    };
    RaftNode::new(id, peers, config(), id, state)
}

pub fn start_election(node: &mut RaftNode) -> Output {
    let term = node.term();
    for _ in 0..=config().election_timeout_max {
        let out = node.tick();
        if node.term() > term {
            return out;
        }
    }
    panic!("node did not start election");
}

pub fn vote(term: Term, vote_granted: bool) -> Message {
    Message::RequestVoteResponse { term, vote_granted }
}

pub fn request_vote(
    term: Term,
    candidate_id: NodeId,
    last_log_index: u64,
    last_log_term: Term,
) -> Message {
    Message::RequestVote {
        term,
        candidate_id,
        last_log_index,
        last_log_term,
    }
}

pub fn message_to(out: &Output, to: NodeId) -> &Message {
    let found: Vec<_> = out.messages.iter().filter(|(id, _)| *id == to).collect();
    assert_eq!(found.len(), 1, "expected one message to {to}: {out:?}");
    &found[0].1
}

pub fn make_leader(node: &mut RaftNode, cluster_size: u64) -> Output {
    start_election(node);
    let term = node.term();
    let id = node.id();
    for peer in (1..=cluster_size).filter(|&p| p != id) {
        let out = node.step(peer, vote(term, true));
        if node.role() == raft::Role::Leader {
            return out;
        }
    }
    panic!("node did not become leader");
}

pub fn append_entries(
    term: Term,
    leader_id: NodeId,
    prev_log_index: u64,
    prev_log_term: Term,
    entries: Vec<LogEntry>,
    leader_commit: u64,
) -> Message {
    Message::AppendEntries {
        term,
        leader_id,
        prev_log_index,
        prev_log_term,
        entries,
        leader_commit,
    }
}

pub fn append_ok(term: Term, match_index: u64) -> Message {
    Message::AppendEntriesResponse {
        term,
        success: true,
        match_index,
        next_index_hint: 0,
    }
}

pub fn append_rejected(term: Term, next_index_hint: u64) -> Message {
    Message::AppendEntriesResponse {
        term,
        success: false,
        match_index: 0,
        next_index_hint,
    }
}

pub struct SentAppend {
    pub term: Term,
    pub prev_log_index: u64,
    pub prev_log_term: Term,
    pub entries: Vec<LogEntry>,
    pub leader_commit: u64,
}

pub fn sent_append(out: &Output, to: NodeId) -> SentAppend {
    match message_to(out, to) {
        Message::AppendEntries {
            term,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit,
            ..
        } => SentAppend {
            term: *term,
            prev_log_index: *prev_log_index,
            prev_log_term: *prev_log_term,
            entries: entries.clone(),
            leader_commit: *leader_commit,
        },
        other => panic!("expected AppendEntries, got {other:?}"),
    }
}

pub fn indexes(entries: &[LogEntry]) -> Vec<u64> {
    entries.iter().map(|e| e.index).collect()
}

pub fn log_terms(node: &RaftNode) -> Vec<Term> {
    node.log().entries().iter().map(|e| e.term).collect()
}
