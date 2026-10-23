use std::collections::BTreeSet;

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use crate::log::RaftLog;
use crate::storage::PersistentState;
use crate::types::{Config, HardState, LogIndex, Message, NodeId, Role, Term};

#[derive(Debug, Default)]
pub struct Output {
    pub hard_state: Option<HardState>,
    // отправлять только после того, как hard_state и лог сохранены на диск
    pub messages: Vec<(NodeId, Message)>,
}

pub struct RaftNode {
    id: NodeId,
    peers: Vec<NodeId>,
    config: Config,
    // свой генератор с seed, чтобы прогон симулятора повторялся
    rng: StdRng,

    current_term: Term,
    voted_for: Option<NodeId>,
    log: RaftLog,
    // что уже отдано на сохранение, по нему видно, изменились ли term и голос
    saved_hard_state: HardState,

    role: Role,
    leader_id: Option<NodeId>,
    election_elapsed: u64,
    election_timeout: u64,
    heartbeat_elapsed: u64,
    votes: BTreeSet<NodeId>,

    out: Output,
}

impl RaftNode {
    pub fn new(
        id: NodeId,
        peers: Vec<NodeId>,
        config: Config,
        seed: u64,
        state: PersistentState,
    ) -> Self {
        assert!(
            !peers.contains(&id),
            "peers must not contain the node itself"
        );
        assert!(config.election_timeout_min <= config.election_timeout_max);
        assert!(config.heartbeat_interval < config.election_timeout_min);
        let mut node = RaftNode {
            id,
            peers,
            config,
            rng: StdRng::seed_from_u64(seed),
            current_term: state.hard_state.term,
            voted_for: state.hard_state.voted_for,
            log: RaftLog::new(state.log),
            saved_hard_state: state.hard_state,
            role: Role::Follower,
            leader_id: None,
            election_elapsed: 0,
            election_timeout: 0,
            heartbeat_elapsed: 0,
            votes: BTreeSet::new(),
            out: Output::default(),
        };
        node.reset_election_timer();
        node
    }

    pub fn id(&self) -> NodeId {
        self.id
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn term(&self) -> Term {
        self.current_term
    }

    pub fn voted_for(&self) -> Option<NodeId> {
        self.voted_for
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    pub fn log(&self) -> &RaftLog {
        &self.log
    }

    pub fn election_timeout(&self) -> u64 {
        self.election_timeout
    }

    pub fn tick(&mut self) -> Output {
        if self.role == Role::Leader {
            self.heartbeat_elapsed += 1;
            if self.heartbeat_elapsed >= self.config.heartbeat_interval {
                self.heartbeat_elapsed = 0;
                self.broadcast_heartbeat();
            }
        } else {
            self.election_elapsed += 1;
            if self.election_elapsed >= self.election_timeout {
                self.start_election();
            }
        }
        self.take_output()
    }

    pub fn step(&mut self, from: NodeId, msg: Message) -> Output {
        // §5.1 больший term в любом сообщении переводит узел в follower
        if msg.term() > self.current_term {
            self.become_follower(msg.term());
        }
        match msg {
            Message::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => self.handle_request_vote(term, candidate_id, last_log_index, last_log_term),
            Message::RequestVoteResponse { term, vote_granted } => {
                self.handle_vote_response(from, term, vote_granted)
            }
            Message::AppendEntries {
                term, leader_id, ..
            } => self.handle_append_entries(term, leader_id),
            Message::AppendEntriesResponse { .. } => {}
        }
        self.take_output()
    }

    fn majority(&self) -> usize {
        let cluster_size = self.peers.len() + 1;
        cluster_size / 2 + 1
    }

    fn reset_election_timer(&mut self) {
        self.election_elapsed = 0;
        // §5.2 случайный таймаут, чтобы узлы не начинали выборы одновременно
        self.election_timeout = self
            .rng
            .gen_range(self.config.election_timeout_min..=self.config.election_timeout_max);
    }

    fn send(&mut self, to: NodeId, msg: Message) {
        self.out.messages.push((to, msg));
    }

    fn take_output(&mut self) -> Output {
        let hard_state = HardState {
            term: self.current_term,
            voted_for: self.voted_for,
        };
        if hard_state != self.saved_hard_state {
            self.saved_hard_state = hard_state;
            self.out.hard_state = Some(hard_state);
        }
        std::mem::take(&mut self.out)
    }

    fn become_follower(&mut self, term: Term) {
        if term > self.current_term {
            self.current_term = term;
            // в новом term мы ещё ни за кого не голосовали
            self.voted_for = None;
            self.leader_id = None;
        }
        if self.role == Role::Leader {
            // лидер таймер выборов не вёл, запускаем его заново
            self.reset_election_timer();
        }
        self.role = Role::Follower;
    }

    fn start_election(&mut self) {
        self.current_term += 1;
        self.role = Role::Candidate;
        self.voted_for = Some(self.id);
        self.leader_id = None;
        self.votes.clear();
        self.votes.insert(self.id);
        self.reset_election_timer();

        if self.votes.len() >= self.majority() {
            // в кластере из одного узла своего голоса достаточно
            self.become_leader();
            return;
        }
        let msg = Message::RequestVote {
            term: self.current_term,
            candidate_id: self.id,
            last_log_index: self.log.last_index(),
            last_log_term: self.log.last_term(),
        };
        for peer in self.peers.clone() {
            self.send(peer, msg.clone());
        }
    }

    fn handle_request_vote(
        &mut self,
        term: Term,
        candidate_id: NodeId,
        last_log_index: LogIndex,
        last_log_term: Term,
    ) {
        // §5.4.1 election restriction, голосуем только за кандидата с не более старым логом,
        // сравниваем term последней записи, при равенстве длину лога
        let log_up_to_date = last_log_term > self.log.last_term()
            || (last_log_term == self.log.last_term() && last_log_index >= self.log.last_index());
        // один голос на term, повторный запрос от того же кандидата подтверждаем
        let can_vote = self.voted_for.is_none() || self.voted_for == Some(candidate_id);
        // меньший term значит кандидат отстал, больший уже обработан в step
        let vote_granted = term == self.current_term && can_vote && log_up_to_date;

        if vote_granted {
            self.voted_for = Some(candidate_id);
            self.reset_election_timer();
        }
        self.send(
            candidate_id,
            Message::RequestVoteResponse {
                term: self.current_term,
                vote_granted,
            },
        );
    }

    fn handle_vote_response(&mut self, from: NodeId, term: Term, vote_granted: bool) {
        if self.role != Role::Candidate || term != self.current_term || !vote_granted {
            return;
        }
        self.votes.insert(from);
        if self.votes.len() >= self.majority() {
            self.become_leader();
        }
    }

    fn become_leader(&mut self) {
        self.role = Role::Leader;
        self.leader_id = Some(self.id);
        self.heartbeat_elapsed = 0;
        self.broadcast_heartbeat();
    }

    fn broadcast_heartbeat(&mut self) {
        let msg = Message::AppendEntries {
            term: self.current_term,
            leader_id: self.id,
            prev_log_index: self.log.last_index(),
            prev_log_term: self.log.last_term(),
            entries: Vec::new(),
            leader_commit: 0,
        };
        for peer in self.peers.clone() {
            self.send(peer, msg.clone());
        }
    }

    fn handle_append_entries(&mut self, term: Term, leader_id: NodeId) {
        if term < self.current_term {
            // отвечаем своим term, чтобы устаревший лидер ушёл в follower
            self.send(
                leader_id,
                Message::AppendEntriesResponse {
                    term: self.current_term,
                    success: false,
                    match_index: 0,
                    next_index_hint: 0,
                },
            );
            return;
        }
        // §5.2 кандидат признаёт лидера своего term
        self.become_follower(term);
        self.leader_id = Some(leader_id);
        self.reset_election_timer();
    }
}
