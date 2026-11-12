use std::collections::{BTreeMap, BTreeSet};

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use crate::log::RaftLog;
use crate::storage::PersistentState;
use crate::types::{Config, HardState, LogEntry, LogIndex, Message, NodeId, Payload, Role, Term};

#[derive(Debug, Default)]
pub struct Output {
    pub hard_state: Option<HardState>,
    pub truncate_from: Option<LogIndex>,
    pub append: Vec<LogEntry>,
    // отправлять только после того, как hard_state и лог сохранены на диск
    pub messages: Vec<(NodeId, Message)>,
    // каждая закоммиченная запись выдаётся ровно один раз, по порядку индексов
    pub committed: Vec<LogEntry>,
}

#[derive(Debug, PartialEq, Eq)]
pub struct NotLeader {
    pub leader_hint: Option<NodeId>,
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
    commit_index: LogIndex,
    last_applied: LogIndex,
    election_elapsed: u64,
    election_timeout: u64,
    heartbeat_elapsed: u64,
    votes: BTreeSet<NodeId>,

    // BTreeMap ради фиксированного порядка обхода, иначе симулятор не детерминирован
    next_index: BTreeMap<NodeId, LogIndex>,
    match_index: BTreeMap<NodeId, LogIndex>,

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
        assert!(config.max_entries_per_message > 0);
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
            // commitIndex не хранится на диске, после рестарта узел узнаёт его
            // от лидера и применяет лог заново
            commit_index: 0,
            last_applied: 0,
            election_elapsed: 0,
            election_timeout: 0,
            heartbeat_elapsed: 0,
            votes: BTreeSet::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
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

    pub fn commit_index(&self) -> LogIndex {
        self.commit_index
    }

    pub fn last_applied(&self) -> LogIndex {
        self.last_applied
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
                self.broadcast_append_entries();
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
        // состав кластера фиксирован, сообщения от чужих узлов игнорируем
        if !self.peers.contains(&from) {
            return self.take_output();
        }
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
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            } => self.handle_append_entries(
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
            ),
            Message::AppendEntriesResponse {
                term,
                success,
                match_index,
                next_index_hint,
            } => self.handle_append_response(from, term, success, match_index, next_index_hint),
        }
        self.take_output()
    }

    pub fn propose(&mut self, data: Vec<u8>) -> Result<(LogIndex, Output), NotLeader> {
        if self.role != Role::Leader {
            return Err(NotLeader {
                leader_hint: self.leader_id,
            });
        }
        let index = self.log.last_index() + 1;
        self.append_entry(LogEntry {
            term: self.current_term,
            index,
            payload: Payload::Data(data),
        });
        self.broadcast_append_entries();
        // в кластере из одного узла запись закоммичена сразу
        self.advance_commit_index();
        Ok((index, self.take_output()))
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

    // лог меняется только через эти две функции, так каждое изменение попадает и на диск
    fn append_entry(&mut self, entry: LogEntry) {
        self.out.append.push(entry.clone());
        self.log.append(entry);
    }

    fn truncate_log(&mut self, from: LogIndex) {
        // на диске truncate выполняется раньше append, здесь порядок тот же
        debug_assert!(self.out.append.is_empty());
        self.log.truncate_from(from);
        self.out.truncate_from = Some(from);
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
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            let entry = self
                .log
                .get(self.last_applied)
                .expect("committed entry is in the log");
            self.out.committed.push(entry.clone());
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
        let next = self.log.last_index() + 1;
        for &peer in &self.peers {
            self.next_index.insert(peer, next);
            self.match_index.insert(peer, 0);
        }
        // §8 no-op запись своего term. Записи прошлых term напрямую не коммитятся (§5.4.2),
        // а вместе с этой закоммитится всё, что стоит перед ней
        self.append_entry(LogEntry {
            term: self.current_term,
            index: next,
            payload: Payload::Noop,
        });
        self.broadcast_append_entries();
        self.advance_commit_index();
    }

    fn broadcast_append_entries(&mut self) {
        for peer in self.peers.clone() {
            self.send_append_entries(peer);
        }
    }

    fn send_append_entries(&mut self, peer: NodeId) {
        let next = self.next_index[&peer];
        let prev_log_index = next - 1;
        let prev_log_term = self
            .log
            .term_at(prev_log_index)
            .expect("next_index never points past the end of the log");
        let entries = self
            .log
            .entries_from(next, self.config.max_entries_per_message)
            .to_vec();
        self.send(
            peer,
            Message::AppendEntries {
                term: self.current_term,
                leader_id: self.id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
            },
        );
    }

    fn handle_append_entries(
        &mut self,
        term: Term,
        leader_id: NodeId,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<LogEntry>,
        leader_commit: LogIndex,
    ) {
        if term < self.current_term {
            // отвечаем своим term, чтобы устаревший лидер ушёл в follower
            self.reply_append(leader_id, false, 0, 0);
            return;
        }
        // §5.2 кандидат признаёт лидера своего term
        self.become_follower(term);
        self.leader_id = Some(leader_id);
        self.reset_election_timer();

        // §5.3 consistency check по prevLogIndex и prevLogTerm
        if self.log.term_at(prev_log_index) != Some(prev_log_term) {
            // подсказка для отката nextIndex, при коротком логе сразу на его конец
            let hint = prev_log_index.min(self.log.last_index() + 1);
            self.reply_append(leader_id, false, 0, hint);
            return;
        }

        let last_new_index = prev_log_index + entries.len() as LogIndex;
        for entry in entries {
            match self.log.term_at(entry.index) {
                // запись уже есть, это повтор сообщения
                Some(existing_term) if existing_term == entry.term => {}
                // §5.3 конфликт, удаляем эту запись и всё после неё
                Some(_) => {
                    // закоммиченную запись удалять нельзя, лучше упасть
                    assert!(entry.index > self.commit_index, "committed entry removed");
                    self.truncate_log(entry.index);
                    self.append_entry(entry);
                }
                None => self.append_entry(entry),
            }
        }
        // рис. 2, commitIndex = min(leaderCommit, индекс последней новой записи),
        // а не конец своего лога, там могут лежать несверенные записи
        let new_commit = leader_commit.min(last_new_index);
        if new_commit > self.commit_index {
            self.commit_index = new_commit;
        }
        self.reply_append(leader_id, true, last_new_index, 0);
    }

    fn reply_append(
        &mut self,
        to: NodeId,
        success: bool,
        match_index: LogIndex,
        next_index_hint: LogIndex,
    ) {
        self.send(
            to,
            Message::AppendEntriesResponse {
                term: self.current_term,
                success,
                match_index,
                next_index_hint,
            },
        );
    }

    fn handle_append_response(
        &mut self,
        from: NodeId,
        term: Term,
        success: bool,
        match_index: LogIndex,
        next_index_hint: LogIndex,
    ) {
        if self.role != Role::Leader || term != self.current_term {
            return;
        }
        let known_match = self.match_index[&from];
        let next = self.next_index[&from];

        if success {
            // ответы могут прийти не по порядку, поэтому matchIndex только растёт
            let new_match = known_match.max(match_index);
            let new_next = next.max(new_match + 1);
            self.match_index.insert(from, new_match);
            self.next_index.insert(from, new_next);
            self.advance_commit_index();
            if new_next <= self.log.last_index() {
                self.send_append_entries(from);
            }
        } else {
            // §5.3 откат nextIndex. Ниже matchIndex + 1 не опускаемся, такой отказ устарел
            let new_next = next.min(next_index_hint).max(known_match + 1);
            if new_next < next {
                self.next_index.insert(from, new_next);
                self.send_append_entries(from);
            }
        }
    }

    fn advance_commit_index(&mut self) {
        // у самого лидера совпадает весь лог
        let mut matched: Vec<LogIndex> = self.match_index.values().copied().collect();
        matched.push(self.log.last_index());
        // по убыванию, тогда matched[majority - 1] есть хотя бы у majority узлов
        matched.sort_unstable_by(|a, b| b.cmp(a));
        let majority_index = matched[self.majority() - 1];

        // §5.4.2 и рис. 8, по числу реплик коммитим только запись текущего term,
        // запись старого term даже на большинстве ещё может быть перезаписана
        if majority_index > self.commit_index
            && self.log.term_at(majority_index) == Some(self.current_term)
        {
            self.commit_index = majority_index;
        }
    }
}
