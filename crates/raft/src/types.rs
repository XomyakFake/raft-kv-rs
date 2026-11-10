use serde::{Deserialize, Serialize};

pub type NodeId = u64;
pub type Term = u64;
// нумерация с 1, индекс 0 значит, что записей нет
pub type LogIndex = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Payload {
    // §8 пустая запись, с которой новый лидер начинает свой term
    Noop,
    Data(Vec<u8>),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    pub term: Term,
    pub index: LogIndex,
    pub payload: Payload,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct HardState {
    pub term: Term,
    pub voted_for: Option<NodeId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Message {
    RequestVote {
        term: Term,
        candidate_id: NodeId,
        last_log_index: LogIndex,
        last_log_term: Term,
    },
    RequestVoteResponse {
        term: Term,
        vote_granted: bool,
    },
    AppendEntries {
        term: Term,
        leader_id: NodeId,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<LogEntry>,
        leader_commit: LogIndex,
    },
    // в статье ответ это только term и success, здесь ответы асинхронные,
    // поэтому follower сам говорит, к какому месту лога относится ответ
    AppendEntriesResponse {
        term: Term,
        success: bool,
        // при success лог follower совпадает с лидером до этого индекса
        match_index: LogIndex,
        // при отказе с какого индекса лидеру пробовать снова
        next_index_hint: LogIndex,
    },
}

impl Message {
    pub fn term(&self) -> Term {
        match self {
            Message::RequestVote { term, .. }
            | Message::RequestVoteResponse { term, .. }
            | Message::AppendEntries { term, .. }
            | Message::AppendEntriesResponse { term, .. } => *term,
        }
    }
}

// все тайминги в тиках, длину тика задаёт вызывающий код
#[derive(Debug, Clone)]
pub struct Config {
    pub election_timeout_min: u64,
    pub election_timeout_max: u64,
    pub heartbeat_interval: u64,
    pub max_entries_per_message: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            election_timeout_min: 15,
            election_timeout_max: 30,
            heartbeat_interval: 5,
            max_entries_per_message: 64,
        }
    }
}
