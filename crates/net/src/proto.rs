use raft::{LogIndex, Message, NodeId, Term};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Request {
    // ответа в это соединение нет, ответ Raft придёт отдельным сообщением
    Raft { from: NodeId, msg: Message },
    Command(kv::Command),
    Status,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Reply {
    Done(kv::Response),
    NotLeader { leader_addr: Option<String> },
    Failed(String),
    Status(NodeStatus),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeStatus {
    pub id: NodeId,
    pub role: String,
    pub term: Term,
    pub leader_id: Option<NodeId>,
    pub last_log_index: LogIndex,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
}
