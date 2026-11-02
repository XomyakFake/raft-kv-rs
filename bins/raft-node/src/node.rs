use std::collections::BTreeMap;
use std::io;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::time::{Duration, Instant};

use kv::{Command, KvStore};
use net::{NodeStatus, PeerSender, Reply, Request};
use raft::{LogEntry, LogIndex, Message, NodeId, Output, Payload, RaftNode, Role, Term};
use wal::WalStorage;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);

pub enum Event {
    Raft {
        from: NodeId,
        msg: Message,
    },
    Command {
        command: Command,
        reply: Sender<Reply>,
    },
    Status {
        reply: Sender<Reply>,
    },
}

pub fn handle_request(request: Request, events: &Sender<Event>) -> Option<Reply> {
    match request {
        Request::Raft { from, msg } => {
            let _ = events.send(Event::Raft { from, msg });
            None
        }
        Request::Command(command) => Some(ask(events, |reply| Event::Command { command, reply })),
        Request::Status => Some(ask(events, |reply| Event::Status { reply })),
    }
}

fn ask(events: &Sender<Event>, make_event: impl FnOnce(Sender<Reply>) -> Event) -> Reply {
    let (reply_tx, reply_rx) = mpsc::channel();
    if events.send(make_event(reply_tx)).is_err() {
        return Reply::Failed("node is shutting down".to_string());
    }
    match reply_rx.recv_timeout(REQUEST_TIMEOUT) {
        Ok(reply) => reply,
        Err(_) => Reply::Failed("command was not committed in time".to_string()),
    }
}

struct Pending {
    term: Term,
    reply: Sender<Reply>,
}

pub struct Node {
    raft: RaftNode,
    storage: WalStorage,
    kv: KvStore,
    addrs: BTreeMap<NodeId, String>,
    peers: BTreeMap<NodeId, PeerSender>,
    pending: BTreeMap<LogIndex, Pending>,
    last_seen: (Role, Term),
}

impl Node {
    pub fn new(raft: RaftNode, storage: WalStorage, addrs: BTreeMap<NodeId, String>) -> Node {
        let id = raft.id();
        let peers = addrs
            .iter()
            .filter(|(&peer_id, _)| peer_id != id)
            .map(|(&peer_id, addr)| (peer_id, PeerSender::spawn(id, addr.clone())))
            .collect();
        let last_seen = (raft.role(), raft.term());
        Node {
            raft,
            storage,
            kv: KvStore::new(),
            addrs,
            peers,
            pending: BTreeMap::new(),
            last_seen,
        }
    }

    pub fn run(mut self, events: Receiver<Event>, tick: Duration) -> io::Result<()> {
        let mut next_tick = Instant::now() + tick;
        loop {
            let now = Instant::now();
            if now >= next_tick {
                next_tick = now + tick;
                let out = self.raft.tick();
                self.handle_output(out)?;
                continue;
            }
            match events.recv_timeout(next_tick - now) {
                Ok(event) => self.handle_event(event)?,
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return Ok(()),
            }
        }
    }

    fn handle_event(&mut self, event: Event) -> io::Result<()> {
        match event {
            Event::Raft { from, msg } => {
                if !self.peers.contains_key(&from) {
                    return Ok(());
                }
                let out = self.raft.step(from, msg);
                self.handle_output(out)
            }
            Event::Command { command, reply } => match self.raft.propose(command.encode()) {
                Ok((index, out)) => {
                    // ответим из apply, когда запись закоммитится
                    let term = self.raft.term();
                    self.pending.insert(index, Pending { term, reply });
                    self.handle_output(out)
                }
                Err(not_leader) => {
                    let leader_addr = not_leader
                        .leader_hint
                        .and_then(|id| self.addrs.get(&id).cloned());
                    let _ = reply.send(Reply::NotLeader { leader_addr });
                    Ok(())
                }
            },
            Event::Status { reply } => {
                let _ = reply.send(Reply::Status(self.status()));
                Ok(())
            }
        }
    }

    fn handle_output(&mut self, out: Output) -> io::Result<()> {
        // сначала диск с fsync, потом сеть, отправленное обещание должно пережить падение,
        // а при ошибке диска узел останавливается
        raft::persist(&mut self.storage, &out)?;
        for (to, msg) in out.messages {
            if let Some(peer) = self.peers.get(&to) {
                peer.send(msg);
            }
        }
        for entry in out.committed {
            self.apply(entry);
        }
        self.log_role_change();
        Ok(())
    }

    fn apply(&mut self, entry: LogEntry) {
        let response = match &entry.payload {
            Payload::Noop => None,
            Payload::Data(bytes) => match Command::decode(bytes) {
                Ok(command) => Some(self.kv.apply(command)),
                Err(err) => {
                    // все узлы пропустят такую запись одинаково, состояние не разойдётся
                    eprintln!(
                        "[node {}] entry {} is not a command: {err}",
                        self.raft.id(),
                        entry.index
                    );
                    None
                }
            },
        };
        let Some(pending) = self.pending.remove(&entry.index) else {
            return;
        };
        let reply = match response {
            Some(response) if pending.term == entry.term => Reply::Done(response),
            // на этом индексе закоммичена запись другого лидера, наша перезаписана (§5.3)
            _ => Reply::NotLeader {
                leader_addr: self.leader_addr(),
            },
        };
        let _ = pending.reply.send(reply);
    }

    fn leader_addr(&self) -> Option<String> {
        let leader = self.raft.leader_id()?;
        if leader == self.raft.id() {
            return None;
        }
        self.addrs.get(&leader).cloned()
    }

    fn status(&self) -> NodeStatus {
        NodeStatus {
            id: self.raft.id(),
            role: format!("{:?}", self.raft.role()),
            term: self.raft.term(),
            leader_id: self.raft.leader_id(),
            last_log_index: self.raft.log().last_index(),
            commit_index: self.raft.commit_index(),
            last_applied: self.raft.last_applied(),
        }
    }

    fn log_role_change(&mut self) {
        let now = (self.raft.role(), self.raft.term());
        if now.0 != self.last_seen.0 {
            eprintln!(
                "[node {}] {:?} -> {:?} in term {}",
                self.raft.id(),
                self.last_seen.0,
                now.0,
                now.1
            );
        }
        self.last_seen = now;
    }
}
