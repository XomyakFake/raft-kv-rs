use std::collections::BTreeMap;

use kv::{Command, KvStore};
use raft::{
    persist, Config, LogIndex, MemStorage, NodeId, Output, Payload, PersistentState, RaftNode, Term,
};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use crate::checker::Checker;
use crate::network::Network;

#[derive(Debug, Clone)]
pub struct SimConfig {
    pub seed: u64,
    pub nodes: usize,
    pub ticks: u64,
    pub max_delay: u64,
    pub request_rate: f64,
}

impl SimConfig {
    pub fn new(seed: u64) -> SimConfig {
        SimConfig {
            seed,
            nodes: 3 + (seed % 3) as usize,
            ticks: 2000,
            max_delay: 3,
            request_rate: 0.3,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Report {
    pub nodes: usize,
    pub ticks: u64,
    pub messages: u64,
    pub leaders: usize,
    pub max_term: Term,
    pub proposed: usize,
    pub applied: usize,
}

struct SimNode {
    id: NodeId,
    raft: RaftNode,
    disk: MemStorage,
    kv: KvStore,
}

struct Simulator {
    config: SimConfig,
    rng: StdRng,
    now: u64,
    nodes: Vec<SimNode>,
    network: Network,
    checker: Checker,
    proposed: BTreeMap<(LogIndex, Term), Command>,
    next_value: u64,
    messages: u64,
}

fn raft_config() -> Config {
    Config {
        election_timeout_min: 10,
        election_timeout_max: 20,
        heartbeat_interval: 2,
    }
}

pub fn run(config: &SimConfig) -> Result<Report, String> {
    let mut sim = Simulator::new(config.clone());
    for _ in 0..config.ticks {
        sim.step().map_err(|err| sim.describe(err))?;
    }
    Ok(sim.report())
}

impl Simulator {
    fn new(config: SimConfig) -> Simulator {
        let ids: Vec<NodeId> = (1..=config.nodes as NodeId).collect();
        let nodes = ids
            .iter()
            .map(|&id| {
                let peers = ids.iter().copied().filter(|&peer| peer != id).collect();
                // seed узла выводится из общего seed
                let seed = config.seed.wrapping_mul(1000).wrapping_add(id);
                SimNode {
                    id,
                    raft: RaftNode::new(id, peers, raft_config(), seed, PersistentState::default()),
                    disk: MemStorage::new(),
                    kv: KvStore::new(),
                }
            })
            .collect();
        Simulator {
            rng: StdRng::seed_from_u64(config.seed),
            now: 0,
            nodes,
            network: Network::new(config.max_delay),
            checker: Checker::new(),
            proposed: BTreeMap::new(),
            next_value: 0,
            messages: 0,
            config,
        }
    }

    fn step(&mut self) -> Result<(), String> {
        self.now += 1;
        for envelope in self.network.deliver(self.now) {
            let index = envelope.to as usize - 1;
            let out = self.nodes[index].raft.step(envelope.from, envelope.msg);
            self.handle_output(index, out)?;
        }
        for index in 0..self.nodes.len() {
            let out = self.nodes[index].raft.tick();
            self.handle_output(index, out)?;
        }
        self.client_request()?;
        self.check_invariants()
    }

    fn handle_output(&mut self, index: usize, out: Output) -> Result<(), String> {
        let node = &mut self.nodes[index];
        persist(&mut node.disk, &out).map_err(|err| err.to_string())?;
        for (to, msg) in out.messages {
            self.messages += 1;
            self.network.send(&mut self.rng, self.now, node.id, to, msg);
        }
        for entry in out.committed {
            self.checker.check_apply(node.id, &entry)?;
            if let Payload::Data(bytes) = &entry.payload {
                let command = Command::decode(bytes).map_err(|err| err.to_string())?;
                node.kv.apply(command);
            }
        }
        Ok(())
    }

    fn client_request(&mut self) -> Result<(), String> {
        if !self.rng.gen_bool(self.config.request_rate) {
            return Ok(());
        }
        let index = self.rng.gen_range(0..self.nodes.len());
        let command = self.random_command();
        let node = &mut self.nodes[index];
        if let Ok((log_index, out)) = node.raft.propose(command.encode()) {
            self.proposed.insert((log_index, node.raft.term()), command);
            self.handle_output(index, out)?;
        }
        Ok(())
    }

    fn random_command(&mut self) -> Command {
        // ключей мало, чтобы команды часто попадали в один и тот же ключ
        let key = format!("key{}", self.rng.gen_range(0..8));
        match self.rng.gen_range(0..10) {
            0..=5 => {
                self.next_value += 1;
                Command::Put {
                    key,
                    value: format!("value{}", self.next_value),
                }
            }
            6..=7 => Command::Delete { key },
            _ => Command::Get { key },
        }
    }

    fn check_invariants(&mut self) -> Result<(), String> {
        for node in &self.nodes {
            self.checker.check_election_safety(&node.raft)?;
        }
        Ok(())
    }

    fn describe(&self, violation: String) -> String {
        format!(
            "seed {}, {} nodes, tick {}: {violation}",
            self.config.seed, self.config.nodes, self.now
        )
    }

    fn report(&self) -> Report {
        Report {
            nodes: self.nodes.len(),
            ticks: self.now,
            messages: self.messages,
            leaders: self.checker.leaders_seen(),
            max_term: self
                .nodes
                .iter()
                .map(|node| node.raft.term())
                .max()
                .unwrap_or(0),
            proposed: self.proposed.len(),
            applied: self.checker.applied().len(),
        }
    }
}
