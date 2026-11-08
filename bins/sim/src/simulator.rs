use std::collections::BTreeMap;

use kv::{Command, KvStore};
use raft::{persist, Config, LogIndex, MemStorage, NodeId, Output, Payload, RaftNode, Term};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use crate::checker::{check_log_matching, Checker};
use crate::network::Network;

#[derive(Debug, Clone)]
pub struct SimConfig {
    pub seed: u64,
    pub nodes: usize,
    pub ticks: u64,
    pub max_delay: u64,
    pub drop_rate: f64,
    pub duplicate_rate: f64,
    pub partition_rate: f64,
    pub heal_rate: f64,
    pub crash_rate: f64,
    pub restart_rate: f64,
    pub request_rate: f64,
    pub trace: bool,
}

impl SimConfig {
    pub fn new(seed: u64) -> SimConfig {
        SimConfig {
            seed,
            nodes: 3 + (seed % 3) as usize,
            ticks: 2000,
            max_delay: 3,
            drop_rate: 0.1,
            duplicate_rate: 0.05,
            partition_rate: 0.01,
            heal_rate: 0.03,
            crash_rate: 0.01,
            restart_rate: 0.05,
            request_rate: 0.3,
            trace: false,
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
    pub partitions: u64,
    pub crashes: u64,
    pub proposed: usize,
    pub applied: usize,
}

struct SimNode {
    id: NodeId,
    raft: Option<RaftNode>,
    // переживает падение узла
    disk: MemStorage,
    // при падении теряется
    kv: KvStore,
    starts: u64,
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
    partitions: u64,
    crashes: u64,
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
        let nodes = (1..=config.nodes as NodeId)
            .map(|id| SimNode {
                id,
                raft: None,
                disk: MemStorage::new(),
                kv: KvStore::new(),
                starts: 0,
            })
            .collect();
        let mut sim = Simulator {
            rng: StdRng::seed_from_u64(config.seed),
            now: 0,
            nodes,
            network: Network::new(
                config.nodes,
                config.max_delay,
                config.drop_rate,
                config.duplicate_rate,
            ),
            checker: Checker::new(),
            proposed: BTreeMap::new(),
            next_value: 0,
            messages: 0,
            partitions: 0,
            crashes: 0,
            config,
        };
        for index in 0..sim.nodes.len() {
            sim.start(index);
        }
        sim
    }

    fn start(&mut self, index: usize) {
        let node = &mut self.nodes[index];
        let peers = (1..=self.config.nodes as NodeId)
            .filter(|&peer| peer != node.id)
            .collect();
        // seed узла зависит от общего seed, id и номера запуска,
        // так после рестарта таймауты другие
        let seed = self
            .config
            .seed
            .wrapping_mul(1000)
            .wrapping_add(node.id * 100 + node.starts);
        node.starts += 1;
        node.raft = Some(RaftNode::new(
            node.id,
            peers,
            raft_config(),
            seed,
            node.disk.state(),
        ));
    }

    fn crash(&mut self, index: usize) {
        let node = &mut self.nodes[index];
        node.raft = None;
        node.kv = KvStore::new();
        self.crashes += 1;
        self.trace(&format!("node {} crashed", self.nodes[index].id));
    }

    fn restart(&mut self, index: usize) {
        self.start(index);
        let node = &self.nodes[index];
        let state = node.disk.state();
        self.trace(&format!(
            "node {} restarted with term {} and {} log entries",
            node.id,
            state.hard_state.term,
            state.log.len()
        ));
    }

    fn step(&mut self) -> Result<(), String> {
        self.now += 1;
        self.chaos();
        for envelope in self.network.deliver(self.now) {
            let index = envelope.to as usize - 1;
            let Some(raft) = self.nodes[index].raft.as_mut() else {
                continue;
            };
            let out = raft.step(envelope.from, envelope.msg);
            self.handle_output(index, out)?;
        }
        for index in 0..self.nodes.len() {
            let Some(raft) = self.nodes[index].raft.as_mut() else {
                continue;
            };
            let out = raft.tick();
            self.handle_output(index, out)?;
        }
        self.client_request()?;
        self.check_invariants()
    }

    fn chaos(&mut self) {
        if self.rng.gen_bool(self.config.crash_rate) {
            let index = self.rng.gen_range(0..self.nodes.len());
            if self.nodes[index].raft.is_some() {
                self.crash(index);
            }
        }
        for index in 0..self.nodes.len() {
            if self.nodes[index].raft.is_none() && self.rng.gen_bool(self.config.restart_rate) {
                self.restart(index);
            }
        }
        if self.network.is_partitioned() {
            if self.rng.gen_bool(self.config.heal_rate) {
                self.network.heal();
                self.trace("network healed");
            }
        } else if self.rng.gen_bool(self.config.partition_rate) {
            self.network.partition(&mut self.rng);
            self.partitions += 1;
            self.trace(&format!(
                "network partitioned: {}",
                self.network.describe_groups()
            ));
        }
    }

    fn trace(&self, event: &str) {
        if self.config.trace {
            eprintln!("[tick {:>5}] {event}", self.now);
        }
    }

    fn handle_output(&mut self, index: usize, out: Output) -> Result<(), String> {
        let node = &mut self.nodes[index];
        let term = node.raft.as_ref().map_or(0, RaftNode::term);
        persist(&mut node.disk, &out).map_err(|err| err.to_string())?;
        for (to, msg) in out.messages {
            self.messages += 1;
            self.network.send(&mut self.rng, self.now, node.id, to, msg);
        }
        for entry in out.committed {
            self.checker.check_apply(node.id, term, &entry)?;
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
        self.propose(index, command)?;
        Ok(())
    }

    fn propose(&mut self, index: usize, command: Command) -> Result<bool, String> {
        let Some(raft) = self.nodes[index].raft.as_mut() else {
            return Ok(false);
        };
        let Ok((log_index, out)) = raft.propose(command.encode()) else {
            return Ok(false);
        };
        self.proposed.insert((log_index, raft.term()), command);
        self.handle_output(index, out)?;
        Ok(true)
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
        let live: Vec<&RaftNode> = self
            .nodes
            .iter()
            .filter_map(|node| node.raft.as_ref())
            .collect();
        for raft in &live {
            if self.checker.check_election_safety(raft)? && self.config.trace {
                eprintln!(
                    "[tick {:>5}] node {} is the leader of term {}",
                    self.now,
                    raft.id(),
                    raft.term()
                );
            }
            self.checker.check_leader_completeness(raft)?;
            self.checker.check_persistent_state(raft)?;
        }
        for (i, a) in live.iter().enumerate() {
            for b in &live[i + 1..] {
                check_log_matching(a, b)?;
            }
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
            partitions: self.partitions,
            crashes: self.crashes,
            max_term: self
                .nodes
                .iter()
                .map(|node| node.disk.state().hard_state.term)
                .max()
                .unwrap_or(0),
            proposed: self.proposed.len(),
            applied: self.checker.applied().len(),
        }
    }
}
