use std::collections::BTreeMap;

use raft::{Message, NodeId};
use rand::rngs::StdRng;
use rand::Rng;

pub struct Envelope {
    pub from: NodeId,
    pub to: NodeId,
    pub msg: Message,
}

pub struct Network {
    // ключ (время доставки, номер отправки), номер делает порядок доставки однозначным
    in_flight: BTreeMap<(u64, u64), Envelope>,
    next_seq: u64,
    // сообщения ходят только внутри группы, пока сеть цела, все в группе 0
    groups: Vec<u8>,
    pub max_delay: u64,
    pub drop_rate: f64,
    pub duplicate_rate: f64,
}

impl Network {
    pub fn new(nodes: usize, max_delay: u64, drop_rate: f64, duplicate_rate: f64) -> Network {
        Network {
            in_flight: BTreeMap::new(),
            next_seq: 0,
            groups: vec![0; nodes],
            max_delay,
            drop_rate,
            duplicate_rate,
        }
    }

    pub fn send(&mut self, rng: &mut StdRng, now: u64, from: NodeId, to: NodeId, msg: Message) {
        if rng.gen_bool(self.drop_rate) {
            return;
        }
        let copies = if rng.gen_bool(self.duplicate_rate) {
            2
        } else {
            1
        };
        for _ in 0..copies {
            // у каждого сообщения своя задержка, поэтому отправленное позже может прийти раньше
            let delay = rng.gen_range(1..=self.max_delay);
            let envelope = Envelope {
                from,
                to,
                msg: msg.clone(),
            };
            self.in_flight
                .insert((now + delay, self.next_seq), envelope);
            self.next_seq += 1;
        }
    }

    pub fn deliver(&mut self, now: u64) -> Vec<Envelope> {
        let later = self.in_flight.split_off(&(now + 1, 0));
        let due = std::mem::replace(&mut self.in_flight, later);
        due.into_values()
            .filter(|envelope| self.connected(envelope.from, envelope.to))
            .collect()
    }

    fn connected(&self, a: NodeId, b: NodeId) -> bool {
        self.groups[a as usize - 1] == self.groups[b as usize - 1]
    }

    pub fn is_partitioned(&self) -> bool {
        self.groups.iter().any(|&group| group != 0)
    }

    pub fn partition(&mut self, rng: &mut StdRng) {
        loop {
            for group in self.groups.iter_mut() {
                *group = rng.gen_range(0..2);
            }
            if self.is_partitioned() && self.groups.contains(&0) {
                return;
            }
        }
    }

    pub fn heal(&mut self) {
        self.groups.fill(0);
    }

    pub fn describe_groups(&self) -> String {
        let side = |wanted: u8| -> Vec<usize> {
            (1..=self.groups.len())
                .filter(|&id| self.groups[id - 1] == wanted)
                .collect()
        };
        format!("{:?} | {:?}", side(0), side(1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::SeedableRng;

    fn msg(term: u64) -> Message {
        Message::RequestVoteResponse {
            term,
            vote_granted: true,
        }
    }

    #[test]
    fn message_arrives_within_max_delay() {
        let mut rng = StdRng::seed_from_u64(1);
        let mut network = Network::new(3, 5, 0.0, 0.0);
        for term in 0..50 {
            network.send(&mut rng, 10, 1, 2, msg(term));
        }
        assert!(network.deliver(10).is_empty(), "nothing arrives instantly");
        let mut delivered = 0;
        for now in 11..=15 {
            delivered += network.deliver(now).len();
        }
        assert_eq!(delivered, 50);
    }

    #[test]
    fn random_delays_reorder_messages() {
        let mut rng = StdRng::seed_from_u64(1);
        let mut network = Network::new(3, 5, 0.0, 0.0);
        for term in 0..50 {
            network.send(&mut rng, 0, 1, 2, msg(term));
        }
        let mut order = Vec::new();
        for now in 1..=5 {
            order.extend(network.deliver(now).iter().map(|e| e.msg.term()));
        }
        let mut sorted = order.clone();
        sorted.sort();
        assert_ne!(order, sorted);
    }

    #[test]
    fn drop_and_duplicate_rates() {
        let mut rng = StdRng::seed_from_u64(1);
        let mut lossy = Network::new(3, 1, 1.0, 0.0);
        lossy.send(&mut rng, 0, 1, 2, msg(1));
        assert!(lossy.deliver(1).is_empty());

        let mut doubling = Network::new(3, 1, 0.0, 1.0);
        doubling.send(&mut rng, 0, 1, 2, msg(1));
        assert_eq!(doubling.deliver(1).len(), 2);
    }

    #[test]
    fn partition_blocks_messages_between_groups_until_heal() {
        let mut rng = StdRng::seed_from_u64(1);
        let mut network = Network::new(5, 1, 0.0, 0.0);
        network.partition(&mut rng);
        assert!(network.is_partitioned());

        let ids: Vec<NodeId> = (1..=5).collect();
        let send_all = |network: &mut Network, rng: &mut StdRng, now: u64| {
            for &from in &ids {
                for &to in &ids {
                    if from != to {
                        network.send(rng, now, from, to, msg(1));
                    }
                }
            }
        };
        send_all(&mut network, &mut rng, 0);
        let delivered = network.deliver(1);
        assert!(!delivered.is_empty() && delivered.len() < 20);
        for envelope in &delivered {
            assert!(network.connected(envelope.from, envelope.to));
        }

        network.heal();
        send_all(&mut network, &mut rng, 1);
        assert_eq!(network.deliver(2).len(), 20);
    }
}
