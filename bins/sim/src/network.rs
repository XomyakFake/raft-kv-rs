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
    pub max_delay: u64,
}

impl Network {
    pub fn new(max_delay: u64) -> Network {
        Network {
            in_flight: BTreeMap::new(),
            next_seq: 0,
            max_delay,
        }
    }

    pub fn send(&mut self, rng: &mut StdRng, now: u64, from: NodeId, to: NodeId, msg: Message) {
        // у каждого сообщения своя задержка, поэтому отправленное позже может прийти раньше
        let delay = rng.gen_range(1..=self.max_delay);
        self.in_flight
            .insert((now + delay, self.next_seq), Envelope { from, to, msg });
        self.next_seq += 1;
    }

    pub fn deliver(&mut self, now: u64) -> Vec<Envelope> {
        let later = self.in_flight.split_off(&(now + 1, 0));
        let due = std::mem::replace(&mut self.in_flight, later);
        due.into_values().collect()
    }
}
