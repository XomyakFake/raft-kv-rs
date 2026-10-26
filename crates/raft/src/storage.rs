use std::io;

use crate::node::Output;
use crate::types::{HardState, LogEntry, LogIndex};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PersistentState {
    pub hard_state: HardState,
    pub log: Vec<LogEntry>,
}

pub trait Storage {
    fn save_hard_state(&mut self, hard_state: HardState) -> io::Result<()>;
    fn truncate_log(&mut self, from: LogIndex) -> io::Result<()>;
    fn append_log(&mut self, entries: &[LogEntry]) -> io::Result<()>;
}

pub fn persist(storage: &mut impl Storage, out: &Output) -> io::Result<()> {
    if let Some(hard_state) = out.hard_state {
        storage.save_hard_state(hard_state)?;
    }
    // сначала удаляем конфликтующие записи, потом дописываем новые
    if let Some(from) = out.truncate_from {
        storage.truncate_log(from)?;
    }
    if !out.append.is_empty() {
        storage.append_log(&out.append)?;
    }
    Ok(())
}

#[derive(Debug, Clone, Default)]
pub struct MemStorage {
    state: PersistentState,
}

impl MemStorage {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn state(&self) -> PersistentState {
        self.state.clone()
    }
}

impl Storage for MemStorage {
    fn save_hard_state(&mut self, hard_state: HardState) -> io::Result<()> {
        self.state.hard_state = hard_state;
        Ok(())
    }

    fn truncate_log(&mut self, from: LogIndex) -> io::Result<()> {
        self.state.log.truncate(from as usize - 1);
        Ok(())
    }

    fn append_log(&mut self, entries: &[LogEntry]) -> io::Result<()> {
        self.state.log.extend_from_slice(entries);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::Payload;

    fn entry(term: u64, index: LogIndex) -> LogEntry {
        LogEntry {
            term,
            index,
            payload: Payload::Noop,
        }
    }

    #[test]
    fn mem_storage_keeps_what_was_saved() {
        let mut storage = MemStorage::new();
        let hard_state = HardState {
            term: 3,
            voted_for: Some(2),
        };
        storage.save_hard_state(hard_state).unwrap();
        storage
            .append_log(&[entry(1, 1), entry(1, 2), entry(2, 3)])
            .unwrap();
        storage.truncate_log(2).unwrap();
        storage.append_log(&[entry(3, 2)]).unwrap();

        let state = storage.state();
        assert_eq!(state.hard_state, hard_state);
        assert_eq!(state.log, vec![entry(1, 1), entry(3, 2)]);
    }
}
