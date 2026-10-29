use std::io;
use std::path::Path;

use raft::{HardState, LogEntry, LogIndex, PersistentState, Storage};
use serde::{Deserialize, Serialize};

use crate::Wal;

#[derive(Debug, Serialize, Deserialize)]
enum Record {
    // при чтении действует последняя такая запись
    HardState(HardState),
    Entry(LogEntry),
    Truncate { from: LogIndex },
}

pub struct WalStorage {
    wal: Wal,
}

impl WalStorage {
    pub fn open(path: &Path) -> io::Result<(WalStorage, PersistentState)> {
        let (wal, records) = Wal::open(path)?;
        let mut state = PersistentState::default();
        for bytes in records {
            // crc сошёлся, значит это ровно те байты, что мы писали
            match bincode::deserialize(&bytes).map_err(invalid_data)? {
                Record::HardState(hard_state) => state.hard_state = hard_state,
                Record::Entry(entry) => {
                    if entry.index != state.log.len() as LogIndex + 1 {
                        return Err(invalid_data("wal: gap in raft log"));
                    }
                    state.log.push(entry);
                }
                Record::Truncate { from } => {
                    if from == 0 {
                        return Err(invalid_data("wal: truncate from index 0"));
                    }
                    state.log.truncate(from as usize - 1);
                }
            }
        }
        Ok((WalStorage { wal }, state))
    }

    pub fn dropped_tail(&self) -> u64 {
        self.wal.dropped_tail()
    }

    fn write(&mut self, record: &Record) -> io::Result<()> {
        let bytes = bincode::serialize(record).map_err(invalid_data)?;
        self.wal.append(&bytes)
    }
}

// каждый метод заканчивается fsync, после Ok узел может отвечать на RPC
impl Storage for WalStorage {
    fn save_hard_state(&mut self, hard_state: HardState) -> io::Result<()> {
        self.write(&Record::HardState(hard_state))?;
        self.wal.sync()
    }

    fn truncate_log(&mut self, from: LogIndex) -> io::Result<()> {
        self.write(&Record::Truncate { from })?;
        self.wal.sync()
    }

    fn append_log(&mut self, entries: &[LogEntry]) -> io::Result<()> {
        for entry in entries {
            self.write(&Record::Entry(entry.clone()))?;
        }
        // один fsync на всю пачку
        self.wal.sync()
    }
}

fn invalid_data<E: Into<Box<dyn std::error::Error + Send + Sync>>>(err: E) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, err)
}
