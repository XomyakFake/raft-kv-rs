use std::fs::{self, OpenOptions};
use std::path::Path;

use raft::{
    persist, Config, HardState, LogEntry, Payload, PersistentState, RaftNode, Role, Storage,
};
use wal::WalStorage;

fn entry(term: u64, index: u64) -> LogEntry {
    LogEntry {
        term,
        index,
        payload: Payload::Data(format!("cmd-{index}").into_bytes()),
    }
}

fn reopen(path: &Path) -> PersistentState {
    WalStorage::open(path).unwrap().1
}

#[test]
fn new_wal_gives_default_state() {
    let dir = tempfile::tempdir().unwrap();
    let (_, state) = WalStorage::open(&dir.path().join("wal")).unwrap();
    assert_eq!(state, PersistentState::default());
}

#[test]
fn hard_state_and_log_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal");
    let hard_state = HardState {
        term: 2,
        voted_for: Some(3),
    };
    {
        let (mut storage, _) = WalStorage::open(&path).unwrap();
        storage
            .save_hard_state(HardState {
                term: 1,
                voted_for: None,
            })
            .unwrap();
        storage.append_log(&[entry(1, 1), entry(1, 2)]).unwrap();
        storage.save_hard_state(hard_state).unwrap();
        storage.append_log(&[entry(2, 3)]).unwrap();
    }
    let state = reopen(&path);
    assert_eq!(state.hard_state, hard_state);
    assert_eq!(state.log, vec![entry(1, 1), entry(1, 2), entry(2, 3)]);
}

#[test]
fn truncate_is_replayed_on_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal");
    {
        let (mut storage, _) = WalStorage::open(&path).unwrap();
        storage
            .append_log(&[entry(1, 1), entry(1, 2), entry(1, 3)])
            .unwrap();
        storage.truncate_log(2).unwrap();
        storage.append_log(&[entry(2, 2)]).unwrap();
    }
    assert_eq!(reopen(&path).log, vec![entry(1, 1), entry(2, 2)]);
    assert_eq!(reopen(&path).log, vec![entry(1, 1), entry(2, 2)]);
}

#[test]
fn torn_last_entry_is_lost_but_the_rest_is_intact() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal");
    let hard_state = HardState {
        term: 1,
        voted_for: Some(1),
    };
    {
        let (mut storage, _) = WalStorage::open(&path).unwrap();
        storage.save_hard_state(hard_state).unwrap();
        storage.append_log(&[entry(1, 1), entry(1, 2)]).unwrap();
    }
    let len = fs::metadata(&path).unwrap().len();
    let file = OpenOptions::new().write(true).open(&path).unwrap();
    file.set_len(len - 3).unwrap();
    drop(file);

    let (mut storage, state) = WalStorage::open(&path).unwrap();
    assert!(storage.dropped_tail() > 0);
    assert_eq!(state.hard_state, hard_state);
    assert_eq!(state.log, vec![entry(1, 1)]);

    storage.append_log(&[entry(1, 2)]).unwrap();
    drop(storage);
    assert_eq!(reopen(&path).log, vec![entry(1, 1), entry(1, 2)]);
}

#[test]
fn raft_node_restarts_from_wal() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("wal");
    let config = Config::default();
    let (term, log) = {
        let (mut storage, state) = WalStorage::open(&path).unwrap();
        let mut node = RaftNode::new(1, vec![], config.clone(), 7, state);
        while node.role() != Role::Leader {
            let out = node.tick();
            persist(&mut storage, &out).unwrap();
        }
        for i in 0..5u8 {
            let (_, out) = node.propose(vec![i]).unwrap();
            persist(&mut storage, &out).unwrap();
        }
        (node.term(), node.log().entries().to_vec())
    };
    assert_eq!(log.len(), 6, "no-op and five commands");

    let (_, state) = WalStorage::open(&path).unwrap();
    assert_eq!(
        state.hard_state,
        HardState {
            term,
            voted_for: Some(1)
        }
    );
    assert_eq!(state.log, log);

    let node = RaftNode::new(1, vec![], config, 7, state);
    assert_eq!(node.term(), term);
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.log().last_index(), 6);
    assert_eq!(node.commit_index(), 0);
}
