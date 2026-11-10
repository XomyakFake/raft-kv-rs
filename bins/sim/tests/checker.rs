use raft::{
    Config, HardState, LogEntry, Message, NodeId, Payload, PersistentState, RaftNode, Role, Term,
};
use sim::checker::{check_durability, check_log_matching, Checker};

fn entry(term: Term, index: u64, data: &str) -> LogEntry {
    LogEntry {
        term,
        index,
        payload: Payload::Data(data.as_bytes().to_vec()),
    }
}

fn node(id: NodeId, term: Term, voted_for: Option<NodeId>, log: Vec<LogEntry>) -> RaftNode {
    let peers = (1..=3).filter(|&peer| peer != id).collect();
    let state = PersistentState {
        hard_state: HardState { term, voted_for },
        log,
    };
    RaftNode::new(id, peers, Config::default(), id, state)
}

fn leader(id: NodeId, term: Term, log: Vec<LogEntry>) -> RaftNode {
    let mut node = node(id, term, None, log);
    while node.role() != Role::Candidate {
        node.tick();
    }
    let granted = Message::RequestVoteResponse {
        term: node.term(),
        vote_granted: true,
    };
    let voter = if id == 1 { 2 } else { 1 };
    node.step(voter, granted);
    assert_eq!(node.role(), Role::Leader);
    node
}

#[test]
fn two_leaders_in_one_term_are_detected() {
    let mut checker = Checker::new();
    let first = leader(1, 0, vec![]);
    let second = leader(2, 0, vec![]);
    assert_eq!(first.term(), second.term());

    assert_eq!(checker.check_election_safety(&first), Ok(true));
    assert_eq!(checker.check_election_safety(&first), Ok(false));
    let err = checker.check_election_safety(&second).unwrap_err();
    assert!(err.contains("Election Safety"), "{err}");
}

#[test]
fn leaders_in_different_terms_are_fine() {
    let mut checker = Checker::new();
    assert_eq!(
        checker.check_election_safety(&leader(1, 0, vec![])),
        Ok(true)
    );
    assert_eq!(
        checker.check_election_safety(&leader(2, 1, vec![])),
        Ok(true)
    );
    assert_eq!(checker.leaders_seen(), 2);
}

#[test]
fn different_entries_applied_at_one_index_are_detected() {
    let mut checker = Checker::new();
    checker.check_apply(1, 1, &entry(1, 1, "a")).unwrap();
    checker.check_apply(1, 1, &entry(1, 2, "b")).unwrap();
    checker.check_apply(2, 1, &entry(1, 1, "a")).unwrap();

    let err = checker.check_apply(2, 2, &entry(2, 2, "x")).unwrap_err();
    assert!(err.contains("State Machine Safety"), "{err}");
}

#[test]
fn applying_with_a_gap_is_detected() {
    let mut checker = Checker::new();
    checker.check_apply(1, 1, &entry(1, 1, "a")).unwrap();
    assert!(checker.check_apply(1, 1, &entry(1, 3, "c")).is_err());
}

#[test]
fn logs_with_same_term_but_different_prefix_are_detected() {
    // индекс 2 в обоих логах имеет term 2, но запись 1 разная
    let a = node(1, 2, None, vec![entry(1, 1, "a"), entry(2, 2, "b")]);
    let b = node(2, 2, None, vec![entry(1, 1, "x"), entry(2, 2, "b")]);
    let err = check_log_matching(&a, &b).unwrap_err();
    assert!(err.contains("Log Matching"), "{err}");

    let c = node(3, 2, None, vec![entry(1, 1, "a"), entry(2, 2, "other")]);
    assert!(check_log_matching(&a, &c).is_err());
}

#[test]
fn diverged_tails_with_different_terms_are_allowed() {
    // после смены лидера хвосты из разных term расходятся, это нормально
    let a = node(1, 3, None, vec![entry(1, 1, "a"), entry(2, 2, "b")]);
    let b = node(
        2,
        3,
        None,
        vec![entry(1, 1, "a"), entry(3, 2, "c"), entry(3, 3, "d")],
    );
    assert_eq!(check_log_matching(&a, &b), Ok(()));
}

#[test]
fn leader_without_committed_entry_is_detected() {
    let mut checker = Checker::new();
    checker.check_apply(1, 1, &entry(1, 1, "a")).unwrap();

    let good = leader(2, 1, vec![entry(1, 1, "a")]);
    assert_eq!(checker.check_leader_completeness(&good), Ok(()));

    let bad = leader(3, 1, vec![]);
    let err = checker.check_leader_completeness(&bad).unwrap_err();
    assert!(err.contains("Leader Completeness"), "{err}");
}

#[test]
fn stale_leader_may_miss_entries_committed_after_its_term() {
    let mut checker = Checker::new();
    checker.check_apply(1, 5, &entry(5, 1, "a")).unwrap();
    let stale = leader(2, 0, vec![]);
    assert_eq!(stale.term(), 1);
    assert_eq!(checker.check_leader_completeness(&stale), Ok(()));
}

#[test]
fn term_going_back_and_double_vote_are_detected() {
    let mut checker = Checker::new();
    checker
        .check_persistent_state(&node(1, 5, Some(2), vec![]))
        .unwrap();
    let err = checker
        .check_persistent_state(&node(1, 5, Some(3), vec![]))
        .unwrap_err();
    assert!(err.contains("voted for both"), "{err}");

    let err = checker
        .check_persistent_state(&node(1, 4, None, vec![]))
        .unwrap_err();
    assert!(err.contains("went back"), "{err}");
}

#[test]
fn state_missing_on_disk_is_detected() {
    let node = node(1, 3, Some(2), vec![entry(1, 1, "a")]);
    let mut disk = PersistentState {
        hard_state: HardState {
            term: 3,
            voted_for: Some(2),
        },
        log: vec![entry(1, 1, "a")],
    };
    assert_eq!(check_durability(&node, &disk), Ok(()));

    disk.hard_state.voted_for = None;
    assert!(check_durability(&node, &disk).is_err());

    disk.hard_state.voted_for = Some(2);
    disk.log.clear();
    assert!(check_durability(&node, &disk).is_err());
}
