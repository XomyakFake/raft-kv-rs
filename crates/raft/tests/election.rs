mod common;

use common::*;
use raft::{HardState, Message, Role};

fn vote_granted(out: &raft::Output, to: u64) -> bool {
    match message_to(out, to) {
        Message::RequestVoteResponse { vote_granted, .. } => *vote_granted,
        other => panic!("unexpected message {other:?}"),
    }
}

#[test]
fn new_node_is_follower() {
    let node = new_node(1, 3);
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.term(), 0);
    assert_eq!(node.leader_id(), None);
}

#[test]
fn follower_starts_election_after_timeout() {
    let mut node = new_node(1, 3);
    let timeout = node.election_timeout();
    for _ in 0..timeout - 1 {
        let out = node.tick();
        assert!(out.messages.is_empty());
        assert_eq!(node.role(), Role::Follower);
    }
    let out = node.tick();
    assert_eq!(node.role(), Role::Candidate);
    assert_eq!(node.term(), 1);
    assert_eq!(node.voted_for(), Some(1));
    // голос за себя должен попасть на диск до отправки RequestVote
    assert_eq!(
        out.hard_state,
        Some(HardState {
            term: 1,
            voted_for: Some(1)
        })
    );
    assert_eq!(out.messages.len(), 2);
    for peer in [2, 3] {
        assert_eq!(message_to(&out, peer), &request_vote(1, 1, 0, 0));
    }
}

#[test]
fn election_timeout_is_randomized_within_range() {
    let mut node = new_node(1, 3);
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..50 {
        start_election(&mut node);
        let timeout = node.election_timeout();
        assert!((10..=20).contains(&timeout));
        seen.insert(timeout);
    }
    assert!(seen.len() > 3, "timeouts are not random: {seen:?}");
}

#[test]
fn same_seed_gives_same_timeouts() {
    let mut a = new_node(1, 3);
    let mut b = new_node(1, 3);
    for _ in 0..10 {
        assert_eq!(a.election_timeout(), b.election_timeout());
        start_election(&mut a);
        start_election(&mut b);
    }
}

#[test]
fn candidate_becomes_leader_with_majority() {
    let mut node = new_node(1, 5);
    start_election(&mut node);

    node.step(2, vote(1, true));
    assert_eq!(node.role(), Role::Candidate, "2 of 5 is not a majority");

    let out = node.step(3, vote(1, true));
    assert_eq!(node.role(), Role::Leader);
    assert_eq!(node.leader_id(), Some(1));
    assert_eq!(out.messages.len(), 4);
    for (_, msg) in &out.messages {
        assert!(matches!(msg, Message::AppendEntries { term: 1, .. }));
    }
}

#[test]
fn duplicate_votes_are_counted_once() {
    let mut node = new_node(1, 5);
    start_election(&mut node);
    node.step(2, vote(1, true));
    node.step(2, vote(1, true));
    assert_eq!(node.role(), Role::Candidate);
}

#[test]
fn rejected_votes_do_not_count() {
    let mut node = new_node(1, 3);
    start_election(&mut node);
    node.step(2, vote(1, false));
    node.step(3, vote(1, false));
    assert_eq!(node.role(), Role::Candidate);
}

#[test]
fn votes_from_old_term_are_ignored() {
    let mut node = new_node(1, 3);
    start_election(&mut node);
    start_election(&mut node);
    assert_eq!(node.term(), 2);
    node.step(2, vote(1, true));
    assert_eq!(node.role(), Role::Candidate);
}

#[test]
fn candidate_restarts_election_on_timeout() {
    let mut node = new_node(1, 3);
    start_election(&mut node);
    let out = start_election(&mut node);
    assert_eq!(node.role(), Role::Candidate);
    assert_eq!(node.term(), 2);
    assert_eq!(message_to(&out, 2), &request_vote(2, 1, 0, 0));
}

#[test]
fn single_node_cluster_elects_itself() {
    let mut node = new_node(1, 1);
    start_election(&mut node);
    assert_eq!(node.role(), Role::Leader);
}

#[test]
fn follower_grants_vote_and_persists_it() {
    let mut node = new_node(2, 3);
    let out = node.step(1, request_vote(1, 1, 0, 0));
    assert!(vote_granted(&out, 1));
    assert_eq!(node.voted_for(), Some(1));
    assert_eq!(
        out.hard_state,
        Some(HardState {
            term: 1,
            voted_for: Some(1)
        })
    );
}

#[test]
fn only_one_vote_per_term() {
    let mut node = new_node(2, 3);
    let out = node.step(1, request_vote(1, 1, 0, 0));
    assert!(vote_granted(&out, 1));

    let out = node.step(3, request_vote(1, 3, 0, 0));
    assert!(!vote_granted(&out, 3));
    assert_eq!(node.voted_for(), Some(1));
    assert!(out.hard_state.is_none(), "nothing changed, nothing to save");

    let out = node.step(1, request_vote(1, 1, 0, 0));
    assert!(vote_granted(&out, 1));
}

#[test]
fn vote_is_remembered_after_restart() {
    let mut node = node_with_state(2, 3, 1, Some(1), &[]);
    let out = node.step(3, request_vote(1, 3, 0, 0));
    assert!(!vote_granted(&out, 3));
}

#[test]
fn stale_term_vote_request_is_rejected() {
    let mut node = node_with_state(2, 3, 5, None, &[]);
    let out = node.step(1, request_vote(3, 1, 0, 0));
    assert!(!vote_granted(&out, 1));
    assert_eq!(node.term(), 5);
    assert_eq!(node.voted_for(), None);
    assert_eq!(message_to(&out, 1), &vote(5, false));
}

#[test]
fn higher_term_makes_candidate_step_down() {
    let mut node = new_node(1, 3);
    start_election(&mut node);
    assert_eq!(node.role(), Role::Candidate);

    let out = node.step(2, request_vote(7, 2, 0, 0));
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.term(), 7);
    assert!(vote_granted(&out, 2));
}

#[test]
fn higher_term_in_response_makes_candidate_step_down() {
    let mut node = new_node(1, 3);
    start_election(&mut node);
    node.step(2, vote(4, false));
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.term(), 4);
    assert_eq!(node.voted_for(), None);
}

#[test]
fn vote_rejected_if_candidate_log_has_older_last_term() {
    // §5.4.1 у нас последняя запись из term 3, у кандидата из term 2
    let mut node = node_with_state(2, 3, 3, None, &[1, 3]);
    let out = node.step(1, request_vote(4, 1, 5, 2));
    assert!(
        !vote_granted(&out, 1),
        "longer log with older term must lose"
    );
    assert_eq!(node.term(), 4);
    assert_eq!(node.voted_for(), None);
}

#[test]
fn vote_rejected_if_candidate_log_is_shorter() {
    let mut node = node_with_state(2, 3, 3, None, &[1, 3, 3]);
    let out = node.step(1, request_vote(4, 1, 2, 3));
    assert!(!vote_granted(&out, 1));
}

#[test]
fn vote_granted_if_candidate_log_is_up_to_date() {
    let mut node = node_with_state(2, 3, 3, None, &[1, 3, 3]);
    let out = node.step(1, request_vote(4, 1, 3, 3));
    assert!(vote_granted(&out, 1));

    let mut node = node_with_state(2, 3, 3, None, &[1, 3, 3]);
    let out = node.step(1, request_vote(5, 1, 1, 4));
    assert!(vote_granted(&out, 1));
}

#[test]
fn granting_vote_resets_election_timer() {
    let mut node = new_node(2, 3);
    let timeout = node.election_timeout();
    for _ in 0..timeout - 1 {
        node.tick();
    }
    node.step(1, request_vote(1, 1, 0, 0));
    // без сброса таймера следующий тик начал бы выборы
    node.tick();
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.term(), 1);
}

#[test]
fn leader_sends_heartbeats() {
    let mut node = new_node(1, 3);
    start_election(&mut node);
    node.step(2, vote(1, true));
    assert_eq!(node.role(), Role::Leader);

    let interval = config().heartbeat_interval;
    for _ in 0..interval - 1 {
        assert!(node.tick().messages.is_empty());
    }
    let out = node.tick();
    assert_eq!(out.messages.len(), 2);
    for _ in 0..100 {
        node.tick();
    }
    assert_eq!(node.role(), Role::Leader);
    assert_eq!(node.term(), 1);
}

fn heartbeat(term: u64, leader_id: u64) -> Message {
    Message::AppendEntries {
        term,
        leader_id,
        prev_log_index: 0,
        prev_log_term: 0,
        entries: vec![],
        leader_commit: 0,
    }
}

#[test]
fn heartbeat_prevents_election() {
    let mut node = new_node(2, 3);
    for _ in 0..100 {
        for _ in 0..config().heartbeat_interval {
            node.tick();
        }
        node.step(1, heartbeat(1, 1));
    }
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.term(), 1);
    assert_eq!(node.leader_id(), Some(1));
}

#[test]
fn candidate_steps_down_on_heartbeat_from_leader_of_same_term() {
    let mut node = new_node(1, 3);
    start_election(&mut node);
    assert_eq!(node.role(), Role::Candidate);
    node.step(2, heartbeat(1, 2));
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.leader_id(), Some(2));
    assert_eq!(node.term(), 1);
}

#[test]
fn leader_steps_down_on_higher_term() {
    let mut node = new_node(1, 3);
    start_election(&mut node);
    node.step(2, vote(1, true));
    assert_eq!(node.role(), Role::Leader);

    node.step(3, heartbeat(2, 3));
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.term(), 2);
    assert_eq!(node.leader_id(), Some(3));
}

#[test]
fn stale_leader_is_told_the_current_term() {
    let mut node = node_with_state(2, 3, 5, None, &[]);
    let out = node.step(1, heartbeat(3, 1));
    assert_eq!(node.leader_id(), None);
    match message_to(&out, 1) {
        Message::AppendEntriesResponse { term, success, .. } => {
            assert_eq!(*term, 5);
            assert!(!success);
        }
        other => panic!("unexpected message {other:?}"),
    }
}

#[test]
fn messages_from_unknown_nodes_are_ignored() {
    let mut node = new_node(1, 3);
    let out = node.step(9, request_vote(5, 9, 0, 0));
    assert!(out.messages.is_empty());
    assert!(out.hard_state.is_none());
    assert_eq!(node.term(), 0);

    make_leader(&mut node, 3);
    let out = node.step(9, append_ok(1, 1));
    assert!(out.messages.is_empty());
    assert_eq!(node.role(), Role::Leader);
}
