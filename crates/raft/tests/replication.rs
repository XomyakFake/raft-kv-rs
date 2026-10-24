mod common;

use common::*;
use raft::{LogEntry, Message, NotLeader, Payload, Role};

fn entry(term: u64, index: u64) -> LogEntry {
    log_with_terms(&vec![term; index as usize]).pop().unwrap()
}

#[test]
fn follower_appends_entries_and_acks() {
    let mut node = new_node(2, 3);
    let entries = log_with_terms(&[1, 1]);
    let out = node.step(1, append_entries(1, 1, 0, 0, entries.clone(), 0));

    assert_eq!(node.log().entries(), &entries[..]);
    assert_eq!(out.append, entries);
    assert_eq!(out.truncate_from, None);
    assert_eq!(message_to(&out, 1), &append_ok(1, 2));
}

#[test]
fn follower_rejects_if_prev_entry_is_missing() {
    let mut node = node_with_state(2, 3, 1, None, &[1]);
    let out = node.step(1, append_entries(1, 1, 5, 1, vec![entry(1, 6)], 0));
    assert_eq!(log_terms(&node), vec![1]);
    assert!(out.append.is_empty());
    assert_eq!(message_to(&out, 1), &append_rejected(1, 2));
}

#[test]
fn follower_rejects_if_prev_term_differs() {
    let mut node = node_with_state(2, 3, 2, None, &[1, 1, 2]);
    let out = node.step(1, append_entries(3, 1, 3, 3, vec![entry(3, 4)], 0));
    assert_eq!(log_terms(&node), vec![1, 1, 2], "log must not change");
    assert_eq!(message_to(&out, 1), &append_rejected(3, 3));
}

#[test]
fn follower_removes_conflicting_entries() {
    let mut node = node_with_state(2, 3, 2, None, &[1, 2, 2]);
    let new_entries = vec![entry(3, 2), entry(3, 3), entry(3, 4)];
    let out = node.step(1, append_entries(3, 1, 1, 1, new_entries.clone(), 0));

    assert_eq!(log_terms(&node), vec![1, 3, 3, 3]);
    assert_eq!(out.truncate_from, Some(2));
    assert_eq!(out.append, new_entries);
    assert_eq!(message_to(&out, 1), &append_ok(3, 4));
}

#[test]
fn duplicate_append_changes_nothing() {
    let mut node = new_node(2, 3);
    let msg = append_entries(1, 1, 0, 0, log_with_terms(&[1, 1]), 0);
    node.step(1, msg.clone());
    let out = node.step(1, msg);

    assert_eq!(log_terms(&node), vec![1, 1]);
    assert!(out.append.is_empty());
    assert_eq!(out.truncate_from, None);
    assert_eq!(message_to(&out, 1), &append_ok(1, 2));
}

#[test]
fn delayed_append_does_not_truncate_newer_entries() {
    // опоздавшее сообщение не должно стирать то, что пришло позже,
    // удаляем только при настоящем конфликте term
    let mut node = node_with_state(2, 3, 1, None, &[1, 1, 1]);
    let out = node.step(1, append_entries(1, 1, 0, 0, log_with_terms(&[1]), 0));
    assert_eq!(log_terms(&node), vec![1, 1, 1]);
    assert_eq!(out.truncate_from, None);
    assert_eq!(message_to(&out, 1), &append_ok(1, 1));
}

#[test]
fn append_from_stale_leader_is_rejected() {
    let mut node = node_with_state(2, 3, 5, None, &[]);
    let out = node.step(1, append_entries(4, 1, 0, 0, log_with_terms(&[4]), 0));
    assert_eq!(node.log().last_index(), 0);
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
fn follower_refuses_propose_and_hints_leader() {
    let mut node = new_node(2, 3);
    assert_eq!(
        node.propose(b"x".to_vec()).unwrap_err(),
        NotLeader { leader_hint: None }
    );
    node.step(1, append_entries(1, 1, 0, 0, vec![], 0));
    assert_eq!(
        node.propose(b"x".to_vec()).unwrap_err(),
        NotLeader {
            leader_hint: Some(1)
        }
    );
}

#[test]
fn leader_appends_proposed_command_and_replicates_it() {
    let mut node = new_node(1, 3);
    make_leader(&mut node, 3);
    let last = node.log().last_index();

    let (index, out) = node.propose(b"cmd".to_vec()).unwrap();
    assert_eq!(index, last + 1);
    let expected = LogEntry {
        term: 1,
        index,
        payload: Payload::Data(b"cmd".to_vec()),
    };
    assert_eq!(node.log().get(index), Some(&expected));
    assert_eq!(out.append, vec![expected.clone()]);
    for peer in [2, 3] {
        let sent = sent_append(&out, peer);
        assert_eq!(sent.term, 1);
        assert_eq!(sent.entries.last(), Some(&expected));
    }
}

#[test]
fn leader_stops_resending_acked_entries() {
    let mut node = new_node(1, 3);
    make_leader(&mut node, 3);
    let (index, _) = node.propose(b"cmd".to_vec()).unwrap();

    node.step(2, append_ok(1, index));
    let (_, out) = node.propose(b"cmd2".to_vec()).unwrap();
    let to_acked = sent_append(&out, 2);
    assert_eq!(to_acked.prev_log_index, index);
    assert_eq!(indexes(&to_acked.entries), vec![index + 1]);
    let to_silent = sent_append(&out, 3);
    assert!(to_silent.prev_log_index < index);
    assert!(indexes(&to_silent.entries).contains(&index));
}

#[test]
fn new_leader_probes_from_the_end_of_its_log() {
    let mut node = node_with_state(1, 3, 2, None, &[1, 1, 2, 2]);
    let out = make_leader(&mut node, 3);
    let sent = sent_append(&out, 2);
    // рис. 2, nextIndex = last log index + 1, поэтому prev это последняя старая запись
    assert_eq!(sent.prev_log_index, 4);
    assert_eq!(sent.prev_log_term, 2);
}

#[test]
fn leader_backs_off_next_index_on_reject() {
    let mut node = node_with_state(1, 3, 2, None, &[1, 1, 2, 2]);
    make_leader(&mut node, 3);
    let term = node.term();

    let out = node.step(2, append_rejected(term, 4));
    let sent = sent_append(&out, 2);
    assert_eq!((sent.prev_log_index, sent.prev_log_term), (3, 2));
    assert_eq!(sent.entries.first().map(|e| e.index), Some(4));

    let out = node.step(2, append_rejected(term, 3));
    let sent = sent_append(&out, 2);
    assert_eq!((sent.prev_log_index, sent.prev_log_term), (2, 1));
    assert_eq!(sent.entries.first().map(|e| e.index), Some(3));

    let last = node.log().last_index();
    let out = node.step(2, append_ok(term, last));
    assert!(out.messages.is_empty());
}

#[test]
fn leader_jumps_back_to_the_end_of_short_follower_log() {
    let mut node = node_with_state(1, 3, 2, None, &[1, 1, 2, 2]);
    make_leader(&mut node, 3);
    let term = node.term();
    let out = node.step(2, append_rejected(term, 1));
    let sent = sent_append(&out, 2);
    assert_eq!((sent.prev_log_index, sent.prev_log_term), (0, 0));
    assert_eq!(sent.entries.first().map(|e| e.index), Some(1));
}

#[test]
fn stale_reject_does_not_move_next_index_below_match_index() {
    let mut node = node_with_state(1, 3, 2, None, &[1, 1, 2, 2]);
    make_leader(&mut node, 3);
    let term = node.term();
    let last = node.log().last_index();
    node.step(2, append_ok(term, last));

    // опоздавший отказ на давний запрос, follower уже подтвердил весь лог
    let out = node.step(2, append_rejected(term, 2));
    assert!(out.messages.is_empty());
    let (index, out) = node.propose(b"x".to_vec()).unwrap();
    assert_eq!(sent_append(&out, 2).prev_log_index, index - 1);
}

#[test]
fn reordered_acks_do_not_decrease_match_index() {
    let mut node = new_node(1, 3);
    make_leader(&mut node, 3);
    let (first, _) = node.propose(b"a".to_vec()).unwrap();
    let (second, _) = node.propose(b"b".to_vec()).unwrap();

    node.step(2, append_ok(1, second));
    node.step(2, append_ok(1, first));
    let (third, out) = node.propose(b"c".to_vec()).unwrap();
    let sent = sent_append(&out, 2);
    assert_eq!(sent.prev_log_index, second);
    assert_eq!(indexes(&sent.entries), vec![third]);
}

#[test]
fn leader_sends_long_log_in_batches() {
    let mut node = node_with_state(1, 3, 1, None, &[1; 100]);
    make_leader(&mut node, 3);
    let term = node.term();
    let last = node.log().last_index();

    let out = node.step(2, append_rejected(term, 1));
    let sent = sent_append(&out, 2);
    assert_eq!(sent.entries.len(), 64);

    let out = node.step(2, append_ok(term, 64));
    let sent = sent_append(&out, 2);
    assert_eq!(sent.prev_log_index, 64);
    assert_eq!(sent.entries.last().map(|e| e.index), Some(last));
}

#[test]
fn responses_from_old_term_are_ignored() {
    let mut node = node_with_state(1, 3, 2, None, &[1, 1, 2, 2]);
    make_leader(&mut node, 3);
    let term = node.term();
    let out = node.step(2, append_rejected(term - 1, 1));
    assert!(out.messages.is_empty());
    assert_eq!(node.role(), Role::Leader);
}

#[test]
fn leader_steps_down_on_response_with_higher_term() {
    let mut node = new_node(1, 3);
    make_leader(&mut node, 3);
    node.step(2, append_rejected(9, 0));
    assert_eq!(node.role(), Role::Follower);
    assert_eq!(node.term(), 9);
    assert!(node.propose(b"x".to_vec()).is_err());
}
