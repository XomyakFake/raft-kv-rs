mod common;

use common::*;
use raft::{Payload, Role};

#[test]
fn new_leader_appends_noop_entry() {
    let mut node = node_with_state(1, 3, 2, None, &[1, 2]);
    let out = make_leader(&mut node, 3);

    let noop = node.log().get(3).unwrap().clone();
    assert_eq!(noop.term, 3);
    assert_eq!(noop.payload, Payload::Noop);
    assert_eq!(out.append, vec![noop.clone()]);
    assert_eq!(sent_append(&out, 2).entries, vec![noop]);
}

#[test]
fn leader_commits_when_majority_has_the_entry() {
    let mut node = new_node(1, 3);
    make_leader(&mut node, 3);
    let (index, out) = node.propose(b"cmd".to_vec()).unwrap();
    assert!(
        out.committed.is_empty(),
        "only the leader has the entry so far"
    );
    assert_eq!(node.commit_index(), 0);

    let out = node.step(2, append_ok(1, index));
    assert_eq!(node.commit_index(), index);
    assert_eq!(indexes(&out.committed), vec![1, 2]);
    assert_eq!(out.committed[1].payload, Payload::Data(b"cmd".to_vec()));
}

#[test]
fn one_ack_is_not_enough_in_cluster_of_five() {
    let mut node = new_node(1, 5);
    make_leader(&mut node, 5);
    let (index, _) = node.propose(b"cmd".to_vec()).unwrap();

    node.step(2, append_ok(1, index));
    assert_eq!(node.commit_index(), 0);
    node.step(3, append_ok(1, index));
    assert_eq!(node.commit_index(), index);
}

#[test]
fn commit_index_is_the_highest_index_on_majority() {
    let mut node = new_node(1, 5);
    make_leader(&mut node, 5);
    for _ in 0..4 {
        node.propose(b"cmd".to_vec()).unwrap();
    }
    node.step(2, append_ok(1, 4));
    node.step(3, append_ok(1, 2));
    node.step(4, append_ok(1, 1));
    assert_eq!(node.commit_index(), 2);
}

#[test]
fn committed_entries_are_handed_out_once() {
    let mut node = new_node(1, 3);
    make_leader(&mut node, 3);
    let (index, _) = node.propose(b"cmd".to_vec()).unwrap();
    let out = node.step(2, append_ok(1, index));
    assert_eq!(out.committed.len(), 2);

    let out = node.step(3, append_ok(1, index));
    assert!(out.committed.is_empty());
    assert!(node.tick().committed.is_empty());
    assert_eq!(node.last_applied(), index);
}

#[test]
fn leader_tells_followers_the_commit_index() {
    let mut node = new_node(1, 3);
    make_leader(&mut node, 3);
    let (index, _) = node.propose(b"cmd".to_vec()).unwrap();
    node.step(2, append_ok(1, index));

    let (_, out) = node.propose(b"next".to_vec()).unwrap();
    assert_eq!(sent_append(&out, 3).leader_commit, index);
}

#[test]
fn leader_does_not_commit_old_term_entry_by_counting_replicas() {
    // рис. 8, в логе лидера запись 2 из term 2, сам он избран в term 4
    let mut node = node_with_state(1, 3, 3, None, &[1, 2]);
    make_leader(&mut node, 3);
    assert_eq!(node.term(), 4);
    assert_eq!(log_terms(&node), vec![1, 2, 4]);

    // запись 2 уже на большинстве, но она из старого term и коммитить её нельзя
    let out = node.step(2, append_ok(4, 2));
    assert_eq!(node.commit_index(), 0);
    assert!(out.committed.is_empty());

    // на большинстве запись текущего term, коммитится она и всё перед ней
    let out = node.step(2, append_ok(4, 3));
    assert_eq!(node.commit_index(), 3);
    assert_eq!(indexes(&out.committed), vec![1, 2, 3]);
}

#[test]
fn figure_8_old_term_entry_on_majority_can_still_be_overwritten() {
    // рис. 8, кластер из пяти узлов, (c) S1 снова лидер в term 4,
    // в его логе запись 2 из term 2, у S2 она есть, у S3 нет
    let mut s1 = node_with_state(1, 5, 3, None, &[1, 2]);
    make_leader(&mut s1, 5);
    assert_eq!(log_terms(&s1), vec![1, 2, 4]);
    let mut s3 = node_with_state(3, 5, 4, Some(1), &[1]);
    // S5 побывал лидером в term 3 и держит на индексе 2 свою запись
    let mut s5 = node_with_state(5, 5, 4, None, &[1, 3]);

    // S1 доставляет запись 2 узлу S3, теперь она на большинстве (S1, S2, S3)
    let old_entry = s1.log().get(2).unwrap().clone();
    let out = s3.step(1, append_entries(4, 1, 1, 1, vec![old_entry], 0));
    assert_eq!(message_to(&out, 1), &append_ok(4, 2));
    s1.step(2, append_ok(4, 2));
    s1.step(3, append_ok(4, 2));
    assert_eq!(s1.commit_index(), 0, "old term entry must not be committed");

    // (d) S1 падает, S5 выигрывает выборы в term 5. Его последняя запись из term 3,
    // у S3 из term 2, поэтому S3 отдаёт голос
    let out = start_election(&mut s5);
    let out = s3.step(5, message_to(&out, 3).clone());
    assert_eq!(message_to(&out, 5), &vote(5, true));
    s5.step(3, vote(5, true));
    let out = s5.step(4, vote(5, true));
    assert_eq!(s5.role(), Role::Leader);

    // S5 стирает на S3 запись 2 из term 2. Если бы S1 закоммитил её,
    // узлы разошлись бы навсегда
    let probe = message_to(&out, 3).clone();
    let out = s3.step(5, probe);
    let retry = s5.step(3, message_to(&out, 5).clone());
    s3.step(5, message_to(&retry, 3).clone());
    assert_eq!(log_terms(&s3), vec![1, 3, 5]);
}

#[test]
fn figure_8_current_term_entry_on_majority_protects_old_entries() {
    // (e) другой исход, S1 успел доставить большинству запись своего term 4
    let mut s1 = node_with_state(1, 5, 3, None, &[1, 2]);
    make_leader(&mut s1, 5);
    s1.step(2, append_ok(4, 3));
    let out = s1.step(3, append_ok(4, 3));
    // запись 2 закоммичена косвенно, вместе с записью 3
    assert_eq!(indexes(&out.committed), vec![1, 2, 3]);

    // теперь S5 не выиграть, у S2 и S3 последняя запись из term 4,
    // это новее его term 3 (§5.4.1)
    let mut s3 = node_with_state(3, 5, 4, Some(1), &[1, 2, 4]);
    let out = s3.step(5, request_vote(5, 5, 2, 3));
    assert_eq!(message_to(&out, 5), &vote(5, false));
}

#[test]
fn single_node_commits_immediately() {
    let mut node = new_node(1, 1);
    start_election(&mut node);
    assert_eq!(node.role(), Role::Leader);
    let (index, out) = node.propose(b"cmd".to_vec()).unwrap();
    assert_eq!(node.commit_index(), index);
    assert_eq!(out.committed.last().unwrap().index, index);
}

#[test]
fn follower_commits_up_to_leader_commit() {
    let mut node = new_node(2, 3);
    let entries = log_with_terms(&[1, 1, 1]);
    let out = node.step(1, append_entries(1, 1, 0, 0, entries.clone(), 2));
    assert_eq!(node.commit_index(), 2);
    assert_eq!(out.committed, entries[..2]);

    let out = node.step(1, append_entries(1, 1, 3, 1, vec![], 3));
    assert_eq!(out.committed, entries[2..]);
}

#[test]
fn follower_commit_is_limited_by_last_new_entry() {
    let mut node = new_node(2, 3);
    let out = node.step(1, append_entries(1, 1, 0, 0, log_with_terms(&[1, 1]), 10));
    assert_eq!(node.commit_index(), 2);
    assert_eq!(out.committed.len(), 2);
}

#[test]
fn follower_does_not_commit_unverified_tail() {
    // записи 3 и 4 остались от старого лидера, heartbeat подтверждает совпадение только до 2
    let mut node = node_with_state(2, 3, 2, None, &[1, 1, 2, 2]);
    let out = node.step(1, append_entries(3, 1, 2, 1, vec![], 4));
    assert_eq!(node.commit_index(), 2);
    assert_eq!(indexes(&out.committed), vec![1, 2]);
}

#[test]
fn follower_commit_index_never_decreases() {
    let mut node = new_node(2, 3);
    node.step(1, append_entries(1, 1, 0, 0, log_with_terms(&[1, 1, 1]), 3));
    assert_eq!(node.commit_index(), 3);
    let out = node.step(1, append_entries(1, 1, 0, 0, log_with_terms(&[1]), 1));
    assert_eq!(node.commit_index(), 3);
    assert!(out.committed.is_empty());
}

#[test]
fn rejected_append_does_not_change_commit_index() {
    let mut node = node_with_state(2, 3, 1, None, &[1]);
    let out = node.step(1, append_entries(1, 1, 5, 1, vec![], 5));
    assert_eq!(node.commit_index(), 0);
    assert!(out.committed.is_empty());
}

#[test]
fn restarted_node_replays_committed_entries_from_the_start() {
    let mut node = node_with_state(2, 3, 1, Some(1), &[1, 1, 1]);
    assert_eq!(node.commit_index(), 0);
    assert_eq!(node.last_applied(), 0);

    let out = node.step(1, append_entries(1, 1, 3, 1, vec![], 3));
    assert_eq!(indexes(&out.committed), vec![1, 2, 3]);
    assert!(out.append.is_empty(), "entries are already on disk");
}
