use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use kv::{Command, Response};
use net::{Client, ClientError, Reply, Request};

fn put() -> Command {
    Command::Put {
        key: "k".to_string(),
        value: "v".to_string(),
    }
}

fn fake_node<F>(answer: F) -> (String, Arc<AtomicUsize>)
where
    F: Fn(usize) -> Reply + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    thread::spawn(move || {
        net::server::serve(listener, move |request| match request {
            Request::Command(_) => Some(answer(counter.fetch_add(1, Ordering::SeqCst))),
            _ => None,
        })
    });
    (addr, calls)
}

fn dead_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().to_string()
}

fn client(servers: Vec<String>) -> Client {
    let mut client = Client::new(servers);
    client.retry_delay = Duration::from_millis(5);
    client.timeout = Duration::from_secs(2);
    client
}

#[test]
fn leader_answers_directly() {
    let (leader, calls) = fake_node(|_| Reply::Done(Response::Ok));
    let response = client(vec![leader]).execute(&put()).unwrap();
    assert_eq!(response, Response::Ok);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn client_follows_leader_hint() {
    let (leader, leader_calls) = fake_node(|_| Reply::Done(Response::Ok));
    let hint = leader.clone();
    let (follower, follower_calls) = fake_node(move |_| Reply::NotLeader {
        leader_addr: Some(hint.clone()),
    });

    let response = client(vec![follower]).execute(&put()).unwrap();
    assert_eq!(response, Response::Ok);
    assert_eq!(follower_calls.load(Ordering::SeqCst), 1);
    assert_eq!(leader_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn client_skips_dead_node() {
    let (leader, _) = fake_node(|_| Reply::Done(Response::Ok));
    let response = client(vec![dead_addr(), leader]).execute(&put()).unwrap();
    assert_eq!(response, Response::Ok);
}

#[test]
fn client_tries_next_node_when_leader_is_unknown() {
    let (first, first_calls) = fake_node(|_| Reply::NotLeader { leader_addr: None });
    let (second, _) = fake_node(|_| Reply::Done(Response::Value(None)));
    let response = client(vec![first, second]).execute(&put()).unwrap();
    assert_eq!(response, Response::Value(None));
    assert_eq!(first_calls.load(Ordering::SeqCst), 1);
}

#[test]
fn client_retries_until_leader_is_elected() {
    let (node, calls) = fake_node(|call| {
        if call < 3 {
            Reply::NotLeader { leader_addr: None }
        } else {
            Reply::Done(Response::Ok)
        }
    });
    let response = client(vec![node]).execute(&put()).unwrap();
    assert_eq!(response, Response::Ok);
    assert_eq!(calls.load(Ordering::SeqCst), 4);
}

#[test]
fn client_retries_failed_command() {
    let (node, calls) = fake_node(|call| {
        if call == 0 {
            Reply::Failed("command was not committed in time".to_string())
        } else {
            Reply::Done(Response::Deleted(true))
        }
    });
    let response = client(vec![node]).execute(&put()).unwrap();
    assert_eq!(response, Response::Deleted(true));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[test]
fn hint_to_dead_leader_does_not_trap_the_client() {
    let dead = dead_addr();
    let (follower, _) = fake_node(move |_| Reply::NotLeader {
        leader_addr: Some(dead.clone()),
    });
    let (new_leader, _) = fake_node(|_| Reply::Done(Response::Ok));
    let response = client(vec![follower, new_leader]).execute(&put()).unwrap();
    assert_eq!(response, Response::Ok);
}

#[test]
fn client_gives_up_after_max_attempts() {
    let (node, calls) = fake_node(|_| Reply::NotLeader { leader_addr: None });
    let mut client = client(vec![node]);
    client.max_attempts = 5;
    match client.execute(&put()) {
        Err(ClientError::Unavailable { attempts, .. }) => assert_eq!(attempts, 5),
        other => panic!("unexpected result: {other:?}"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 5);
}

#[test]
fn empty_server_list_is_an_error() {
    assert!(matches!(
        client(vec![]).execute(&put()),
        Err(ClientError::NoServers)
    ));
}
