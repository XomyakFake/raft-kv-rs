use std::net::TcpListener;
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant};

use net::{frame, NodeStatus, PeerSender, Reply, Request};
use raft::Message;

const TIMEOUT: Duration = Duration::from_secs(5);

fn vote(term: u64) -> Message {
    Message::RequestVoteResponse {
        term,
        vote_granted: true,
    }
}

fn status() -> NodeStatus {
    NodeStatus {
        id: 7,
        role: "Leader".to_string(),
        term: 3,
        leader_id: Some(7),
        last_log_index: 10,
        commit_index: 9,
        last_applied: 9,
    }
}

fn start_server(listener: TcpListener) -> Receiver<(u64, Message)> {
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        net::server::serve(listener, move |request| match request {
            Request::Raft { from, msg } => {
                let _ = tx.send((from, msg));
                None
            }
            Request::Status => Some(Reply::Status(status())),
            Request::Command(_) => Some(Reply::NotLeader { leader_addr: None }),
        })
    });
    rx
}

#[test]
fn peer_sender_delivers_messages_in_order() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let received = start_server(listener);

    let sender = PeerSender::spawn(1, addr);
    for term in 1..=20 {
        sender.send(vote(term));
    }
    for term in 1..=20 {
        let (from, msg) = received.recv_timeout(TIMEOUT).unwrap();
        assert_eq!(from, 1);
        assert_eq!(msg, vote(term));
    }
}

#[test]
fn messages_to_dead_peer_are_dropped_and_sender_recovers() {
    // порт свободен, и по этому адресу никто не слушает
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);

    let sender = PeerSender::spawn(1, addr.to_string());
    for term in 1..=5 {
        sender.send(vote(term));
    }
    thread::sleep(Duration::from_millis(100));

    let received = start_server(TcpListener::bind(addr).unwrap());
    let deadline = Instant::now() + TIMEOUT;
    let mut delivered = None;
    while delivered.is_none() {
        assert!(Instant::now() < deadline, "sender did not reconnect");
        sender.send(vote(100));
        delivered = received.recv_timeout(Duration::from_millis(50)).ok();
    }
    assert_eq!(delivered, Some((1, vote(100))));
}

#[test]
fn request_gets_reply_on_the_same_connection() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let _received = start_server(listener);

    let mut stream = net::connect(&addr, TIMEOUT).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    for _ in 0..3 {
        frame::send(&mut stream, &Request::Status).unwrap();
        let reply: Reply = frame::recv(&mut stream).unwrap();
        assert_eq!(reply, Reply::Status(status()));
    }
}

#[test]
fn garbage_on_one_connection_does_not_break_the_server() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let _received = start_server(listener);

    let mut bad = net::connect(&addr, TIMEOUT).unwrap();
    frame::write_frame(&mut bad, &[0xff; 32]).unwrap();

    let mut good = net::connect(&addr, TIMEOUT).unwrap();
    good.set_read_timeout(Some(TIMEOUT)).unwrap();
    frame::send(&mut good, &Request::Status).unwrap();
    let reply: Reply = frame::recv(&mut good).unwrap();
    assert_eq!(reply, Reply::Status(status()));
}

#[test]
fn first_message_after_peer_restart_is_not_lost() {
    // первый экземпляр узла читает одно сообщение и закрывается
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let sender = PeerSender::spawn(1, addr.to_string());
    sender.send(vote(1));
    let (mut stream, _) = listener.accept().unwrap();
    let first: Request = frame::recv(&mut stream).unwrap();
    assert_eq!(
        first,
        Request::Raft {
            from: 1,
            msg: vote(1)
        }
    );
    drop(stream);
    drop(listener);
    thread::sleep(Duration::from_millis(100));

    // узел перезапущен на том же адресе, у sender осталось старое соединение
    let received = start_server(TcpListener::bind(addr).unwrap());
    sender.send(vote(2));
    let delivered = received.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(delivered, (1, vote(2)));
}
