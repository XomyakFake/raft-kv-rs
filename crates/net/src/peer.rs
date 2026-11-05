use std::io;
use std::net::TcpStream;
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::thread;
use std::time::Duration;

use raft::{Message, NodeId};

use crate::frame;
use crate::proto::Request;

const QUEUE_LEN: usize = 256;
const CONNECT_TIMEOUT: Duration = Duration::from_millis(200);
const WRITE_TIMEOUT: Duration = Duration::from_secs(1);

pub struct PeerSender {
    queue: SyncSender<Message>,
}

impl PeerSender {
    pub fn spawn(self_id: NodeId, addr: String) -> PeerSender {
        let (queue, messages) = mpsc::sync_channel(QUEUE_LEN);
        thread::spawn(move || run(self_id, &addr, messages));
        PeerSender { queue }
    }

    pub fn send(&self, msg: Message) {
        // очередь ограничена, при переполнении сообщение теряется, а память не растёт
        let _ = self.queue.try_send(msg);
    }
}

fn run(self_id: NodeId, addr: &str, messages: Receiver<Message>) {
    let mut conn: Option<TcpStream> = None;
    // цикл закончится, когда PeerSender будет уничтожен
    for msg in messages {
        if conn.as_ref().is_some_and(is_closed) {
            conn = None;
        }
        if conn.is_none() {
            conn = open(addr).ok();
        }
        let Some(stream) = conn.as_mut() else {
            // узел недоступен, сообщение теряется, лидер повторит его с heartbeat
            continue;
        };
        let request = Request::Raft { from: self_id, msg };
        if frame::send(stream, &request).is_err() {
            conn = None;
        }
    }
}

fn is_closed(stream: &TcpStream) -> bool {
    if stream.set_nonblocking(true).is_err() {
        return true;
    }
    // первая запись в закрытое соединение проходит без ошибки и теряется,
    // поэтому проверяем чтением, WouldBlock значит, что соединение живо
    let alive = matches!(
        stream.peek(&mut [0u8; 1]),
        Err(err) if err.kind() == io::ErrorKind::WouldBlock
    );
    !alive || stream.set_nonblocking(false).is_err()
}

fn open(addr: &str) -> io::Result<TcpStream> {
    let stream = crate::connect(addr, CONNECT_TIMEOUT)?;
    stream.set_write_timeout(Some(WRITE_TIMEOUT))?;
    Ok(stream)
}
