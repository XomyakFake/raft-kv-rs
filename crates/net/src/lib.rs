pub mod client;
pub mod frame;
pub mod peer;
pub mod proto;
pub mod server;

use std::io;
use std::net::{TcpStream, ToSocketAddrs};
use std::time::Duration;

pub use client::{Client, ClientError};
pub use peer::PeerSender;
pub use proto::{NodeStatus, Reply, Request};

pub fn connect(addr: &str, timeout: Duration) -> io::Result<TcpStream> {
    let socket_addr = addr
        .to_socket_addrs()?
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "address did not resolve"))?;
    let stream = TcpStream::connect_timeout(&socket_addr, timeout)?;
    // сообщения маленькие, без алгоритма Нейгла они уходят сразу
    stream.set_nodelay(true)?;
    Ok(stream)
}
